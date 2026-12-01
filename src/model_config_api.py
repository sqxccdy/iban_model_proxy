"""Model configuration endpoints and the per-worker routing snapshot."""

import asyncio
import json
import logging
import os
import re
from datetime import datetime
from pathlib import Path
from time import monotonic
from uuid import uuid4

from aiohttp import ClientSession, ClientTimeout, DummyCookieJar, TCPConnector, web
from redis.exceptions import RedisError

from src.model_config_store import (
    ModelConfigStore, check_revision, conflict, flag, mapping, missing, model_stats_name,
    normalized_name, public_connection, public_model, required_text, selection,
)
from src.model_config_upstream import (
    PROVIDERS, SCENES, ConfigError, PublicUpstreamResolver, allowed_origins,
    normalize_base_url, probe, uses_public_upstream,
)

MODEL_CONFIG_KEY = web.AppKey("model_config")
MAX_JSON_BYTES = 256 * 1024
ADMIN_PREFIX = "/admin/model-config"
CATALOG_PATH = "/model-catalog"
TEST_FAILURE_REASONS = {
    400: "request_rejected",
    401: "invalid_credential",
    402: "payment_required",
    403: "permission_denied",
    404: "model_or_endpoint_not_found",
    422: "request_rejected",
    429: "rate_limited",
}


def no_cache_json(data, *, status=200, code=0, msg="success", revision=None, headers=None):
    result = dict(data)
    response_headers = {"Cache-Control": "no-store", **(headers or {})}
    if revision:
        result["revision"] = revision
        response_headers["ETag"] = f'"{revision}"'
    return web.json_response({
        "code": code,
        "msg": msg,
        "data": result,
        "request_id": datetime.now().strftime("%Y%m%d%H%M%S") + uuid4().hex[:8],
    }, status=status, headers=response_headers)


@web.middleware
async def model_config_http_errors(request, handler):
    try:
        return await handler(request)
    except web.HTTPError as error:
        path = request.path
        if path != CATALOG_PATH and path != ADMIN_PREFIX and not path.startswith(ADMIN_PREFIX + "/"):
            raise
        headers = {
            name: value for name, value in error.headers.items()
            if name.lower() not in {"content-type", "content-length"}
        }
        code = {404: "not_found", 405: "method_not_allowed"}.get(error.status, "http_error")
        return no_cache_json({}, status=error.status, code=code, msg=error.reason, headers=headers)


async def json_body(request):
    if request.content_type != "application/json":
        raise ConfigError("Content-Type must be application/json", status=415, code="invalid_json")
    if request.content_length is not None and request.content_length > MAX_JSON_BYTES:
        raise ConfigError("Request is too large", status=413, code="invalid_json")
    content = bytearray()
    async for chunk in request.content.iter_chunked(65536):
        if len(content) + len(chunk) > MAX_JSON_BYTES:
            raise ConfigError("Request is too large", status=413, code="invalid_json")
        content.extend(chunk)
    try:
        data = json.loads(content)
    except (ValueError, UnicodeError, RecursionError):
        raise ConfigError("Malformed JSON", status=400, code="invalid_json") from None
    return mapping(data, "body")


def required_revision(request):
    value = request.headers.get("If-Match", "")
    if not value:
        raise ConfigError("If-Match is required for updates", status=428, code="revision_required")
    if not re.fullmatch(r'"[0-9a-f]{64}"', value):
        raise ConfigError("If-Match must contain the configuration ETag", status=400, code="invalid_revision")
    return value[1:-1]


def inline_connections(body):
    for side in ("primary", "backup"):
        source = body.get(side)
        if isinstance(source, dict) and source.get("connection") is not None:
            yield source["connection"], f"{side}.connection"


def set_default(state, identifier, group):
    for model_id, model in state["models"].items():
        if (model["scene"], model["kind"]) == group:
            model["is_default"] = model_id == identifier


def choose_default(state, identifier, expected_group=None):
    model = state["models"].get(identifier)
    if not model:
        raise missing("Model")
    group = model["scene"], model["kind"]
    if expected_group is None and group[0] != "pipeline":
        raise ConfigError("Only DataFlow supports choosing a default", field="scene")
    if not model["enabled"] or (expected_group is not None and group != expected_group):
        raise conflict("Choose an enabled model of the same kind in DataFlow", "model_id")
    set_default(state, identifier, group)
    return {"model": public_model(identifier, model)}


def update_model(state, identifier, model, replacement):
    previous = state["models"].get(identifier)
    old_group = (previous["scene"], previous["kind"]) if previous else None
    group = (model["scene"], model["kind"]) if model else None
    loses_default = (
        previous and previous["is_default"] and old_group[0] == "pipeline"
        and (model is None or not model["enabled"] or group != old_group)
    )
    if loses_default:
        successor = state["models"].get(replacement)
        if (
            not successor or replacement == identifier or not successor["enabled"]
            or (successor["scene"], successor["kind"]) != old_group
        ):
            raise conflict(
                "Select an enabled replacement of the same kind in DataFlow",
                "replacement_id", code="replacement_required",
            )
    elif replacement is not None:
        raise ConfigError("A replacement is only used when removing a DataFlow default", field="replacement_id")

    if model is None:
        del state["models"][identifier]
    else:
        state["models"][identifier] = model
    if loses_default:
        set_default(state, replacement, old_group)
    if model and model["enabled"] and not any(
        other["is_default"] and (other["scene"], other["kind"]) == group
        for other in state["models"].values()
    ):
        set_default(state, identifier, group)


class ModelConfigAPI:
    def __init__(self, store):
        self.store = store
        self.snapshot = None
        self.session = None

    async def lifecycle(self, app):
        self.snapshot = await asyncio.to_thread(self.store.refresh)
        self.operations = asyncio.Semaphore(4)
        self.public_resolver = PublicUpstreamResolver()
        self.stats_cleanup_needed = asyncio.Event()
        self.stats_cleanup_needed.set()
        async with (
            ClientSession(cookie_jar=DummyCookieJar(), trust_env=False) as self.session,
            ClientSession(
                connector=TCPConnector(resolver=self.public_resolver),
                cookie_jar=DummyCookieJar(), trust_env=False,
            ) as self.public_session,
        ):
            tasks = [
                asyncio.create_task(self.refresh()),
                asyncio.create_task(self.retry_stats_cleanup(app)),
            ]
            try:
                yield
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    def session_for(self, public_upstream):
        return self.public_session if public_upstream else self.session

    async def refresh(self):
        failed = False
        while True:
            await asyncio.sleep(1)
            try:
                snapshot = await asyncio.to_thread(self.store.refresh, self.snapshot)
            except Exception:
                if not failed:
                    logging.error("Model configuration refresh failed. Keeping the last valid routes.")
                    failed = True
            else:
                failed = False
                if snapshot is not self.snapshot:
                    self.snapshot = snapshot
                    self.stats_cleanup_needed.set()

    async def retry_stats_cleanup(self, app):
        failed = False
        while True:
            await self.stats_cleanup_needed.wait()
            self.stats_cleanup_needed.clear()
            stats = app.get("stats")
            if stats is not None:
                try:
                    async with asyncio.timeout(30):
                        pending = await stats.pending_model_deletions()
                        if pending:
                            # Read after the queue so an intent cannot precede a stale snapshot.
                            models = (await self.read()).state["models"]
                            for identifier, name in pending.items():
                                if identifier not in models:
                                    await stats.delete_model_stats(identifier, name)
                except Exception:
                    if not failed:
                        logging.error("Model statistics cleanup failed; retrying")
                    failed = True
                else:
                    failed = False
                    continue
            await asyncio.sleep(1)
            self.stats_cleanup_needed.set()

    def handle_errors(self, handler):
        async def handle(request):
            try:
                async with self.operations:
                    return await handler(request)
            except ConfigError as error:
                details = {key: value for key, value in error.body.items() if key not in {"error", "code"}}
                return no_cache_json(details, status=error.status, code=error.body["code"], msg=str(error))
            except web.HTTPError:
                raise
            except Exception:
                # A YAML exception can include source lines with secrets.
                logging.error("Model configuration operation failed")
                return no_cache_json(
                    {}, status=503, code="config_unavailable", msg="The configuration file is unavailable",
                )

        return handle

    def register(self, app):
        routes = [
            ("GET", "/providers", self.providers),
            ("GET", "/credentials", self.credentials),
            ("POST", "/credentials", self.credentials),
            ("PATCH", "/credentials/{id}", self.credential),
            ("DELETE", "/credentials/{id}", self.credential),
            ("GET", "/models", self.models),
            ("POST", "/models", self.models),
            ("GET", "/models/by-category", self.models_by_category),
            ("GET", "/models/{id}", self.model),
            ("PATCH", "/models/{id}", self.model),
            ("DELETE", "/models/{id}", self.model),
            ("PUT", "/models/{id}/default", self.model_default),
            ("POST", "/models/{id}/disable", self.disable_model),
            ("PUT", "/defaults/{scene}/{kind}", self.default_model),
            ("POST", "/discover", self.diagnostics),
            ("POST", "/test", self.diagnostics),
        ]
        for method, path, handler in routes:
            app.router.add_route(method, ADMIN_PREFIX + path, self.handle_errors(handler))
        app.router.add_get(CATALOG_PATH, self.handle_errors(self.catalog))

    async def read(self):
        return await asyncio.to_thread(self.store.read)

    async def transact(self, request, update, *, connections=()):
        revision = required_revision(request)
        # Resolve newly supplied addresses before acquiring the YAML file lock.
        for payload, field in connections:
            connection = mapping(payload, field)
            provider = connection.get("provider_id")
            if not isinstance(provider, str) or provider not in PROVIDERS:
                raise ConfigError("Invalid provider type", field=f"{field}.provider_id")
            field = f"{field}.base_url"
            base_url = normalize_base_url(connection.get("base_url"), self.store.extra_origins, field)
            if uses_public_upstream(base_url, self.store.extra_origins):
                await self.public_resolver.validate(base_url, field)
        return await asyncio.to_thread(self.store.transact, revision, update)

    async def write(self, request, update, status=200, *, connections=()):
        result, new_revision = await self.transact(request, update, connections=connections)
        return no_cache_json(result, status=status, revision=new_revision)

    async def providers(self, request):
        return no_cache_json({
            "scenes": SCENES,
            "providers": [
                {"id": identifier, "name": name, "type": kind, "base_url": url, "requires_key": kind == "cloud"}
                for identifier, (name, kind, url) in PROVIDERS.items()
            ],
        })

    async def credentials(self, request):
        if request.method == "GET":
            doc = await self.read()
            credentials = [
                {"id": identifier, **public_connection(connection)}
                for identifier, connection in doc.state["credentials"].items()
            ]
            return no_cache_json({"credentials": credentials}, revision=doc.revision)

        body = await json_body(request)

        def create(state):
            identifier, connection = self.store.add_credential(state, body)
            return {"credential": {"id": identifier, **public_connection(connection)}}

        return await self.write(request, create, status=201, connections=((body, "credential"),))

    async def credential(self, request):
        identifier = request.match_info["id"]
        if request.method == "DELETE":
            def delete(state):
                if identifier not in state["credentials"]:
                    raise missing("Credential")
                references = [
                    {"id": model_id, "scene": model["scene"], "kind": model["kind"], "name": model["name"],
                     "sides": sides}
                    for model_id, model in state["models"].items()
                    if (sides := [
                        side for side in ("primary", "backup")
                        if model[side] and model[side].get("credential_id") == identifier
                    ])
                ]
                if references:
                    raise conflict("Credential is still in use", code="credential_in_use", references=references)
                del state["credentials"][identifier]
                return {"id": identifier, "deleted": True}

            return await self.write(request, delete)

        body = await json_body(request)
        if set(body) - {"name", "api_key"}:
            raise ConfigError("Only the name and API Key can be updated", field="credential")

        def patch(state):
            previous = state["credentials"].get(identifier)
            if not previous:
                raise missing("Credential")
            connection = previous.copy()
            if "name" in body:
                connection["name"] = required_text(body["name"], "name")
            key = self.store.encrypt_key(body.get("api_key"), "api_key")
            if key is not None:
                connection["encrypted_key"] = key
            state["credentials"][identifier] = connection
            return {"credential": {"id": identifier, **public_connection(connection)}}

        return await self.write(request, patch)

    def list_models(self, state, scene, kind, search):
        for identifier, model in state["models"].items():
            if (scene and model["scene"] != scene) or (kind and model["kind"] != kind):
                continue
            if search:
                terms = [model["name"], model["route_name"]]
                for side in ("primary", "backup"):
                    if source := model[side]:
                        connection = self.store.resolve_connection(state, source)
                        terms.extend((source.get("model_id", ""), connection["name"], PROVIDERS[connection["provider_id"]][0]))
                if search not in " ".join(terms).casefold():
                    continue
            yield public_model(identifier, model)

    async def models_by_category(self, request):
        scene, kind = request.query.get("scene"), request.query.get("kind")
        if scene is not None:
            selection(scene, kind)
        elif kind is not None and not any(kind in kinds for kinds in SCENES.values()):
            raise ConfigError("Unknown type of model", field="kind")
        search = request.query.get("q", "").strip().casefold()
        doc = await self.read()
        groups = {
            scene_id: {category: [] for category in kinds if kind is None or category == kind}
            for scene_id, kinds in SCENES.items() if scene is None or scene_id == scene
        }
        for model in self.list_models(doc.state, scene, kind, search):
            groups[model["scene"]][model["kind"]].append(model)
        return no_cache_json({"scenes": [
            {"scene": scene_id, "categories": [
                {"kind": category, "models": models} for category, models in categories.items()
            ]}
            for scene_id, categories in groups.items() if categories
        ]}, revision=doc.revision)

    async def models(self, request):
        if request.method == "GET":
            doc = await self.read()
            scene, kind = request.query.get("scene"), request.query.get("kind")
            if scene:
                selection(scene, kind)
            search = request.query.get("q", "").strip().casefold()
            models = list(self.list_models(doc.state, scene, kind, search))
            return no_cache_json({"models": models}, revision=doc.revision)

        body = await json_body(request)

        def create(state):
            model = self.store.model(state, body)
            name = normalized_name(model["name"])
            for identifier, existing in state["models"].items():
                if (
                    (existing["scene"], existing["kind"]) != (model["scene"], model["kind"])
                    or normalized_name(existing["name"]) != name
                ):
                    continue
                if existing["backup"] is not None:
                    raise conflict(
                        "This model already has a backup. Edit the existing model to replace it.",
                        "name", code="backup_exists",
                    )
                if model["backup"] is not None:
                    raise conflict(
                        "Submit only one source when adding a backup to an existing model.",
                        "backup", code="backup_source_conflict",
                    )
                updated = existing | {"backup": model["primary"]}
                update_model(state, identifier, updated, None)
                return {"model": public_model(identifier, updated), "backup_added": True}

            identifier = uuid4().hex
            update_model(state, identifier, model, None)
            return {"model": public_model(identifier, model)}

        result, revision = await self.transact(request, create, connections=inline_connections(body))
        return no_cache_json(result, status=200 if result.get("backup_added") else 201, revision=revision)

    async def model(self, request):
        identifier = request.match_info["id"]
        if request.method == "GET":
            doc = await self.read()
            model = doc.state["models"].get(identifier)
            if not model:
                raise missing("Model")
            return no_cache_json({"model": public_model(identifier, model)}, revision=doc.revision)
        if request.method == "DELETE":
            return await self.delete_model(request, identifier)

        body = await json_body(request)
        replacement = body.pop("replacement_id", None)
        return await self.patch_model(request, body, replacement)

    async def delete_model(self, request, identifier):
        revision = required_revision(request)
        replacement = request.query.get("replacement_id")

        def delete(state):
            previous = state["models"].get(identifier)
            if not previous:
                raise missing("Model")
            update_model(state, identifier, None, replacement)
            return model_stats_name(identifier, previous)

        doc = await self.read()
        check_revision(doc.revision, revision)
        name = delete(doc.state)
        stats = request.app["stats"]
        try:
            # Store the intent first so another worker can finish after a crash.
            async with asyncio.timeout(5):
                await stats.queue_model_deletion(identifier, name)
        except (RedisError, TimeoutError):
            raise ConfigError(
                "Statistics storage is unavailable", status=503, code="stats_unavailable",
            ) from None
        _, new_revision = await asyncio.to_thread(self.store.transact, revision, delete)

        result = {"id": identifier, "deleted": True}
        try:
            async with asyncio.timeout(5):
                await stats.delete_model_stats(identifier, name)
        except (RedisError, TimeoutError):
            self.stats_cleanup_needed.set()
            return no_cache_json(result | {"stats_cleanup_pending": True}, status=202, revision=new_revision)
        return no_cache_json(result, revision=new_revision)

    async def patch_model(self, request, body, replacement):
        identifier = request.match_info["id"]
        if replacement is not None:
            replacement = required_text(replacement, "replacement_id")

        def patch(state):
            previous = state["models"].get(identifier)
            if not previous:
                raise missing("Model")
            model = self.store.model(state, body, previous)
            update_model(state, identifier, model, replacement)
            return {"model": public_model(identifier, model)}

        return await self.write(request, patch, connections=inline_connections(body))

    async def model_default(self, request):
        identifier = request.match_info["id"]
        return await self.write(request, lambda state: choose_default(state, identifier))

    async def disable_model(self, request):
        body = await json_body(request) if request.can_read_body else {}
        if set(body) - {"replacement_id"}:
            raise ConfigError("Only replacement_id can be supplied when disabling a model", field="body")
        return await self.patch_model(request, {"enabled": False}, body.get("replacement_id"))

    async def default_model(self, request):
        scene, kind = request.match_info["scene"], request.match_info["kind"]
        selection(scene, kind)
        if scene != "pipeline":
            raise ConfigError("Only DataFlow supports choosing a default", field="scene")
        body = await json_body(request)
        identifier = required_text(body.get("model_id"), "model_id")

        return await self.write(request, lambda state: choose_default(state, identifier, (scene, kind)))

    async def diagnostics(self, request):
        body = await json_body(request)
        doc = await self.read()
        state = doc.state
        side = body.get("side", "primary")
        if side not in ("primary", "backup"):
            raise ConfigError("Choose primary or backup", field="side")
        previous = None
        if "id" in body:
            identifier = required_text(body["id"], "id")
            previous = state["models"].get(identifier)
            if previous is None:
                raise missing("Model")

        kind = required_text(body.get("kind", previous["kind"] if previous else None), "kind")
        if kind not in SCENES["pipeline"]:
            raise ConfigError("Unknown type of model", field="kind")
        discover = request.path.endswith("/discover")
        if discover and kind == "MinerU":
            return no_cache_json({"supported": False, "models": [], "side": side}, revision=doc.revision)
        prior_source = previous[side] if previous else None
        if "source" in body:
            source = self.store.source(
                state, body["source"], kind, "source", prior=prior_source,
                diagnostic="discover" if discover else "test",
            )
        elif prior_source and previous["kind"] == kind:
            source = prior_source
        else:
            raise ConfigError("A model source is required", field="source")
        thinking = flag(body.get("thinking", previous["thinking"] if previous else False), "thinking")
        backend = body.get("backend", previous["settings"].get("backend") if previous else None)
        if kind == "MinerU":
            backend = required_text(backend, "backend")
        connection = self.store.resolve_connection(state, source)
        self.store.check_connection(connection, PROVIDERS[connection["provider_id"]][1])
        session = self.session_for(uses_public_upstream(connection["base_url"], self.store.extra_origins))
        model_id = source.get("model_id")
        details = {"side": side}
        if not discover:
            details["kind"] = kind
            if model_id is not None:
                details["model_id"] = model_id
        started = monotonic()
        try:
            result = await probe(
                session, connection, self.store.reveal_key(connection), kind, model_id,
                discover=discover, backend=backend, thinking=thinking,
                timeout=ClientTimeout(total=12 if discover else 20),
            )
        except ConfigError as error:
            code = error.body["code"]
            if not discover and code in {"upstream_error", "upstream_timeout"}:
                reason = "timeout" if code == "upstream_timeout" else TEST_FAILURE_REASONS.get(
                    error.body.get("upstream_status"), "upstream_failure",
                )
                error.body.setdefault("reason", reason)
                error.body.update(details, latency_ms=round((monotonic() - started) * 1000))
            raise
        if not discover:
            details["latency_ms"] = round((monotonic() - started) * 1000)
        return no_cache_json({**details, **result}, revision=doc.revision)

    async def catalog(self, request):
        scene, kind = request.query.get("scene"), request.query.get("kind")
        selection(scene, kind)
        doc = await self.read()
        models = [
            {"id": identifier, "name": model["name"], "kind": model["kind"],
             "is_default": model["is_default"], "route_name": model["route_name"]}
            for identifier, model in doc.state["models"].items() if model["enabled"]
            and model["scene"] == scene and (kind is None or model["kind"] == kind)
        ]
        return no_cache_json({"scene": scene, "models": models})


def install_model_config(app, path, parse_legacy):
    key = os.environ.get("MODEL_CONFIG_ENCRYPTION_KEY")
    if not key:
        return
    origins = allowed_origins(os.environ.get("MODEL_CONFIG_ALLOWED_ORIGINS", ""))
    store = ModelConfigStore(path, key, origins, parse_legacy)
    api = ModelConfigAPI(store)
    app[MODEL_CONFIG_KEY] = api
    app.middlewares.append(model_config_http_errors)
    app.cleanup_ctx.append(api.lifecycle)
    api.register(app)

    if ui_dir := os.environ.get("MODEL_CONFIG_UI_DIR"):
        root = Path(ui_dir)
        assets = ("index.html", "app.js", "style.css")
        if any(not (root / asset).is_file() for asset in assets):
            raise RuntimeError("MODEL_CONFIG_UI_DIR must contain index.html, app.js and style.css")

        async def ui(request):
            asset = request.match_info.get("asset", "index.html")
            if asset not in assets:
                raise web.HTTPNotFound()
            return web.FileResponse(root / asset, headers={"Cache-Control": "no-cache"})

        app.router.add_get("/model-config/", ui)
        app.router.add_get("/model-config/{asset}", ui)
