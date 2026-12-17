import os
import time
import json
import logging
import traceback
from hashlib import sha256
from pathlib import Path

import aiohttp
import yaml
from redis.asyncio import Redis
from aiohttp import web, ClientSession, ClientTimeout
from src.libs.stats.service import (
    REALTIME_STATS_CHANNEL,
    extract_usage,
    record_request_stats as record_stats,
    start_stats,
    stop_stats,
)
from src.views.model_config import (
    MODEL_CONFIG_KEY,
    ModelConfigAPI,
    ModelConfigUI,
    model_config_http_errors,
)
from src.store.model_config import ModelConfigStore, legacy_model_entries, managed_schema_version
from src.libs.model_config import apply_thinking_params, auth_headers, managed_endpoint
from src.libs.model_pool import model_concurrency_pool_middleware
from src.libs.broadcast import BROADCAST_CHANNEL, start_broadcast, stop_broadcast
from src.middlewares.connection import (
    create_connection_broadcast_middleware,
    request_log_middleware,
)
from src.views.events import create_events_view
from src.views.stats import StatsView

logging.basicConfig(level=logging.INFO)

CONFIG_PATH = Path(os.environ.get("MODEL_CONFIG_PATH") or (
    "/app/config/model.yaml"
    if Path("/app/config/model.yaml").exists()
    else Path(__file__).resolve().parent.parent / "model.yaml"
))
DEFAULT_REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379")
DEFAULT_MODEL_CONCURRENCY = 8


def normalize_model_style(style: str | None) -> str | None:
    style_map = {
        "openai": "chat",
        "chat": "chat",
        "completion": "chat",
        "completions": "chat",
        "embedding": "embedding",
        "embeddings": "embedding",
        "embdding": "embedding",
        "mineru": "mineru",
    }
    return style_map.get((style or "").strip().lower())


def load_model_config() -> dict:
    if not CONFIG_PATH.exists():
        raise RuntimeError(f"Missing config file: {CONFIG_PATH}")

    with CONFIG_PATH.open("r", encoding="utf-8") as file:
        raw_config = yaml.safe_load(file) or {}

    return parse_model_config(raw_config, allow_empty=True)


def parse_model_config(raw_config, *, allow_empty=False) -> dict:
    if not isinstance(raw_config, dict):
        raise RuntimeError("model.yaml must be a mapping")

    redis_url = raw_config.get("redis_url", DEFAULT_REDIS_URL)
    raw_models = legacy_model_entries(raw_config)
    if not raw_models and not allow_empty and managed_schema_version(raw_config) is None:
        raise RuntimeError("model.yaml must define at least one model")

    models = {}
    for request_model, model_config in raw_models.items():
        if not isinstance(model_config, dict):
            raise RuntimeError(f"Invalid config for model '{request_model}'")

        api_key = model_config.get("api_key")
        base_url = model_config.get("base_url")
        style = normalize_model_style(model_config.get("style"))
        upstream_model = model_config.get("upstream_model") or request_model
        extra_params = model_config.get("extra_params") or {}
        stream_include_usage = model_config.get("stream_include_usage", True)
        concurrency = model_config.get("concurrency", DEFAULT_MODEL_CONCURRENCY)
        backend = model_config.get("backend")

        if not base_url:
            raise RuntimeError(f"Model '{request_model}' missing base_url")
        if not style:
            raise RuntimeError(
                f"Model '{request_model}' has invalid style '{model_config.get('style')}'"
            )
        if style != "mineru" and not api_key:
            raise RuntimeError(f"Model '{request_model}' missing api_key")
        if style == "mineru" and (not isinstance(backend, str) or not backend.strip()):
            raise RuntimeError(f"Model '{request_model}' missing backend")
        if not isinstance(extra_params, dict):
            raise RuntimeError(f"Model '{request_model}' extra_params must be a mapping")
        if not isinstance(stream_include_usage, bool):
            raise RuntimeError(f"Model '{request_model}' stream_include_usage must be a boolean")
        if not isinstance(concurrency, int) or isinstance(concurrency, bool) or concurrency < 1:
            raise RuntimeError(f"Model '{request_model}' concurrency must be a positive integer")

        base_url = str(base_url).rstrip("/")
        pool_identity = f"{base_url}|{upstream_model}"

        route = {
            "name": request_model,
            "api_key": api_key,
            "base_url": base_url,
            "style": style,
            "upstream_model": upstream_model,
            "extra_params": dict(extra_params),
            "stream_include_usage": stream_include_usage,
            "concurrency": concurrency,
            "pool_id": sha256(pool_identity.encode("utf-8")).hexdigest(),
        }
        if style == "mineru":
            route["backend"] = backend.strip()
        models[request_model] = route

    pool_limits = {}
    for route in models.values():
        existing_limit = pool_limits.setdefault(route["pool_id"], route["concurrency"])
        if existing_limit != route["concurrency"]:
            raise RuntimeError(
                "Models sharing the same base_url and upstream_model must use the same concurrency"
            )

    return {
        "redis_url": redis_url,
        "models": models,
    }


def load_runtime_config():
    config = load_model_config()
    routes = config["models"]
    mineru_routes = [route for route in routes.values() if route["style"] == "mineru"]
    if len(mineru_routes) > 1:
        raise RuntimeError("model.yaml can define only one style: mineru route")
    return config["redis_url"], routes, mineru_routes[0] if mineru_routes else None


REDIS_URL, MODEL_ROUTES, MINERU_ROUTE = load_runtime_config()


def get_expected_route_style(request_path: str) -> str:
    if request_path in {"/v1/chat/completions", "/v1/responses"}:
        return "chat"
    if request_path == "/v1/embeddings":
        return "embedding"
    raise ValueError(f"Unsupported request path: {request_path}")


def resolve_model_route(request_path: str, request_model: str | None, routes=None) -> tuple[
    dict | None, str | None, int | None]:
    if not request_model:
        return None, "Missing required field: model", 400

    route = (MODEL_ROUTES if routes is None else routes).get(request_model)
    if not route:
        return None, f"Unknown model: {request_model}", 404

    expected_style = get_expected_route_style(request_path)
    if route["style"] != expected_style:
        return None, f"Model '{request_model}' is not available for {request_path}", 400

    return route, None, None


def build_json_preview(payload) -> str:
    return json.dumps(payload, ensure_ascii=False, indent=2)


def get_response_preview(payload) -> str:
    """Extract display text from a Responses API payload when available."""
    if not isinstance(payload, dict):
        return build_json_preview(payload)

    output_text = payload.get("output_text")
    if isinstance(output_text, str):
        return output_text

    text_parts = []
    for output in payload.get("output", []):
        if not isinstance(output, dict):
            continue
        for content in output.get("content", []):
            if isinstance(content, dict) and isinstance(content.get("text"), str):
                text_parts.append(content["text"])
    return "".join(text_parts) or build_json_preview(payload)


def attach_proxy_error(
        request,
        upstream_path: str,
        error_message: str,
        *,
        stage: str,
        status: int,
):
    request["close_error"] = error_message
    request["close_error_stage"] = stage
    request["close_error_status"] = status
    request["close_upstream_path"] = upstream_path


async def proxy_json_request(request, upstream_path: str):
    proxy_req = request.get("proxy_req")
    if not proxy_req:
        return web.json_response({"error": "Invalid request"}, status=400)

    route, route_error, route_status = resolve_model_route(
        request.path,
        proxy_req.get("model"),
        request.get("model_routes"),
    )
    if route_error:
        attach_proxy_error(
            request,
            upstream_path,
            route_error,
            stage="model_route",
            status=route_status,
        )
        record_stats(request, success=False)
        return web.json_response({"error": route_error}, status=route_status)

    request["stats_route"] = route
    upstream_req = dict(proxy_req)
    upstream_req["model"] = route["upstream_model"]
    if upstream_req.get("stream") and request.path == "/v1/chat/completions" and route["stream_include_usage"]:
        stream_options = upstream_req.get("stream_options")
        if stream_options is None:
            stream_options = {}
            upstream_req["stream_options"] = stream_options
        if isinstance(stream_options, dict):
            stream_options = dict(stream_options)
            upstream_req["stream_options"] = stream_options
            stream_options.setdefault("include_usage", True)
    # The proxy sets this vendor extension only through the route configuration.
    upstream_req.pop("enable_thinking", None)
    if route["extra_params"]:
        upstream_req.update(route["extra_params"])
    if (thinking_by_path := route.get("thinking_params")) and (thinking := thinking_by_path.get(upstream_path)):
        apply_thinking_params(upstream_req, thinking)

    managed = route.get("managed", False)
    legacy_transport = route.get("legacy_transport", not managed)
    session = (
        request.app[MODEL_CONFIG_KEY].session_for(route["public_upstream"]) if managed
        else request.app["client_session"]
    )
    url = managed_endpoint(route["base_url"], upstream_path) if managed else f"{route['base_url']}{upstream_path}"
    headers = auth_headers(route["api_key"]) if managed else {"Authorization": f"Bearer {route['api_key']}"}
    headers["Content-Type"] = "application/json"
    upstream_start_ts = time.monotonic()
    if not managed:
        print(upstream_req)
    try:
        async with session.post(
                url,
                headers=headers,
                json=upstream_req,
                ssl=not legacy_transport,
                allow_redirects=not managed,
                timeout=ClientTimeout(total=300)
        ) as resp:
            if resp.status != 200:
                error_message = (
                    f"LLM API Error: {await resp.text()}" if legacy_transport else f"Upstream returned HTTP {resp.status}"
                )
                attach_proxy_error(
                    request,
                    upstream_path,
                    error_message,
                    stage="upstream_response",
                    status=resp.status,
                )
                record_stats(request, success=False)
                return web.json_response(
                    {"error": error_message},
                    status=resp.status
                )

            if not upstream_req.get("stream"):
                try:
                    result = await resp.json()
                except (aiohttp.ContentTypeError, json.JSONDecodeError) as exc:
                    if legacy_transport:
                        response_text = await resp.text()
                        error_message = f"Response parse error: {response_text or str(exc)}"
                    else:
                        error_message = "Upstream returned invalid JSON"
                    attach_proxy_error(
                        request,
                        upstream_path,
                        error_message,
                        stage="response_parse",
                        status=502,
                    )
                    record_stats(request, success=False)
                    return web.json_response({"error": error_message}, status=502)
                if request.path == "/v1/chat/completions":
                    request["response_preview"] = build_json_preview(result)
                elif request.path == "/v1/responses":
                    request["response_preview"] = get_response_preview(result)
                record_stats(request, success=True, usage=result)
                return web.json_response(result)

            # 透传上游流，并从事件中提取 usage。
            response = web.StreamResponse(
                status=resp.status,
                headers={"Content-Type": "text/event-stream; charset=utf-8"},
            )
            await response.prepare(request)

            last_usage = None
            stream_failed = False
            stream_preview_parts = []
            async for chunk in resp.content:
                chunk_str = chunk.decode("utf-8", errors="ignore")
                data = chunk_str.lstrip()
                if data.startswith("data:") and data[5:].strip() != "[DONE]":
                    try:
                        payload = json.loads(data[5:].strip())
                        if not isinstance(payload, dict):
                            payload = {}
                        if payload.get("error") or payload.get("type") in {"error", "response.failed",
                                                                           "response.incomplete"}:
                            stream_failed = True
                        if usage := extract_usage(payload):
                            last_usage = usage
                        if request.path == "/v1/chat/completions":
                            for choice in payload.get("choices", []):
                                delta = choice.get("delta", {})
                                content = delta.get("content")
                                if isinstance(content, str):
                                    stream_preview_parts.append(content)
                        elif request.path == "/v1/responses" and payload.get("type") == "response.output_text.delta":
                            delta = payload.get("delta")
                            if isinstance(delta, str):
                                stream_preview_parts.append(delta)
                    except (json.JSONDecodeError, KeyError):
                        pass
                await response.write(chunk)

            if request.path in {"/v1/chat/completions", "/v1/responses"} and stream_preview_parts:
                request["response_preview"] = "".join(stream_preview_parts)
            await response.write_eof()
            if stream_failed:
                attach_proxy_error(request, upstream_path, "Upstream stream reported an error", stage="upstream_stream",
                                   status=502)
            record_stats(request, success=not stream_failed, usage=last_usage)
            return response

    except Exception as exc:
        attach_proxy_error(
            request,
            upstream_path,
            f"Internal error: {exc}" if legacy_transport else "Upstream request failed",
            stage="proxy_exception",
            status=500,
        )
        if not managed:
            traceback.print_exc()
        record_stats(request, success=False)
        return web.json_response({"error": "Internal error"}, status=500)
    finally:
        request["upstream_ms"] = int((time.monotonic() - upstream_start_ts) * 1000)


async def chat(request):
    return await proxy_json_request(request, "/v1/chat/completions")


async def responses(request):
    return await proxy_json_request(request, "/v1/responses")


async def embeddings(request):
    return await proxy_json_request(request, "/v1/embeddings")


async def build_mineru_form_data(request, backend: str) -> aiohttp.FormData:
    form_data = aiohttp.FormData()

    if request.content_type.startswith("multipart/"):
        reader = await request.multipart()
        while part := await reader.next():
            if part.name == "backend":
                await part.release()
                continue
            if part.filename:
                field_options = {"filename": part.filename}
                if content_type := part.headers.get("Content-Type"):
                    field_options["content_type"] = content_type
                form_data.add_field(
                    part.name,
                    await part.read(),
                    **field_options,
                )
            else:
                form_data.add_field(part.name, await part.text())
    elif request.content_type == "application/x-www-form-urlencoded":
        fields = await request.post()
        for name, value in fields.items():
            if name != "backend":
                form_data.add_field(name, value)
    else:
        raise web.HTTPBadRequest(text="MinerU /file_parse expects form data")

    form_data.add_field("backend", backend)
    return form_data


async def mineru_file_parse(request):
    route = request.get("mineru_route", MINERU_ROUTE)
    if route is None:
        invalid = request.get("mineru_selector_invalid")
        error_message = "Unknown MinerU route" if invalid else "MinerU is not configured"
        status = 404 if invalid else 503
        attach_proxy_error(request, "/file_parse", error_message, stage="mineru_route", status=status)
        record_stats(request, success=False)
        return web.json_response({"error": error_message}, status=status)

    managed = route.get("managed", False)
    legacy_transport = route.get("legacy_transport", not managed)
    try:
        form_data = await build_mineru_form_data(request, route["backend"])
        headers = auth_headers(route["api_key"]) if managed else {}
        if accept := request.headers.get("Accept"):
            headers["Accept"] = accept

        session = (
            request.app[MODEL_CONFIG_KEY].session_for(route["public_upstream"]) if managed
            else request.app["client_session"]
        )
        async with session.post(
                f"{route['base_url']}/file_parse",
                headers=headers,
                data=form_data,
                allow_redirects=not managed,
                timeout=ClientTimeout(total=300),
        ) as response:
            response_body = await response.read()
            content_type = response.headers.get("Content-Type", "application/octet-stream")
            success = 200 <= response.status < 300
            if "json" in content_type.lower():
                try:
                    request["response_preview"] = build_json_preview(json.loads(response_body))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    pass
            if not success:
                attach_proxy_error(
                    request,
                    "/file_parse",
                    response_body.decode("utf-8", errors="replace")[:10_000] if legacy_transport
                    else f"Upstream returned HTTP {response.status}",
                    stage="mineru_response",
                    status=response.status,
                )
            record_stats(request, success=success)
            return web.Response(status=response.status, body=response_body, headers={"Content-Type": content_type})
    except web.HTTPException as exc:
        attach_proxy_error(request, "/file_parse", exc.text, stage="mineru_request", status=exc.status)
        record_stats(request, success=False)
        return web.json_response({"error": exc.text}, status=exc.status)
    except Exception as exc:
        error_message = f"MinerU proxy error: {exc}" if legacy_transport else "MinerU upstream request failed"
        attach_proxy_error(request, "/file_parse", error_message, stage="mineru_proxy", status=502)
        record_stats(request, success=False)
        return web.json_response({"error": error_message}, status=502)


async def startup(app):
    app["redis"] = Redis.from_url(REDIS_URL, encoding="utf-8", decode_responses=True)
    start_broadcast(app)
    app["client_session"] = ClientSession(timeout=ClientTimeout(total=300))
    await start_stats(app)


async def cleanup(app):
    await stop_stats(app)
    await stop_broadcast(app)
    await app["redis"].close()
    await app["client_session"].close()


model_config_api = ModelConfigAPI(ModelConfigStore(CONFIG_PATH, set(), parse_model_config))
stats_view = StatsView(MODEL_ROUTES, BROADCAST_CHANNEL, Path(__file__).resolve().parent / "static")

model_config_ui = ModelConfigUI.from_environment()


app = web.Application(
    middlewares=[
        request_log_middleware,
        create_connection_broadcast_middleware(MINERU_ROUTE),
        model_concurrency_pool_middleware,
        model_config_http_errors,
    ],
    client_max_size=500 * 1024 * 1024,
)
app[MODEL_CONFIG_KEY] = model_config_api
app.cleanup_ctx.append(model_config_api.lifecycle)

app.router.add_post("/v1/chat/completions", chat)
app.router.add_post("/v1/responses", responses)
app.router.add_post("/v1/embeddings", embeddings)
app.router.add_post("/file_parse", mineru_file_parse)

app.router.add_get("/admin/model-config/providers", model_config_api.handle_errors(model_config_api.providers))
app.router.add_get("/admin/model-config/credentials", model_config_api.handle_errors(model_config_api.credentials))
app.router.add_post("/admin/model-config/credentials", model_config_api.handle_errors(model_config_api.credentials))
app.router.add_patch("/admin/model-config/credentials/{id}",
                     model_config_api.handle_errors(model_config_api.credential))
app.router.add_delete("/admin/model-config/credentials/{id}",
                      model_config_api.handle_errors(model_config_api.credential))
app.router.add_get("/admin/model-config/models", model_config_api.handle_errors(model_config_api.models))
app.router.add_post("/admin/model-config/models", model_config_api.handle_errors(model_config_api.models))
app.router.add_get("/admin/model-config/models/by-category",
                   model_config_api.handle_errors(model_config_api.models_by_category))
app.router.add_get("/admin/model-config/models/{id}", model_config_api.handle_errors(model_config_api.model))
app.router.add_patch("/admin/model-config/models/{id}", model_config_api.handle_errors(model_config_api.model))
app.router.add_delete("/admin/model-config/models/{id}", model_config_api.handle_errors(model_config_api.model))
app.router.add_put("/admin/model-config/models/{id}/default",
                   model_config_api.handle_errors(model_config_api.model_default))
app.router.add_post("/admin/model-config/models/{id}/disable",
                    model_config_api.handle_errors(model_config_api.disable_model))
app.router.add_put("/admin/model-config/defaults/{scene}/{kind}",
                   model_config_api.handle_errors(model_config_api.default_model))
app.router.add_post("/admin/model-config/discover", model_config_api.handle_errors(model_config_api.diagnostics))
app.router.add_post("/admin/model-config/test", model_config_api.handle_errors(model_config_api.diagnostics))
app.router.add_get("/model-catalog", model_config_api.handle_errors(model_config_api.catalog))

app.router.add_get("/stats", stats_view.stats)
app.router.add_get("/authorization-mappings", stats_view.authorization_mappings)
app.router.add_post("/authorization-mappings", stats_view.authorization_mappings)
app.router.add_delete("/authorization-mappings", stats_view.authorization_mappings)
app.router.add_get("/project-mappings", stats_view.project_mappings)
app.router.add_post("/project-mappings", stats_view.project_mappings)
app.router.add_delete("/project-mappings", stats_view.project_mappings)
app.router.add_get("/", stats_view.monitor)
app.router.add_get("/monitor", stats_view.monitor)
app.router.add_get("/events", create_events_view(BROADCAST_CHANNEL, REALTIME_STATS_CHANNEL))

if model_config_ui:
    app.router.add_get("/model-config/", model_config_ui)
    app.router.add_get("/model-config/{asset}", model_config_ui)

app.on_startup.append(startup)
app.on_cleanup.append(cleanup)

if __name__ == "__main__":
    web.run_app(app, port=8082, access_log=logging.getLogger("aiohttp.access"))
