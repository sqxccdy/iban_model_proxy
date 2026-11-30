"""Transactional YAML storage and validation for the ModelConfig directory."""

import fcntl
import hmac
import os
import tempfile
import time
from dataclasses import dataclass
from hashlib import sha256
from uuid import uuid4

from src.model_config_upstream import (
    GENERATIVE_REQUEST_PATHS, PROVIDERS, SCENES, ConfigError, normalize_base_url, thinking_params,
    uses_public_upstream,
)

LEGACY_METADATA = "model_config"
SCHEMA_VERSION = 4
NESTED_SCHEMA_VERSION = 1
ROUTE_KEY_SCHEMA_VERSION = 2
SUFFIXED_SCHEMA_VERSION = 3
FLAT_SCHEMA_VERSIONS = (SUFFIXED_SCHEMA_VERSION, SCHEMA_VERSION)
SCHEMA_KEY = "_schema_version"
GENERATION_KEY = "_generation"
CREDENTIALS_KEY = "_credentials"
METADATA_KEYS = {SCHEMA_KEY, GENERATION_KEY, CREDENTIALS_KEY}
RESERVED_ROUTE_KEYS = METADATA_KEYS | {"redis_url"}
MANAGED_ROUTE_PREFIX = "managed-"
LEGACY_KEY_SUFFIX = "--legacy"
MAX_CONFIG_BYTES = 4 * 1024 * 1024


def old_metadata(document):
    section = document.get(LEGACY_METADATA)
    if isinstance(section, dict) and "schema_version" in section:
        return section
    return None


def managed_schema_version(document):
    if type(document.get(SCHEMA_KEY)) is int:
        return document[SCHEMA_KEY]
    section = old_metadata(document)
    return section["schema_version"] if section is not None else None


def flat_managed_entries(document, version):
    if version not in (ROUTE_KEY_SCHEMA_VERSION, *FLAT_SCHEMA_VERSIONS):
        return {}
    return {
        name: entry
        for name, entry in document.items()
        if isinstance(name, str) and isinstance(entry, dict)
        and entry.get("config_type") == "managed" and "style" not in entry
        and (version != ROUTE_KEY_SCHEMA_VERSION or name.startswith(MANAGED_ROUTE_PREFIX))
    }


def legacy_model_wrapper(document):
    if managed_schema_version(document) in (ROUTE_KEY_SCHEMA_VERSION, *FLAT_SCHEMA_VERSIONS):
        return None
    if "models" in document:
        return mapping(document["models"], "models")
    return None


def legacy_model_entries(document):
    version = managed_schema_version(document)
    wrapper = legacy_model_wrapper(document)
    managed_keys = flat_managed_entries(document, version)
    reserved = METADATA_KEYS if version in FLAT_SCHEMA_VERSIONS else set()
    if old_metadata(document) is not None:
        reserved = reserved | {LEGACY_METADATA}
    legacy = {}
    for key, entry in document.items():
        if key == "redis_url" or key in reserved or key in managed_keys:
            continue
        if wrapper is not None:
            if key == "models" or not isinstance(entry, dict) or "style" not in entry or "base_url" not in entry:
                continue
        name = key.removesuffix(LEGACY_KEY_SUFFIX) if version == SUFFIXED_SCHEMA_VERSION and isinstance(key, str) else key
        if name in legacy and legacy[name] != entry:
            raise conflict("The same legacy model name is defined more than once", model=name)
        legacy[name] = entry
    if wrapper is not None:
        for name, entry in wrapper.items():
            if name == "redis_url":
                continue
            if name in legacy and legacy[name] != entry:
                raise conflict("The same model name is defined at the top level and under models", model=name)
            legacy.setdefault(name, entry)
    return legacy


def empty_section():
    return {"schema_version": SCHEMA_VERSION, "generation": 0, "credentials": {}, "models": {}}


def records_by_id(entries, field, *, route_keys=False):
    records = {}
    for key, entry in entries.items():
        entry = mapping(entry, field)
        identifier = entry.get("id")
        required_text(identifier, f"{field}.id")
        if identifier in records:
            raise ConfigError("A stored ID is used more than once", field=field)
        record = entry.copy()
        del record["id"]
        if route_keys:
            if key in RESERVED_ROUTE_KEYS or record.get("route_name", key) != key:
                raise conflict("Invalid YAML key for this model route", "route_name", model=key)
            record["route_name"] = key
            record.setdefault("name", key)
        records[identifier] = record
    return records


def put_yaml_entry(mapping, key, entry, comment):
    if key in mapping:
        raise conflict("A generated YAML configuration key is already in use", model=key)
    mapping[key] = entry
    if comment is not None:
        mapping.ca.items[key] = comment


def put_yaml_route(mapping, name, entry, comment):
    if name in RESERVED_ROUTE_KEYS:
        raise conflict("Model route name is reserved by the YAML configuration", "route_name", model=name)
    put_yaml_entry(mapping, name, entry, comment)


def required_text(value, field, *, limit=256):
    if not isinstance(value, str) or not value.strip() or len(value) > limit:
        raise ConfigError(f"Enter a nonempty string up to {limit} characters", field=field)
    return value.strip()


def mapping(value, field):
    if not isinstance(value, dict):
        raise ConfigError("Expected an object", field=field)
    return value


def flag(value, field):
    if type(value) is not bool:
        raise ConfigError("Expected a boolean", field=field)
    return value


def missing(resource):
    return ConfigError(f"{resource} was not found", status=404, code="not_found")


def check_revision(actual, expected):
    if not hmac.compare_digest(actual, expected):
        raise ConfigError(
            "Configuration changed. Reload before saving.",
            status=412, code="revision_conflict",
        )


def model_stats_name(identifier, model):
    original = model.get("legacy_route")
    return original["name"] if original else MANAGED_ROUTE_PREFIX + identifier


def conflict(message, field=None, *, code="conflict", **details):
    return ConfigError(message, status=409, code=code, field=field, **details)


def selection(scene, kind=None):
    if not isinstance(scene, str) or scene not in SCENES:
        raise ConfigError("Unknown usage scene", field="scene")
    if kind is not None and kind not in SCENES[scene]:
        raise ConfigError("This kind is unavailable for the selected scene", field="kind")


def normalized_name(name):
    return " ".join(name.split()).casefold()


def choose_route_name(scene, name, occupied):
    if name not in occupied and name not in RESERVED_ROUTE_KEYS:
        return name
    qualified = f"{scene}/{name}"
    if qualified not in occupied:
        return qualified
    suffix = 2
    while f"{qualified}-{suffix}" in occupied:
        suffix += 1
    return f"{qualified}-{suffix}"


def populate_route_names(state, legacy_names):
    occupied = set(legacy_names)
    for model in state["models"].values():
        if "route_name" in model:
            name = required_text(model["route_name"], "route_name", limit=512)
            if name != model["route_name"]:
                raise ConfigError("Invalid stored model route name", field="route_name")
            if name in occupied:
                raise conflict("Model route name is already in use", "route_name")
            occupied.add(name)
    for model in state["models"].values():
        if "route_name" not in model:
            name = choose_route_name(model["scene"], model["name"], occupied)
            model["route_name"] = name
            occupied.add(name)


def public_connection(connection):
    return {key: connection[key] for key in ("provider_id", "name", "base_url")} | {
        "has_key": bool(connection.get("encrypted_key"))
    }


def public_model(identifier, model):
    result = {key: model[key] for key in (
        "scene", "kind", "name", "route_name", "thinking", "enabled", "is_default",
    )}
    result["settings"] = {
        key: model["settings"][key] for key in ("max_concurrency", "backend", "stream_include_usage")
        if key in model["settings"]
    }
    for side in ("primary", "backup"):
        source = model[side]
        result[side] = None if source is None else {
            key: public_connection(value) if key == "connection" else value
            for key, value in source.items() if key in {"connection", "credential_id", "model_id", "mode"}
        }
    return {"id": identifier, **result}


@dataclass(frozen=True)
class RouteSnapshot:
    routes: dict
    mineru: dict | None
    stamp: tuple
    model_labels: dict


@dataclass
class ConfigDocument:
    yaml: dict
    state: dict
    revision: str
    stamp: tuple


class ModelConfigStore:
    def __init__(self, path, master_key, extra_origins, parse_legacy):
        from cryptography.fernet import Fernet

        self.path = path
        self.lock_path = path.with_name(path.name + ".lock")
        self.cipher = Fernet(master_key.encode("ascii"))
        self.extra_origins = extra_origins
        self.parse_legacy = parse_legacy

    @staticmethod
    def yaml_codec():
        from ruamel.yaml import YAML

        codec = YAML()
        codec.preserve_quotes = True
        # Match the legacy PyYAML reader for existing unquoted scalars.
        codec.version = (1, 1)
        return codec

    @staticmethod
    def stamp(info):
        return info.st_ino, info.st_mtime_ns, info.st_ctime_ns, info.st_size

    def read(self):
        with self.path.open("rb") as file:
            content = file.read(MAX_CONFIG_BYTES + 1)
            stamp = self.stamp(os.fstat(file.fileno()))
        if len(content) > MAX_CONFIG_BYTES:
            raise ConfigError("Configuration file is too large")
        document = mapping(self.yaml_codec().load(content.decode("utf-8")), "model.yaml")
        state = self.read_state(document)
        state["legacy_route_names"] = set(legacy_model_entries(document))
        populate_route_names(state, state["legacy_route_names"])
        return ConfigDocument(document, state, sha256(content).hexdigest(), stamp)

    @staticmethod
    def read_state(document):
        version = managed_schema_version(document)
        if version is None and old_metadata(document) is None:
            return empty_section()
        if type(version) is not int or version not in (
            NESTED_SCHEMA_VERSION, ROUTE_KEY_SCHEMA_VERSION, *FLAT_SCHEMA_VERSIONS,
        ):
            raise ConfigError("Unsupported model configuration schema version")
        if version in FLAT_SCHEMA_VERSIONS:
            if old_metadata(document) is not None:
                raise ConfigError("Configuration metadata is defined in two formats")
            generation = document.get(GENERATION_KEY)
            credentials = records_by_id(mapping(document.get(CREDENTIALS_KEY), CREDENTIALS_KEY), CREDENTIALS_KEY)
            models = records_by_id(
                flat_managed_entries(document, version), "models", route_keys=version == SCHEMA_VERSION,
            )
        else:
            section = old_metadata(document)
            if section is None:
                raise ConfigError("Model configuration metadata is missing")
            generation = section.get("generation")
            credentials = mapping(section.get("credentials"), "credentials")
            if version == NESTED_SCHEMA_VERSION:
                models = mapping(section.get("models"), "models")
            else:
                if "models" in section:
                    raise ConfigError("Managed model entries must be at the top level")
                models = {
                    name.removeprefix(MANAGED_ROUTE_PREFIX): entry
                    for name, entry in flat_managed_entries(document, version).items()
                }

        if type(generation) is not int or not 0 <= generation < 10**20:
            raise ConfigError("Invalid configuration generation")
        return {"schema_version": version, "generation": generation, "credentials": credentials, "models": models}

    def refresh(self, previous=None):
        if previous and previous.stamp == self.stamp(self.path.stat()):
            return previous
        return self.compile(self.read())

    def transact(self, revision, update):
        return self.transact_document(revision, lambda document: update(document.state))

    def transact_document(self, revision, update):
        # The lock belongs to a separate, stable file. Open it in the worker performing the write.
        fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
        try:
            deadline = time.monotonic() + 3
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise ConfigError("Configuration file is busy", status=503, code="config_busy")
                    time.sleep(0.025)

            document = self.read()
            check_revision(document.revision, revision)
            result = update(document)
            document.state["generation"] = max(document.state["generation"] + 1, time.time_ns())
            self.flatten(document)
            self.compile(document)
            return result, self.commit(document.yaml)
        finally:
            os.close(fd)

    @staticmethod
    def flatten(document):
        from ruamel.yaml.comments import CommentedMap

        raw, state = document.yaml, document.state
        version = managed_schema_version(raw)
        metadata = old_metadata(raw)
        wrapper = legacy_model_wrapper(raw)
        legacy = legacy_model_entries(raw)
        if wrapper is not None:
            known_keys = {"models", "redis_url", *legacy}
            if metadata is not None:
                known_keys.add(LEGACY_METADATA)
            if raw.keys() - known_keys:
                raise ConfigError("Unrecognized options in the legacy configuration")
        if metadata is not None and metadata.keys() - {"schema_version", "generation", "credentials", "models"}:
            raise ConfigError("Unrecognized options in the legacy model configuration metadata")

        result = CommentedMap()
        result.ca.comment = raw.ca.comment
        if "redis_url" in raw:
            put_yaml_entry(result, "redis_url", raw["redis_url"], raw.ca.items.get("redis_url"))

        for name, entry in legacy.items():
            if not isinstance(name, str):
                raise ConfigError("Legacy model names must be strings")
            if name in raw and raw[name] is entry:
                comment = raw.ca.items.get(name)
            elif version == SUFFIXED_SCHEMA_VERSION:
                comment = raw.ca.items.get(name + LEGACY_KEY_SUFFIX)
            else:
                comment = wrapper.ca.items.get(name) if wrapper is not None else None
            put_yaml_route(result, name, entry, comment)

        model_comments = {}
        credential_comments = {}
        if metadata is not None:
            credential_comments = metadata["credentials"].ca.items
            if version == NESTED_SCHEMA_VERSION:
                model_comments = metadata["models"].ca.items
        elif version in FLAT_SCHEMA_VERSIONS:
            credential_comments = {
                entry["id"]: raw[CREDENTIALS_KEY].ca.items.get(key)
                for key, entry in raw[CREDENTIALS_KEY].items()
            }
        for key, entry in flat_managed_entries(raw, version).items():
            identifier = entry["id"] if version in FLAT_SCHEMA_VERSIONS else key.removeprefix(MANAGED_ROUTE_PREFIX)
            model_comments[identifier] = raw.ca.items.get(key)

        for identifier, entry in state["models"].items():
            record = entry.copy()
            route_name = record.pop("route_name")
            if record["name"] == route_name:
                del record["name"]
            record.update({"id": identifier, "config_type": "managed"})
            put_yaml_route(result, route_name, record, model_comments.get(identifier))

        credentials = CommentedMap()
        for identifier, entry in state["credentials"].items():
            record = entry.copy()
            record["id"] = identifier
            provider_name = PROVIDERS[entry["provider_id"]][0]
            key = provider_name + "--" + identifier
            put_yaml_entry(credentials, key, record, credential_comments.get(identifier))
        result[SCHEMA_KEY] = SCHEMA_VERSION
        result[GENERATION_KEY] = state["generation"]
        result[CREDENTIALS_KEY] = credentials
        document.yaml = result
        state["schema_version"] = SCHEMA_VERSION

    def commit(self, document):
        fd, temp_path = tempfile.mkstemp(prefix=".model.yaml-", dir=self.path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as file:
                self.yaml_codec().dump(document, file)
                file.flush()
                writer_info = os.fstat(file.fileno())
                if writer_info.st_size > MAX_CONFIG_BYTES:
                    raise ConfigError("Configuration file would exceed the maximum size")
                os.fsync(file.fileno())
            with open(temp_path, "rb") as file:
                revision = sha256(file.read()).hexdigest()
            os.replace(temp_path, self.path)
            directory = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
            return revision
        finally:
            if os.path.exists(temp_path):
                os.unlink(temp_path)

    def connection(self, payload, field, *, previous=None, source_type):
        fields = {"provider_id", "name", "base_url", "api_key", "has_key"}
        if set(payload) - fields:
            raise ConfigError("Unknown connection fields", field=field)
        provider = required_text(payload.get("provider_id"), f"{field}.provider_id")
        if provider not in PROVIDERS or PROVIDERS[provider][1] != source_type:
            raise ConfigError("Invalid provider type", field=f"{field}.provider_id")
        name = required_text(payload.get("name"), f"{field}.name")
        url = normalize_base_url(
            payload.get("base_url"), self.extra_origins, f"{field}.base_url",
        )
        same_origin = previous and previous["base_url"] == url and previous["provider_id"] == provider
        key = self.encrypt_key(payload.get("api_key"), f"{field}.api_key")
        if key is None and same_origin:
            key = previous.get("encrypted_key")
        if source_type == "cloud" and not key:
            raise ConfigError("An API Key is required", field=f"{field}.api_key")
        return {"provider_id": provider, "name": name, "base_url": url, "encrypted_key": key}

    def encrypt_key(self, value, field):
        if value is None or (isinstance(value, str) and not value.strip()):
            return None
        key = required_text(value, field, limit=8192)
        if any(ord(char) < 33 or ord(char) > 126 for char in key):
            raise ConfigError("API Key must be a single visible ASCII token", field=field)
        return self.cipher.encrypt(key.encode()).decode("ascii")

    def reveal_key(self, connection):
        from cryptography.fernet import InvalidToken

        encrypted = connection.get("encrypted_key")
        if encrypted:
            try:
                return self.cipher.decrypt(encrypted.encode("ascii")).decode("ascii")
            except (InvalidToken, ValueError, AttributeError):
                raise ConfigError("Stored API Key could not be decrypted", status=503, code="key_unavailable") from None
        return None

    def add_credential(self, state, payload, field="credential"):
        connection = self.connection(payload, field, source_type="cloud")
        identifier = uuid4().hex
        state["credentials"][identifier] = connection
        return identifier, connection

    def source(self, state, payload, kind, field, *, prior=None, save=False, diagnostic=None):
        source = mapping(payload, field)
        if set(source) - {"credential_id", "connection", "model_id", "mode"}:
            raise ConfigError("Unknown source fields", field=field)
        reference = source.get("credential_id")
        connection = source.get("connection")
        if (reference is None) == (connection is None):
            raise ConfigError("Choose a saved credential or supply connection details", field=field)

        if reference is not None:
            reference = required_text(reference, f"{field}.credential_id")
            if reference not in state["credentials"]:
                raise ConfigError("Credential was not found", field=f"{field}.credential_id")
            result = {"credential_id": reference}
        else:
            connection = mapping(connection, f"{field}.connection")
            provider = connection.get("provider_id")
            source_type = PROVIDERS.get(provider, ("", None, ""))[1] if isinstance(provider, str) else None
            if diagnostic and source_type and connection.get("name") in (None, ""):
                connection = {**connection, "name": PROVIDERS[provider][0]}
            if source_type == "cloud" and save:
                reference, _ = self.add_credential(state, connection, f"{field}.connection")
                result = {"credential_id": reference}
            else:
                previous = prior.get("connection") if prior else None
                result = {"connection": self.connection(
                    connection, f"{field}.connection", previous=previous, source_type=source_type or "local",
                )}

        provider = self.resolve_connection(state, result)["provider_id"]
        if (provider == "mineru") != (kind == "MinerU"):
            raise ConfigError("MinerU requires a MinerU local service", field=field)
        if kind != "MinerU":
            if diagnostic != "discover":
                result["model_id"] = required_text(source.get("model_id"), f"{field}.model_id")
            mode = source.get("mode", "list")
            if mode not in ("list", "manual"):
                raise ConfigError("Choose list or manual mode", field=f"{field}.mode")
            result["mode"] = mode
        return result

    @staticmethod
    def resolve_connection(state, source):
        if "credential_id" in source:
            return state["credentials"][source["credential_id"]]
        return source["connection"]

    def model(self, state, payload, previous=None):
        previous = previous or {}
        allowed = {"scene", "kind", "name", "primary", "backup", "thinking", "enabled", "settings"}
        if set(payload) - allowed:
            raise ConfigError("Unknown model fields")
        scene = payload.get("scene", previous.get("scene"))
        kind = required_text(payload.get("kind", previous.get("kind")), "kind")
        selection(scene, kind)
        name = required_text(payload.get("name", previous.get("name")), "name")
        route_name = previous.get("route_name")
        if route_name is None or (previous["scene"], previous["name"]) != (scene, name):
            occupied = set(state.get("legacy_route_names", ()))
            occupied.update(
                model["route_name"] for model in state["models"].values() if model is not previous
            )
            route_name = choose_route_name(scene, name, occupied)
        enabled = flag(payload.get("enabled", previous.get("enabled", True) if scene == "pipeline" else True), "enabled")
        if scene != "pipeline" and not enabled:
            raise ConfigError("This scene does not support disabling a model", field="enabled")
        thinking = flag(payload.get("thinking", previous.get("thinking", False) if kind in ("LLM", "VLM") else False), "thinking")
        if thinking and kind not in ("LLM", "VLM"):
            raise ConfigError("This kind does not support thinking", field="thinking")

        settings = previous.get("settings", {}) | mapping(payload.get("settings", {}), "settings")
        if set(settings) - {"max_concurrency", "backend", "stream_include_usage"}:
            raise ConfigError("Unknown model settings", field="settings")
        concurrency = settings.get("max_concurrency", 8)
        if type(concurrency) is not int or not 1 <= concurrency <= 1000:
            raise ConfigError("Maximum concurrency must be an integer from 1 to 1000", field="settings.max_concurrency")
        normalized_settings = {"max_concurrency": concurrency}
        if kind == "MinerU":
            normalized_settings["backend"] = required_text(settings.get("backend"), "settings.backend")
        elif kind in ("LLM", "VLM"):
            normalized_settings["stream_include_usage"] = flag(
                settings.get("stream_include_usage", True), "settings.stream_include_usage",
            )

        result = {
            "scene": scene, "kind": kind, "name": name, "route_name": route_name,
            "thinking": thinking, "enabled": enabled,
            "is_default": previous.get("is_default", False) and (
                previous["scene"], previous["kind"]
            ) == (scene, kind) and enabled,
            "settings": normalized_settings,
        }
        if "legacy_route" in previous:
            # Keep the original metrics key when the model is renamed.
            result["legacy_route"] = previous["legacy_route"]
        for side in ("primary", "backup"):
            if side in payload:
                value = payload[side]
                result[side] = None if side == "backup" and value is None else self.source(
                    state, value, kind, side, prior=previous.get(side), save=True,
                )
            else:
                result[side] = previous.get(side)
                if result[side] is None and side == "primary":
                    raise ConfigError("A primary source is required", field="primary")
        return result

    def compile(self, document):
        try:
            legacy = self.parse_legacy(document.yaml, allow_empty=True)["models"]
        except RuntimeError as exc:
            raise ConfigError(str(exc)) from None
        mineru = [route for route in legacy.values() if route["style"] == "mineru"]
        if len(mineru) > 1:
            raise ConfigError("Only one legacy MinerU route is allowed")
        routes = dict(legacy)
        active_pools = {}
        for route in legacy.values():
            style = route["style"]
            base = route["base_url"] if style == "mineru" else route["base_url"] + "/v1"
            model_id = "" if style == "mineru" else route["upstream_model"]
            active_pools[(base, model_id)] = (route["pool_id"], route["concurrency"], False)

        state = document.state
        names = set()
        for connection in state["credentials"].values():
            name = normalized_name(connection["name"])
            if name in names:
                raise conflict("Credential name is already in use", "name", code="duplicate_name")
            names.add(name)
            self.check_connection(connection, "cloud")

        # Register migrated pool IDs before compiling any routes that may share them.
        use_managed_mineru_default = False
        for model in state["models"].values():
            if "legacy_route" not in model:
                continue
            if model["kind"] == "MinerU":
                use_managed_mineru_default = True
            if model["enabled"]:
                source = model["primary"]
                base_url = self.resolve_connection(state, source)["base_url"]
                model_id = source.get("model_id", "")
                if original := self.original_upstream(model, base_url, model_id):
                    active_pools.setdefault(
                        (base_url, model_id), (original["pool_id"], model["settings"]["max_concurrency"], True),
                    )

        names, active_groups, default_groups, single_groups = set(), set(), set(), set()
        model_labels = {}
        managed_mineru_default = None
        for identifier, model in state["models"].items():
            stats_name = model_stats_name(identifier, model)
            if stats_name in model_labels or stats_name in legacy:
                raise conflict("Model statistics key is already in use", "route_name")
            model_labels[stats_name] = model["route_name"]
            name = normalized_name(model["name"])
            group = model["scene"], model["kind"]
            selection(*group)
            flag(model["thinking"], "thinking")
            flag(model["enabled"], "enabled")
            flag(model["is_default"], "is_default")
            concurrency = model["settings"]["max_concurrency"]
            if type(concurrency) is not int or not 1 <= concurrency <= 1000:
                raise ConfigError("Invalid stored concurrency")
            if group[1] == "MinerU":
                required_text(model["settings"].get("backend"), "settings.backend")
            elif group[1] in ("LLM", "VLM"):
                flag(model["settings"].get("stream_include_usage", True), "settings.stream_include_usage")
            if (group[0], name) in names:
                raise conflict("Model name is already in use in this scene", "name", code="duplicate_name")
            names.add((group[0], name))
            if group[0] != "pipeline":
                if group in single_groups:
                    raise conflict("This scene already has a model of this kind", "kind", code="kind_occupied")
                if not model["enabled"]:
                    raise ConfigError("This scene does not support disabling a model")
                single_groups.add(group)
            if model["enabled"]:
                active_groups.add(group)
            if model["is_default"]:
                if not model["enabled"] or group in default_groups:
                    raise ConfigError("An enabled group must have exactly one default")
                default_groups.add(group)
            self.check_source(state, model["kind"], model["primary"])
            if model["backup"] is not None:
                self.check_source(state, model["kind"], model["backup"])
            if model["enabled"]:
                route = self.compile_route(state, model, active_pools, identifier, stats_name)
                if route["name"] in routes:
                    raise conflict("Model route name is already in use", "route_name")
                routes[route["name"]] = route
                if group == ("pipeline", "MinerU") and model["is_default"]:
                    managed_mineru_default = route

        if active_groups != default_groups:
            raise ConfigError("An enabled group must have exactly one default")
        mineru_default = managed_mineru_default if use_managed_mineru_default else None
        if mineru:
            mineru_default = mineru[0]
        return RouteSnapshot(routes, mineru_default, document.stamp, model_labels)

    def check_connection(self, connection, source_type):
        provider = connection["provider_id"]
        if provider not in PROVIDERS or PROVIDERS[provider][1] != source_type:
            raise ConfigError("Invalid stored provider")
        base = connection["base_url"]
        if normalize_base_url(base, self.extra_origins, "base_url") != base:
            raise ConfigError("Stored API root is not normalized")
        key = self.reveal_key(connection)
        if source_type == "cloud" and not key:
            raise ConfigError("Stored credential is missing its API Key")

    def check_source(self, state, kind, source):
        if "credential_id" in source:
            if source["credential_id"] not in state["credentials"]:
                raise ConfigError("Unknown stored credential reference")
        else:
            self.check_connection(source["connection"], "local")
        provider = self.resolve_connection(state, source)["provider_id"]
        if (provider == "mineru") != (kind == "MinerU"):
            raise ConfigError("MinerU requires a MinerU local service", field="primary")
        if kind != "MinerU":
            required_text(source.get("model_id"), "model_id")

    @staticmethod
    def original_upstream(model, base_url, model_id):
        original = model.get("legacy_route")
        if original and (original["base_url"], original["model_id"]) == (base_url, model_id):
            return original
        return None

    def compile_route(self, state, model, active_pools, identifier, stats_name):
        kind, source = model["kind"], model["primary"]
        connection = self.resolve_connection(state, source)
        base_url, model_id = connection["base_url"], source.get("model_id", "")
        concurrency = model["settings"]["max_concurrency"]
        identity = (base_url, model_id)
        pool_id = sha256(f"managed|{base_url}|{model_id}".encode()).hexdigest()
        pool_id, existing, managed_pool = active_pools.setdefault(identity, (pool_id, concurrency, True))
        if existing != concurrency:
            raise conflict(
                "Routes to the same upstream model must use the same concurrency",
                "settings.max_concurrency", code="concurrency_conflict",
            )
        style = {"MinerU": "mineru", "Embedding": "embedding"}.get(kind, "chat")
        original = self.original_upstream(model, base_url, model_id)
        public_upstream = uses_public_upstream(base_url, self.extra_origins)
        extra_params = dict(original.get("extra_params", {})) if original else {}
        thinking_by_path = {
            path: thinking_params(connection["provider_id"], model_id, model["thinking"], path)
            for path in GENERATIVE_REQUEST_PATHS
        } if style == "chat" else {}
        return {
            "name": model["route_name"], "stats_name": stats_name, "config_id": identifier,
            "managed": True, "public_upstream": public_upstream,
            "legacy_transport": original is not None and not public_upstream, "api_key": self.reveal_key(connection),
            "base_url": base_url, "upstream_model": model_id, "style": style,
            "extra_params": extra_params, "thinking_params": thinking_by_path,
            "stream_include_usage": model["settings"].get("stream_include_usage", True),
            "concurrency": concurrency, "pool_id": pool_id,
            "pool_generation": f"{state['generation']:020d}" if managed_pool else None,
            "backend": model["settings"].get("backend"),
        }
