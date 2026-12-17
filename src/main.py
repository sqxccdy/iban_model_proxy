import os
import logging
from hashlib import sha256
from pathlib import Path

import yaml
from redis.asyncio import Redis
from aiohttp import web, ClientSession, ClientTimeout
from src.libs.stats.service import (
    REALTIME_STATS_CHANNEL,
    start_stats,
    stop_stats,
)
from src.views.model_config import (
    MODEL_CONFIG_KEY,
    ModelConfigAPI,
    ModelConfigUI,
    model_config_http_errors,
    routes as model_config_routes,
)
from src.store.model_config import ModelConfigStore, base_model_entries, managed_schema_version
from src.libs.model_pool import model_concurrency_pool_middleware
from src.libs.broadcast import BROADCAST_CHANNEL, start_broadcast, stop_broadcast
from src.middlewares.connection import (
    create_connection_broadcast_middleware,
    request_log_middleware,
)
from src.views.events import create_events_view
from src.views.stats import StatsView
from src.views.proxy import ProxyView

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
    credentials = {
        entry.get("id", key): entry
        for key, entry in raw_config.get("_credentials", {}).items()
        if isinstance(entry, dict) and isinstance(entry.get("id", key), str)
    }
    raw_models = base_model_entries(raw_config)
    if not raw_models and not allow_empty and managed_schema_version(raw_config) is None:
        raise RuntimeError("model.yaml must define at least one model")

    models = {}
    for request_model, model_config in raw_models.items():
        if not isinstance(model_config, dict):
            raise RuntimeError(f"Invalid config for model '{request_model}'")

        credential_id = model_config.get("credential_id")
        credential = credentials.get(credential_id) if credential_id else None
        if credential_id and credential is None:
            raise RuntimeError(f"Model '{request_model}' references an unknown credential")
        api_key = credential.get("api_key") if credential else model_config.get("api_key")
        base_url = credential.get("base_url") if credential else model_config.get("base_url")
        style = normalize_model_style(model_config.get("style"))
        upstream_model = model_config.get("upstream_model") or request_model
        extra_params = model_config.get("extra_params") or {}
        thinking = model_config.get("thinking", False)
        enabled = model_config.get("enabled", True)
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
        if not isinstance(thinking, bool):
            raise RuntimeError(f"Model '{request_model}' thinking must be a boolean")
        if not isinstance(enabled, bool):
            raise RuntimeError(f"Model '{request_model}' enabled must be a boolean")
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
            "thinking": thinking,
            "enabled": enabled,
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
    routes = {name: route for name, route in config["models"].items() if route["enabled"]}
    mineru_routes = [route for route in routes.values() if route["style"] == "mineru"]
    if len(mineru_routes) > 1:
        raise RuntimeError("model.yaml can define only one style: mineru route")
    return config["redis_url"], routes, mineru_routes[0] if mineru_routes else None


REDIS_URL, MODEL_ROUTES, MINERU_ROUTE = load_runtime_config()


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
proxy_view = ProxyView(MODEL_ROUTES, MINERU_ROUTE)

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

app.router.add_post("/v1/chat/completions", proxy_view.chat)
app.router.add_post("/v1/responses", proxy_view.responses)
app.router.add_post("/v1/embeddings", proxy_view.embeddings)
app.router.add_post("/file_parse", proxy_view.mineru_file_parse)

app.add_routes(model_config_routes)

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
