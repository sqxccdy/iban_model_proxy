"""Request logging and live proxy-connection event middleware."""

import json
import time
from http import HTTPStatus
from urllib.parse import unquote
from uuid import uuid4

import aiohttp
from aiohttp import web

from src.libs.broadcast import BROADCAST_CHANNEL, publish_background
from src.libs.stats.registry import authorization_stats_id, get_authorization_context
from src.libs.stats.service import record_request_stats
from src.views.model_config import MODEL_CONFIG_KEY


PROXY_REQUEST_PATHS = {"/v1/chat/completions", "/v1/responses", "/v1/embeddings", "/file_parse"}


def request_remote(request):
    peername = request.transport.get_extra_info("peername") if request.transport else None
    if isinstance(peername, (tuple, list)) and len(peername) >= 2:
        return f"{peername[0]}:{peername[1]}"
    return request.remote or "-"


def attach_request_error(request, message, status):
    request["close_error"] = message
    request["close_error_stage"] = "request"
    request["close_error_status"] = status
    request["close_upstream_path"] = request.path


@web.middleware
async def request_log_middleware(request, handler):
    status = 500
    reason = HTTPStatus.INTERNAL_SERVER_ERROR.phrase
    try:
        response = await handler(request)
        status = response.status
        reason = response.reason or HTTPStatus(status).phrase
        return response
    except web.HTTPException as exc:
        status = exc.status
        reason = exc.reason or HTTPStatus(status).phrase
        raise
    finally:
        publish_background(request.app, {
            "type": "request_log",
            "remote": request_remote(request),
            "method": request.method,
            "path": request.path_qs,
            "http_version": f"HTTP/{request.version.major}.{request.version.minor}",
            "status": status,
            "reason": reason,
            "ts": int(time.time() * 1000),
        })


def create_connection_broadcast_middleware(default_mineru_route):
    @web.middleware
    async def connection_broadcast_middleware(request, handler):
        if request.path not in PROXY_REQUEST_PATHS or request.method != "POST":
            return await handler(request)

        request["stats_start_ts"] = time.monotonic()
        conn_id = uuid4().hex
        request["conn_id"] = conn_id
        redis = request.app["redis"]
        authorization_description = None
        status = 500
        try:
            authorization_description, context = await get_authorization_context(
                redis, request.headers.get("Authorization"))
            if context:
                request["stats_authorization_id"] = authorization_stats_id(
                    context["environment_authorization"]
                )
                if context.get("project"):
                    request["stats_project_id"] = authorization_stats_id(context["authorization"])

            model_config = request.app.get(MODEL_CONFIG_KEY)
            snapshot = model_config.snapshot if model_config else None
            if snapshot:
                request["model_routes"] = snapshot.routes
            if request.path == "/file_parse":
                mineru_route = snapshot.mineru if snapshot else default_mineru_route
                if snapshot and (selector := request.headers.get("X-Model-Route")) is not None:
                    try:
                        mineru_route = snapshot.routes.get(unquote(selector, errors="strict"))
                    except UnicodeDecodeError:
                        mineru_route = None
                    if not mineru_route or mineru_route["style"] != "mineru":
                        request["mineru_selector_invalid"] = True
                        mineru_route = None
                request["mineru_route"] = mineru_route
                proxy_req = {
                    "service": "mineru",
                    "backend": mineru_route["backend"] if mineru_route else "-",
                }
                if mineru_route:
                    request["stats_route"] = mineru_route
            else:
                try:
                    proxy_req = await request.json()
                except (ValueError, aiohttp.ContentTypeError):
                    raise web.HTTPBadRequest(text="Invalid JSON body")
                if not isinstance(proxy_req, dict):
                    raise web.HTTPBadRequest(text="JSON body must be an object")
                response_format = proxy_req.get("response_format")
                if isinstance(response_format, dict):
                    schema = response_format.get("json_schema")
                    if isinstance(schema, dict) and isinstance(schema.get("schema"), str):
                        try:
                            schema["schema"] = json.loads(schema["schema"])
                        except ValueError:
                            raise web.HTTPBadRequest(text="Invalid response_format schema")
            request["proxy_req"] = proxy_req

            await redis.publish(BROADCAST_CHANNEL, json.dumps({
                "type": "conn_open",
                "conn_id": conn_id,
                "remote": request.remote,
                "path": request.path,
                "authorization": authorization_description or "未配置",
                "request_info": proxy_req,
                "ts": int(time.time() * 1000),
            }, ensure_ascii=False))
            response = await handler(request)
            status = response.status
            return response
        except web.HTTPException as exc:
            status = exc.status
            attach_request_error(request, exc.text, status)
            return web.json_response({"error": exc.text}, status=status)
        finally:
            if not request.get("stats_recorded"):
                record_request_stats(request, success=200 <= status < 300)
            publish_background(request.app, {
                "type": "conn_close",
                "conn_id": conn_id,
                "remote": request.remote,
                "path": request.path,
                "authorization": authorization_description or "未配置",
                "status": request.get("close_error_status", status),
                "stage": request.get("close_error_stage"),
                "error": request.get("close_error"),
                "upstream_path": request.get("close_upstream_path"),
                "response_preview": request.get("response_preview"),
                "cost_ms": int((time.monotonic() - request["stats_start_ts"]) * 1000),
                "upstream_ms": request.get("upstream_ms"),
                "ts": int(time.time() * 1000),
            })

    return connection_broadcast_middleware
