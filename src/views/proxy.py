"""Primary model proxy HTTP endpoints."""

import json
import time
import traceback

import aiohttp
from aiohttp import ClientTimeout, web

from src.libs.broadcast import publish_connection_open
from src.libs.model_config import (
    apply_thinking_params,
    auth_headers,
    managed_endpoint,
    semantic_thinking_params,
)
from src.libs.stats.service import extract_usage, record_request_stats as record_stats
from src.views.model_config import MODEL_CONFIG_KEY


def get_expected_route_style(request_path: str) -> str:
    if request_path in {"/v1/chat/completions", "/v1/responses"}:
        return "chat"
    if request_path == "/v1/embeddings":
        return "embedding"
    raise ValueError(f"Unsupported request path: {request_path}")


def resolve_model_route(request_path: str, request_model: str | None, routes) -> tuple[
    dict | None, str | None, int | None]:
    if not request_model:
        return None, "Missing required field: model", 400

    route = routes.get(request_model)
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


async def proxy_json_request(request, upstream_path: str, default_routes):
    proxy_req = request.get("proxy_req")
    if not proxy_req:
        return web.json_response({"error": "Invalid request"}, status=400)

    route, route_error, route_status = resolve_model_route(
        request.path,
        proxy_req.get("model"),
        request.get("model_routes", default_routes),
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
    if upstream_req.get("stream") and request.path == "/v1/chat/completions":
        stream_options = upstream_req.get("stream_options")
        if stream_options is None:
            stream_options = {}
            upstream_req["stream_options"] = stream_options
        if isinstance(stream_options, dict):
            stream_options = dict(stream_options)
            upstream_req["stream_options"] = stream_options
            stream_options.setdefault("include_usage", True)
    extra_params = route["extra_params"]
    for key, value in extra_params.items():
        if key != "enable_thinking":
            upstream_req.setdefault(key, value)

    client_thinking_fields = {"enable_thinking", "reasoning_effort", "reasoning", "thinking"}
    if not client_thinking_fields.intersection(proxy_req):
        thinking = (route.get("thinking_params") or {}).get(upstream_path)
        if not thinking:
            thinking = semantic_thinking_params(
                route["upstream_model"], route.get("thinking", False), upstream_path,
            )
        if thinking:
            apply_thinking_params(upstream_req, thinking)

    await publish_connection_open(request, upstream_req)

    managed = route.get("managed", False)
    direct_transport = route.get("direct_transport", not managed)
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
                ssl=not direct_transport,
                allow_redirects=not managed,
                timeout=ClientTimeout(total=300)
        ) as resp:
            if resp.status != 200:
                error_message = (
                    f"LLM API Error: {await resp.text()}" if direct_transport else f"Upstream returned HTTP {resp.status}"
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
                    if direct_transport:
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
            f"Internal error: {exc}" if direct_transport else "Upstream request failed",
            stage="proxy_exception",
            status=500,
        )
        if not managed:
            traceback.print_exc()
        record_stats(request, success=False)
        return web.json_response({"error": "Internal error"}, status=500)
    finally:
        request["upstream_ms"] = int((time.monotonic() - upstream_start_ts) * 1000)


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


async def mineru_file_parse(request, default_mineru_route):
    route = request.get("mineru_route", default_mineru_route)
    if route is None:
        invalid = request.get("mineru_selector_invalid")
        error_message = "Unknown MinerU route" if invalid else "MinerU is not configured"
        status = 404 if invalid else 503
        attach_proxy_error(request, "/file_parse", error_message, stage="mineru_route", status=status)
        record_stats(request, success=False)
        return web.json_response({"error": error_message}, status=status)

    managed = route.get("managed", False)
    direct_transport = route.get("direct_transport", not managed)
    try:
        form_data = await build_mineru_form_data(request, route["backend"])
        await publish_connection_open(request, {
            **request.get("proxy_req", {}),
            "backend": route["backend"],
        })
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
                    response_body.decode("utf-8", errors="replace")[:10_000] if direct_transport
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
        error_message = f"MinerU proxy error: {exc}" if direct_transport else "MinerU upstream request failed"
        attach_proxy_error(request, "/file_parse", error_message, stage="mineru_proxy", status=502)
        record_stats(request, success=False)
        return web.json_response({"error": error_message}, status=502)


class ProxyView:
    def __init__(self, default_routes, default_mineru_route):
        self.default_routes = default_routes
        self.default_mineru_route = default_mineru_route

    async def chat(self, request):
        return await proxy_json_request(request, "/v1/chat/completions", self.default_routes)

    async def responses(self, request):
        return await proxy_json_request(request, "/v1/responses", self.default_routes)

    async def embeddings(self, request):
        return await proxy_json_request(request, "/v1/embeddings", self.default_routes)

    async def mineru_file_parse(self, request):
        return await mineru_file_parse(request, self.default_mineru_route)
