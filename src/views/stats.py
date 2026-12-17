"""Statistics and dimension-registry HTTP endpoints."""

import json
import re
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import aiohttp
from aiohttp import web

from src.libs.stats.registry import (
    authorization_stats_id,
    get_authorization_mappings,
    get_project_mappings,
    mutate_registry,
    normalize_authorization,
)
from src.libs.stats.service import (
    DAILY_RETENTION_DAYS,
    FAIL_COUNT_KEY,
    STATS_MONTH_KEY,
    SUCCESS_COUNT_KEY,
    TOTAL_TOKENS_KEY,
    get_stats_snapshot,
)
from src.views.model_config import MODEL_CONFIG_KEY


class StatsView:
    def __init__(self, default_routes, broadcast_channel, static_dir):
        self.default_routes = default_routes
        self.broadcast_channel = broadcast_channel
        self.static_dir = Path(static_dir)

    async def publish_authorization_mappings(self, redis):
        await redis.publish(self.broadcast_channel, json.dumps({
            "type": "authorization_mappings_update",
            "mappings": await get_authorization_mappings(redis),
            "ts": int(time.time() * 1000),
        }, ensure_ascii=False))

    async def publish_project_mappings(self, redis):
        await redis.publish(self.broadcast_channel, json.dumps({
            "type": "project_mappings_update",
            "mappings": await get_project_mappings(redis),
            "ts": int(time.time() * 1000),
        }, ensure_ascii=False))

    async def authorization_mappings(self, request):
        redis = request.app["redis"]
        if request.method == "GET":
            return web.json_response({"mappings": await get_authorization_mappings(redis)})
        try:
            payload = await request.json()
        except (aiohttp.ContentTypeError, json.JSONDecodeError):
            return web.json_response({"error": "Invalid JSON body"}, status=400)
        authorization = payload.get("authorization") if isinstance(payload, dict) else None
        if not isinstance(authorization, str) or not authorization.strip():
            return web.json_response({"error": "authorization is required"}, status=400)
        authorization = normalize_authorization(authorization)
        if not authorization:
            return web.json_response({"error": "authorization is required"}, status=400)
        if request.method == "POST":
            description = payload.get("description")
            if not isinstance(description, str) or not description.strip():
                return web.json_response({"error": "description is required"}, status=400)
            result = await mutate_registry(redis, "save_environment", authorization, description.strip())
        elif request.method == "DELETE":
            result = await mutate_registry(redis, "delete_environment", authorization)
        else:
            return web.json_response({"error": "Method not allowed"}, status=405)
        if result != "ok":
            message = {
                "project_key": "该密钥已用于项目，请使用另一个环境密钥",
                "has_projects": "请先删除该环境下的项目",
            }.get(result, "环境配置失败")
            return web.json_response({"error": message}, status=409)
        await self.publish_authorization_mappings(redis)
        return web.json_response({"mappings": await get_authorization_mappings(redis)})

    async def project_mappings(self, request):
        redis = request.app["redis"]
        if request.method == "GET":
            return web.json_response({"mappings": await get_project_mappings(redis)})
        try:
            payload = await request.json()
        except (aiohttp.ContentTypeError, json.JSONDecodeError):
            return web.json_response({"error": "Invalid JSON body"}, status=400)
        if not isinstance(payload, dict):
            return web.json_response({"error": "Invalid JSON body"}, status=400)
        authorization = normalize_authorization(payload.get("authorization"))
        if not authorization:
            return web.json_response({"error": "authorization is required"}, status=400)
        if request.method == "POST":
            name = payload.get("name")
            environment = normalize_authorization(payload.get("environment_authorization"))
            if not isinstance(name, str) or not name.strip() or not environment:
                return web.json_response({"error": "name and environment are required"}, status=400)
            result = await mutate_registry(redis, "save_project", authorization, json.dumps({
                "name": name.strip(), "environment_authorization": environment,
            }, ensure_ascii=False), environment)
        elif request.method == "DELETE":
            result = await mutate_registry(redis, "delete_project", authorization)
        else:
            return web.json_response({"error": "Method not allowed"}, status=405)
        if result != "ok":
            message = {
                "missing_environment": "所属环境不存在，请先创建环境",
                "environment_key": "该密钥已用于环境，请使用另一个项目密钥",
                "different_environment": "项目密钥的所属环境不可更换，请为新环境创建新的项目密钥",
            }.get(result, "项目配置失败")
            return web.json_response({"error": message}, status=409)
        await self.publish_project_mappings(redis)
        return web.json_response({"mappings": await get_project_mappings(redis)})

    async def stats(self, request):
        mappings = await get_authorization_mappings(request.app["redis"])
        environment_keys = {item["authorization"] for item in mappings}
        projects = await get_project_mappings(request.app["redis"], environment_keys)
        labels = {authorization_stats_id(item["authorization"]): item["description"] for item in mappings}
        project_labels = {authorization_stats_id(item["authorization"]): {
            "name": item["name"],
            "environment_id": authorization_stats_id(item["environment_authorization"]),
        } for item in projects}
        day = request.query.get("date")
        if day:
            try:
                if (not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day)
                        or datetime.strptime(day, "%Y-%m-%d").strftime("%Y-%m-%d") != day):
                    raise ValueError
            except ValueError:
                return web.json_response({"error": "date must be YYYY-MM-DD"}, status=400)
            requested_day = datetime.strptime(day, "%Y-%m-%d").date()
            today = datetime.now(ZoneInfo("Asia/Shanghai")).date()
            if requested_day > today:
                return web.json_response({"error": "date must not be in the future"}, status=400)
            if (today - requested_day).days >= DAILY_RETENTION_DAYS:
                return web.json_response({
                    "error": "daily statistics have expired; query the persistent backend",
                    "retention_days": DAILY_RETENTION_DAYS,
                }, status=410)
        model_config = request.app.get(MODEL_CONFIG_KEY)
        route_snapshot = model_config.snapshot if model_config else None
        routes = route_snapshot.routes if route_snapshot else self.default_routes
        snapshot = await get_stats_snapshot(
            request.app["redis"],
            [STATS_MONTH_KEY, SUCCESS_COUNT_KEY, FAIL_COUNT_KEY, TOTAL_TOKENS_KEY],
            labels,
            project_labels,
            day,
            model_names=[route.get("stats_name", name) for name, route in routes.items()],
        )
        if route_snapshot is not None:
            snapshot["model_labels"] = route_snapshot.model_labels
        return web.json_response(snapshot, headers={"Cache-Control": "no-store"})

    async def monitor(self, request):
        return web.FileResponse(self.static_dir / "monitor.html")
