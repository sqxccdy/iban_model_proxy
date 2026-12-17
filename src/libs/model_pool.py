"""Redis-backed concurrency limits for upstream model routes."""

import asyncio
import logging
import time
from uuid import uuid4

from aiohttp import web


MODEL_POOL_KEY_PREFIX = "model:proxy:pool"
MODEL_POOL_LEASE_MS = 330_000
MODEL_POOL_WAIT_SECONDS = 15
MODEL_POOL_POLL_SECONDS = 0.1

MODEL_POOL_ACQUIRE_SCRIPT = """
local limit = tonumber(ARGV[2])
local queue_limit = tonumber(ARGV[3])
if KEYS[3] then
    local pool = redis.call('HMGET', KEYS[3], 'generation', 'limit')
    if not pool[1] or pool[1] < ARGV[8] then
        redis.call('HSET', KEYS[3], 'generation', ARGV[8], 'limit', limit)
        redis.call('EXPIRE', KEYS[3], 86400)
    else
        limit = tonumber(pool[2])
        queue_limit = limit * 4
    end
end
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', ARGV[7])
if not redis.call('ZSCORE', KEYS[2], ARGV[4]) then
    redis.call('ZADD', KEYS[2], ARGV[1], ARGV[4])
end
local rank = redis.call('ZRANK', KEYS[2], ARGV[4])
if not rank then return -1 end
if rank >= queue_limit then
    redis.call('ZREM', KEYS[2], ARGV[4])
    return -1
end
if rank == 0 and redis.call('ZCARD', KEYS[1]) < limit then
    redis.call('ZREM', KEYS[2], ARGV[4])
    redis.call('ZADD', KEYS[1], ARGV[5], ARGV[4])
    redis.call('PEXPIRE', KEYS[1], ARGV[6])
    redis.call('PEXPIRE', KEYS[2], ARGV[6])
    return 1
end
redis.call('PEXPIRE', KEYS[2], ARGV[6])
return 0
"""

MODEL_POOL_RELEASE_SCRIPT = """
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
return 1
"""


def model_pool_keys(route):
    prefix = f"{MODEL_POOL_KEY_PREFIX}:{route['pool_id']}"
    return f"{prefix}:active", f"{prefix}:waiting"


def attach_pool_error(request, message, stage, status):
    request["close_error"] = message
    request["close_error_stage"] = stage
    request["close_error_status"] = status
    request["close_upstream_path"] = request.path


@web.middleware
async def model_concurrency_pool_middleware(request, handler):
    if request.method != "POST":
        return await handler(request)

    if request.path == "/file_parse":
        route = request.get("mineru_route")
    else:
        proxy_req = request.get("proxy_req")
        routes = request.get("model_routes", {})
        route = routes.get(proxy_req.get("model")) if isinstance(proxy_req, dict) else None
    if route is None:
        return await handler(request)

    model_name = route["name"]
    request["stats_route"] = route
    active_key, waiting_key = model_pool_keys(route)
    pool_keys = (active_key, waiting_key)
    pool_options = ()
    if generation := route.get("pool_generation"):
        pool_keys += (f"{MODEL_POOL_KEY_PREFIX}:{route['pool_id']}:limit",)
        pool_options = (generation,)
    token = uuid4().hex
    queue_limit = max(4, route["concurrency"] * 4)
    deadline = time.monotonic() + MODEL_POOL_WAIT_SECONDS
    acquired = False

    try:
        while True:
            now_ms = int(time.time() * 1000)
            try:
                result = int(await request.app["redis"].eval(
                    MODEL_POOL_ACQUIRE_SCRIPT,
                    len(pool_keys),
                    *pool_keys,
                    now_ms,
                    route["concurrency"],
                    queue_limit,
                    token,
                    now_ms + MODEL_POOL_LEASE_MS,
                    MODEL_POOL_LEASE_MS,
                    now_ms - (MODEL_POOL_WAIT_SECONDS + 5) * 1000,
                    *pool_options,
                ))
            except Exception:
                logging.exception("Model concurrency pool unavailable")
                message = f"Model '{model_name}' concurrency pool is unavailable"
                attach_pool_error(request, message, "model_pool", 503)
                return web.json_response({"error": message}, status=503)

            if result == 1:
                acquired = True
                return await handler(request)
            if result == -1:
                message = f"Model '{model_name}' waiting queue is full"
                attach_pool_error(request, message, "model_queue", 429)
                return web.json_response(
                    {"error": message}, status=429, headers={"Retry-After": "1"}
                )
            if time.monotonic() >= deadline:
                message = f"Model '{model_name}' waiting timeout"
                attach_pool_error(request, message, "model_queue", 429)
                return web.json_response(
                    {"error": message}, status=429, headers={"Retry-After": "1"}
                )
            await asyncio.sleep(MODEL_POOL_POLL_SECONDS)
    finally:
        try:
            await request.app["redis"].eval(
                MODEL_POOL_RELEASE_SCRIPT, 2, active_key, waiting_key, token
            )
        except Exception:
            if acquired:
                logging.exception("Model concurrency slot release failed")
