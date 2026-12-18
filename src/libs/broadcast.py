"""Redis event broadcasting and background publish task lifecycle."""

import asyncio
import json
import logging
import time


BROADCAST_CHANNEL = "conn:events"


async def publish_connection_open(request, request_info):
    original_request = request.get("proxy_req")
    original_model = original_request.get("model") if isinstance(original_request, dict) else None
    await request.app["redis"].publish(BROADCAST_CHANNEL, json.dumps({
        "type": "conn_open",
        "conn_id": request["conn_id"],
        "remote": request.remote,
        "path": request.path,
        "authorization": request.get("authorization_description") or "未配置",
        "model": original_model,
        "request_info": request_info,
        "ts": int(time.time() * 1000),
    }, ensure_ascii=False))
    request["conn_open_published"] = True


def start_broadcast(app):
    app["broadcast_tasks"] = set()


def publish_background(app, payload):
    task = asyncio.create_task(app["redis"].publish(
        BROADCAST_CHANNEL, json.dumps(payload, ensure_ascii=False)
    ))
    app["broadcast_tasks"].add(task)

    def completed(done):
        app["broadcast_tasks"].discard(done)
        try:
            done.result()
        except asyncio.CancelledError:
            pass
        except Exception:
            logging.exception("Connection event publish failed")

    task.add_done_callback(completed)


async def stop_broadcast(app):
    tasks = app["broadcast_tasks"]
    if not tasks:
        return
    _, pending = await asyncio.wait(tasks, timeout=2)
    for task in pending:
        task.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)
