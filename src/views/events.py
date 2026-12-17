"""Server-sent event stream for live monitoring."""

import logging

import aiohttp
from aiohttp import web


def create_events_view(*channels):
    async def events(request):
        response = web.StreamResponse(
            headers={"Content-Type": "text/event-stream; charset=utf-8"}
        )
        await response.prepare(request)
        pubsub = request.app["redis"].pubsub()
        await pubsub.subscribe(*channels)
        try:
            async for message in pubsub.listen():
                if message["type"] == "message":
                    await response.write(f"data: {message['data']}\n\n".encode("utf-8"))
        except aiohttp.client_exceptions.ClientConnectionResetError:
            logging.warning("Browser disconnected")
        finally:
            await pubsub.unsubscribe(*channels)
        return response

    return events
