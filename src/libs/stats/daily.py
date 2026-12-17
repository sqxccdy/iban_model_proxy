"""Helpers for per-day token statistics keyed by client API key and model."""

import hashlib
import os
import time


DAILY_TOKEN_STATS_PREFIX = "llm:stats:tokens:daily:"
DAILY_TOKEN_STATS_ENABLED = os.environ.get("DAILY_TOKEN_STATS_ENABLED", "true").strip().lower() not in {
    "0", "false", "no", "off",
}


def normalize_client_api_key(authorization: str | None) -> str | None:
    """Return the client key, accepting either a bare value or Bearer header."""
    if not authorization:
        return None

    value = authorization.strip()
    if not value:
        return None

    parts = value.split(None, 1)
    if parts[0].casefold() == "bearer":
        return parts[1].strip() if len(parts) == 2 and parts[1].strip() else None

    return value


def client_api_key_id(authorization: str | None) -> str:
    """Return a stable, non-reversible identifier for a client API key."""
    client_key = normalize_client_api_key(authorization)
    if client_key is None:
        return "unattributed"
    return hashlib.sha256(client_key.encode("utf-8")).hexdigest()


def daily_token_stat_entry(
    authorization: str | None,
    model: str,
    *,
    timestamp: float | None = None,
) -> tuple[str, str]:
    """Build a Redis day-hash key and a field without storing the API key."""
    day = time.strftime("%Y-%m-%d", time.localtime(timestamp))
    key_id = client_api_key_id(authorization)
    return f"{DAILY_TOKEN_STATS_PREFIX}{day}", f"{key_id}:{model}"


def enqueue_daily_token_increment(
    pipe,
    authorization: str | None,
    model: str | None,
    tokens: int,
    *,
    timestamp: float | None = None,
) -> bool:
    """Append one positive token increment to an existing Redis pipeline."""
    if not model or tokens <= 0:
        return False

    redis_key, field = daily_token_stat_entry(authorization, model, timestamp=timestamp)
    pipe.hincrby(redis_key, field, tokens)
    return True
