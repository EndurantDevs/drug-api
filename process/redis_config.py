from __future__ import annotations

from urllib.parse import quote, unquote, urlsplit, urlunsplit

from arq.connections import RedisSettings

from db.config import resolve_redis_address


def redis_dsn() -> str:
    """Return a Redis DSN with credentials safely percent-encoded."""
    raw = resolve_redis_address()
    parsed = urlsplit(raw)
    if parsed.scheme != "redis" or not parsed.username or parsed.password is None:
        return raw
    host = parsed.hostname or "127.0.0.1"
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    port = f":{parsed.port}" if parsed.port else ""
    username = quote(unquote(parsed.username), safe="")
    password = quote(unquote(parsed.password), safe="")
    netloc = f"{username}:{password}@{host}{port}"
    return urlunsplit((parsed.scheme, netloc, parsed.path or "/0", parsed.query, parsed.fragment))


def redis_settings() -> RedisSettings:
    """Build ARQ Redis settings from the normalized Redis DSN."""
    return RedisSettings.from_dsn(redis_dsn())
