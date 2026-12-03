"""Redis connection factories for direct and Sentinel (optionally TLS) URLs.

The RQ orchestrator accepts a single ``redis_url`` setting in two families of
schemes:

- ``redis://`` / ``rediss://`` / ``unix://`` — direct connections, parsed by
  redis-py exactly as before.
- ``redis+sentinel://`` / ``rediss+sentinel://`` — Sentinel-managed connections:

      redis+sentinel://[user:pass@]host1:26379,host2:26379,host3:26379/master-name[?params]

  The URL path is the Sentinel master name (required). The database is selected
  with ``?db=N`` since the path carries the master name. Credentials embedded in
  the URL apply to the master/replica connections; connections to the sentinels
  themselves are unauthenticated unless ``sentinel_username`` /
  ``sentinel_password`` are provided.

  With ``rediss+sentinel://`` TLS is enabled for both the sentinel and the
  master/replica connections. TLS parameters (``ssl_ca_certs``, ``ssl_certfile``,
  ``ssl_keyfile``, ``ssl_cert_reqs``, ``ssl_check_hostname``) apply to both;
  ``sentinel_*``-prefixed parameters override them for the sentinel connections,
  and ``sentinel_ssl=false`` disables TLS towards the sentinels only.
"""

from __future__ import annotations

import inspect
import logging
from typing import Any, Mapping, Optional
from urllib.parse import parse_qs, unquote, urlparse

import redis
import redis.asyncio as async_redis
from pydantic import BaseModel, Field
from redis.connection import URL_QUERY_ARGUMENT_PARSERS

_log = logging.getLogger(__name__)

SENTINEL_SCHEMES = frozenset({"redis+sentinel", "rediss+sentinel"})
DIRECT_SCHEMES = frozenset({"redis", "rediss", "unix"})
DEFAULT_SENTINEL_PORT = 26379

# Query parameters that are boolean-valued but not covered by redis-py's
# URL_QUERY_ARGUMENT_PARSERS (which already handles ssl_check_hostname).
_BOOLEAN_PARAMS = frozenset({"ssl", "sentinel_ssl"})

# TLS connection kwargs shared between sentinel and master connections.
_TLS_KWARGS = frozenset(
    {
        "ssl_ca_certs",
        "ssl_ca_data",
        "ssl_certfile",
        "ssl_keyfile",
        "ssl_cert_reqs",
        "ssl_check_hostname",
        "ssl_ca_path",
        "ssl_crlfile",
        "ssl_min_version",
    }
)


class RedisTargetSpec(BaseModel):
    """Parsed representation of a Redis connection URL."""

    url: str = Field(description="The original URL.")
    is_sentinel: bool = Field(
        default=False, description="Whether the URL targets a Sentinel setup."
    )
    is_ssl: bool = Field(default=False, description="Whether TLS is requested.")
    # Sentinel-only fields.
    sentinels: list[tuple[str, int]] = Field(
        default_factory=list,
        description="Sentinel hosts as (host, port) tuples.",
    )
    service_name: Optional[str] = Field(
        default=None,
        description="Sentinel master name (the URL path for sentinel schemes).",
    )
    # Kwargs for master/replica connections (and the whole pool).
    connection_kwargs: dict[str, Any] = Field(default_factory=dict)
    # Kwargs for connections to the sentinels themselves.
    sentinel_kwargs: dict[str, Any] = Field(default_factory=dict)


def _cast_param(name: str, value: str) -> Any:
    if name in _BOOLEAN_PARAMS:
        return value.strip().lower() in ("1", "true", "yes", "on")
    parser = URL_QUERY_ARGUMENT_PARSERS.get(name)
    if parser is not None:
        try:
            return parser(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"Invalid value for '{name}' in Redis connection URL."
            ) from exc
    return value


def _parse_sentinel_hosts(netloc: str) -> list[tuple[str, int]]:
    """Parse ``host1:26379,host2:26379`` (userinfo already stripped).

    Bracketed IPv6 hosts (``[::1]:26379``) are handled by splitting on the
    closing bracket instead of the first colon.
    """
    hosts: list[tuple[str, int]] = []
    for part in netloc.split(","):
        part = unquote(part.strip())
        if not part:
            continue
        if part.startswith("["):
            host, sep, rest = part.partition("]")
            if not sep:
                raise ValueError(f"Invalid Sentinel host entry {part!r} in URL.")
            host = host[1:]
            port_str = rest[1:] if rest.startswith(":") else ""
        else:
            host, _, port_str = part.partition(":")
        if not host:
            raise ValueError(f"Invalid Sentinel host entry {part!r} in URL.")
        hosts.append((host, int(port_str) if port_str else DEFAULT_SENTINEL_PORT))
    if not hosts:
        raise ValueError("Sentinel URL must contain at least one host.")
    return hosts


def parse_redis_url(
    url: str,
    *,
    base_connection_kwargs: Optional[Mapping[str, Any]] = None,
) -> RedisTargetSpec:
    """Parse a Redis connection URL into a :class:`RedisTargetSpec`.

    ``base_connection_kwargs`` are defaults (e.g. taken from orchestrator
    config); query parameters in the URL always win over them.
    """
    parsed = urlparse(url)
    scheme = parsed.scheme.lower()

    base = dict(base_connection_kwargs or {})

    if scheme in DIRECT_SCHEMES:
        _reject_unknown_kwargs(base, target="connection")
        return RedisTargetSpec(
            url=url,
            is_sentinel=False,
            is_ssl=scheme == "rediss",
            connection_kwargs=base,
        )

    if scheme not in SENTINEL_SCHEMES:
        raise ValueError(
            f"Unsupported Redis URL scheme {scheme!r}. Supported schemes: "
            f"{sorted(DIRECT_SCHEMES | SENTINEL_SCHEMES)}."
        )

    # Credentials from the URL apply to master/replica connections only.
    connection_kwargs: dict[str, Any] = dict(base)
    if parsed.username:
        connection_kwargs["username"] = unquote(parsed.username)
    if parsed.password:
        connection_kwargs["password"] = unquote(parsed.password)

    # Split query parameters into master-connection and sentinel-connection
    # kwargs. ``sentinel_*`` parameters target the sentinel connections with
    # the prefix stripped; everything else targets the master connections.
    sentinel_kwargs: dict[str, Any] = {}
    for name, values in parse_qs(parsed.query).items():
        if not values:
            continue
        value = unquote(values[0])
        if name.startswith("sentinel_"):
            stripped = name[len("sentinel_") :]
            sentinel_kwargs[stripped] = _cast_param(stripped, value)
        else:
            connection_kwargs[name] = _cast_param(name, value)

    is_ssl = scheme == "rediss+sentinel"
    connection_kwargs.setdefault("ssl", is_ssl)

    # TLS settings default to being shared between sentinel and master
    # connections; ``sentinel_*`` parameters already applied above win.
    for tls_param in _TLS_KWARGS:
        if tls_param in connection_kwargs and tls_param not in sentinel_kwargs:
            sentinel_kwargs[tls_param] = connection_kwargs[tls_param]
    sentinel_kwargs.setdefault("ssl", is_ssl)

    # Sentinel connections need a finite socket timeout: master discovery
    # blocks indefinitely on a non-responding sentinel otherwise. The URL's
    # ``sentinel_socket_timeout`` wins; otherwise a non-None value from the
    # base kwargs is inherited; otherwise a conservative default. The
    # master/replica socket_timeout is untouched (pubsub subscribers
    # legitimately use None).
    if "socket_timeout" not in sentinel_kwargs:
        base_timeout = connection_kwargs.get("socket_timeout")
        sentinel_kwargs["socket_timeout"] = base_timeout if base_timeout else 5.0

    service_name = unquote(parsed.path.lstrip("/"))
    if not service_name:
        raise ValueError(
            "Sentinel URL must include the master name in its path, e.g. "
            "redis+sentinel://host1:26379,host2:26379/mymaster"
        )

    hosts = _parse_sentinel_hosts(parsed.netloc.rsplit("@", 1)[-1])

    # Fail loudly (and early) on parameters redis-py does not understand
    # instead of leaking a TypeError from client construction.
    _reject_unknown_kwargs(connection_kwargs, target="connection")
    _reject_unknown_kwargs(sentinel_kwargs, target="sentinel")

    return RedisTargetSpec(
        url=url,
        is_sentinel=True,
        is_ssl=is_ssl,
        sentinels=hosts,
        service_name=service_name,
        connection_kwargs=connection_kwargs,
        sentinel_kwargs=sentinel_kwargs,
    )


def _reject_unknown_kwargs(kwargs: Mapping[str, Any], *, target: str) -> None:
    """Reject URL/base parameters that redis-py does not understand."""
    unknown = sorted(k for k in kwargs if k not in _REDIS_CLIENT_KWARGS)
    if unknown:
        raise ValueError(
            f"Unknown {target} Redis URL parameter(s): {', '.join(unknown)}"
        )


_REDIS_CLIENT_KWARGS = frozenset(inspect.signature(redis.Redis.__init__).parameters)


def create_sync_client(
    url: str,
    *,
    base_connection_kwargs: Optional[Mapping[str, Any]] = None,
) -> redis.Redis:
    """Create a synchronous Redis client (direct or Sentinel master)."""
    spec = parse_redis_url(url, base_connection_kwargs=base_connection_kwargs)
    if not spec.is_sentinel:
        pool = redis.ConnectionPool.from_url(spec.url, **spec.connection_kwargs)
        client = redis.Redis(connection_pool=pool)
        client.auto_close_connection_pool = True
        return client

    manager = redis.sentinel.Sentinel(
        spec.sentinels,
        sentinel_kwargs=spec.sentinel_kwargs,
        **spec.connection_kwargs,
    )
    _log.info(
        "Using Redis Sentinel (master=%s, sentinels=%s, ssl=%s)",
        spec.service_name,
        ", ".join(f"{h}:{p}" for h, p in spec.sentinels),
        spec.is_ssl,
    )
    assert spec.service_name is not None
    client = manager.master_for(spec.service_name)
    # The pool is created per manager; without this flag close() would leave
    # it (and its connections) behind — relevant for per-job clients such as
    # the worker heartbeat.
    client.auto_close_connection_pool = True
    return client


def create_async_client(
    url: str,
    *,
    base_connection_kwargs: Optional[Mapping[str, Any]] = None,
) -> async_redis.Redis:
    """Create an asynchronous Redis client (direct or Sentinel master)."""
    spec = parse_redis_url(url, base_connection_kwargs=base_connection_kwargs)
    if not spec.is_sentinel:
        pool = async_redis.ConnectionPool.from_url(spec.url, **spec.connection_kwargs)
        client = async_redis.Redis(connection_pool=pool)
        client.auto_close_connection_pool = True
        return client

    manager = async_redis.sentinel.Sentinel(
        spec.sentinels,
        sentinel_kwargs=spec.sentinel_kwargs,
        **spec.connection_kwargs,
    )
    assert spec.service_name is not None
    client = manager.master_for(spec.service_name)
    client.auto_close_connection_pool = True
    return client
