"""Tests for Redis URL parsing and client factories (direct + Sentinel/TLS)."""

import pytest
import redis
import redis.asyncio.sentinel
import redis.sentinel

from docling_jobkit.redis_urls import (
    create_async_client,
    create_sync_client,
    parse_redis_url,
)

# ------------------------------------------------------------------ parsing


def test_parse_direct_url():
    spec = parse_redis_url("redis://localhost:6379/0")
    assert spec.is_sentinel is False
    assert spec.is_ssl is False
    assert spec.sentinels == []
    assert spec.service_name is None
    assert spec.url == "redis://localhost:6379/0"


def test_parse_sentinel_url_basic():
    spec = parse_redis_url(
        "redis+sentinel://host1:26379,host2:26379,host3:26379/mymaster"
    )
    assert spec.is_sentinel is True
    assert spec.is_ssl is False
    assert spec.sentinels == [
        ("host1", 26379),
        ("host2", 26379),
        ("host3", 26379),
    ]
    assert spec.service_name == "mymaster"
    # No credentials in the URL: nothing leaked into the connection kwargs.
    assert "username" not in spec.connection_kwargs
    assert "password" not in spec.connection_kwargs
    # Non-TLS sentinel scheme: TLS explicitly off for sentinel connections.
    assert spec.sentinel_kwargs == {"ssl": False}


def test_parse_sentinel_url_default_port():
    spec = parse_redis_url("redis+sentinel://host1,host2/mymaster")
    assert spec.sentinels == [("host1", 26379), ("host2", 26379)]


def test_parse_sentinel_url_credentials_apply_to_master_only():
    spec = parse_redis_url("redis+sentinel://svcuser:svcpass@host1:26379/mymaster")
    assert spec.connection_kwargs["username"] == "svcuser"
    assert spec.connection_kwargs["password"] == "svcpass"
    # Sentinel connections are unauthenticated by default.
    assert "password" not in spec.sentinel_kwargs
    assert "username" not in spec.sentinel_kwargs


def test_parse_sentinel_url_percent_encoded_credentials():
    spec = parse_redis_url("redis+sentinel://user%40corp:p%40ss@host1:26379/mymaster")
    assert spec.connection_kwargs["username"] == "user@corp"
    assert spec.connection_kwargs["password"] == "p@ss"
    assert spec.sentinels == [("host1", 26379)]


def test_parse_sentinel_url_query_params_go_to_master_connections():
    spec = parse_redis_url(
        "redis+sentinel://host1:26379/mymaster?db=2&socket_timeout=5.5"
        "&ssl_check_hostname=true"
    )
    assert spec.connection_kwargs["db"] == 2
    assert spec.connection_kwargs["socket_timeout"] == 5.5
    assert spec.connection_kwargs["ssl_check_hostname"] is True


def test_parse_rediss_sentinel_enables_tls_on_both_sides():
    spec = parse_redis_url(
        "rediss+sentinel://host1:26379/mymaster"
        "?ssl_ca_certs=/etc/ca.pem&ssl_certfile=/etc/tls.crt&ssl_keyfile=/etc/tls.key"
        "&ssl_cert_reqs=required"
    )
    assert spec.is_ssl is True
    assert spec.connection_kwargs["ssl"] is True
    assert spec.connection_kwargs["ssl_ca_certs"] == "/etc/ca.pem"
    assert spec.connection_kwargs["ssl_cert_reqs"] == "required"
    # TLS parameters are shared with the sentinel connections by default.
    assert spec.sentinel_kwargs["ssl"] is True
    assert spec.sentinel_kwargs["ssl_ca_certs"] == "/etc/ca.pem"
    assert spec.sentinel_kwargs["ssl_certfile"] == "/etc/tls.crt"
    assert spec.sentinel_kwargs["ssl_keyfile"] == "/etc/tls.key"
    assert spec.sentinel_kwargs["ssl_cert_reqs"] == "required"


def test_parse_sentinel_ssl_false_disables_sentinel_tls_only():
    spec = parse_redis_url(
        "rediss+sentinel://host1:26379/mymaster"
        "?ssl_ca_certs=/etc/ca.pem&sentinel_ssl=false"
    )
    # Master connections stay on TLS...
    assert spec.connection_kwargs["ssl"] is True
    assert spec.connection_kwargs["ssl_ca_certs"] == "/etc/ca.pem"
    # ...while sentinel connections are plain TCP.
    assert spec.sentinel_kwargs["ssl"] is False
    # But the TLS params were already copied before the ssl override; the
    # explicit sentinel_ssl=false wins for the connection class selection.
    assert spec.sentinel_kwargs.get("ssl_ca_certs") == "/etc/ca.pem"


def test_parse_sentinel_tls_params_can_be_overridden_per_side():
    spec = parse_redis_url(
        "rediss+sentinel://host1:26379/mymaster"
        "?ssl_ca_certs=/etc/master-ca.pem&sentinel_ssl_ca_certs=/etc/sentinel-ca.pem"
    )
    assert spec.connection_kwargs["ssl_ca_certs"] == "/etc/master-ca.pem"
    assert spec.sentinel_kwargs["ssl_ca_certs"] == "/etc/sentinel-ca.pem"


def test_parse_sentinel_url_sentinel_credentials():
    spec = parse_redis_url(
        "redis+sentinel://host1:26379/mymaster"
        "?sentinel_username=svc&sentinel_password=sentinel-pass"
    )
    assert spec.sentinel_kwargs["username"] == "svc"
    assert spec.sentinel_kwargs["password"] == "sentinel-pass"
    assert "password" not in spec.connection_kwargs


def test_parse_sentinel_url_base_kwargs_are_overridden_by_url():
    spec = parse_redis_url(
        "redis+sentinel://host1:26379/mymaster?socket_timeout=2",
        base_connection_kwargs={"socket_timeout": 30, "db": 0},
    )
    assert spec.connection_kwargs["socket_timeout"] == 2
    assert spec.connection_kwargs["db"] == 0


def test_parse_sentinel_url_missing_master_name_raises():
    with pytest.raises(ValueError, match="master name"):
        parse_redis_url("redis+sentinel://host1:26379")


def test_parse_sentinel_url_no_hosts_raises():
    with pytest.raises(ValueError, match="Invalid Sentinel host entry"):
        parse_redis_url("redis+sentinel://:26379/mymaster")


def test_parse_unknown_scheme_raises():
    with pytest.raises(ValueError, match="Unsupported Redis URL scheme"):
        parse_redis_url("memcache://localhost:11211")


# ---------------------------------------------------------------- factories


class FakeSentinelManager:
    instances: list["FakeSentinelManager"] = []

    def __init__(self, sentinels, sentinel_kwargs=None, **connection_kwargs):
        self.sentinels = sentinels
        self.sentinel_kwargs = sentinel_kwargs
        self.connection_kwargs = connection_kwargs
        self.master_for_calls: list[str] = []
        FakeSentinelManager.instances.append(self)

    def master_for(self, service_name, **kwargs):
        del kwargs
        self.master_for_calls.append(service_name)
        return f"master-client:{service_name}"


@pytest.fixture(autouse=True)
def reset_fake_sentinel():
    FakeSentinelManager.instances = []
    yield
    FakeSentinelManager.instances = []


def test_create_sync_client_direct_uses_connection_pool():
    client = create_sync_client(
        "redis://localhost:6379/0",
        base_connection_kwargs={"socket_timeout": 30},
    )
    assert isinstance(client, redis.Redis)
    pool_kwargs = client.connection_pool.connection_kwargs
    assert pool_kwargs["socket_timeout"] == 30
    assert client.connection_pool.connection_class is redis.Connection


def test_create_sync_client_direct_url_params_win_over_base():
    client = create_sync_client(
        "redis://localhost:6379/0?socket_timeout=2",
        base_connection_kwargs={"socket_timeout": 30},
    )
    assert client.connection_pool.connection_kwargs["socket_timeout"] == 2


def test_create_sync_client_sentinel(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(redis.sentinel, "Sentinel", FakeSentinelManager)

    client = create_sync_client(
        "rediss+sentinel://h1:26379,h2:26379/mymaster?ssl_ca_certs=/ca.pem&db=3",
        base_connection_kwargs={"socket_timeout": 30, "max_connections": 7},
    )

    assert client == "master-client:mymaster"
    manager = FakeSentinelManager.instances[-1]
    assert manager.sentinels == [("h1", 26379), ("h2", 26379)]
    # Master connection kwargs merge base defaults with URL parameters.
    assert manager.connection_kwargs["ssl"] is True
    assert manager.connection_kwargs["ssl_ca_certs"] == "/ca.pem"
    assert manager.connection_kwargs["db"] == 3
    assert manager.connection_kwargs["socket_timeout"] == 30
    assert manager.connection_kwargs["max_connections"] == 7
    # Sentinel connections: TLS with the shared CA, no master credentials.
    assert manager.sentinel_kwargs["ssl"] is True
    assert manager.sentinel_kwargs["ssl_ca_certs"] == "/ca.pem"
    assert "password" not in manager.sentinel_kwargs


def test_create_sync_client_sentinel_no_master_credentials_leak(monkeypatch):
    monkeypatch.setattr(redis.sentinel, "Sentinel", FakeSentinelManager)

    create_sync_client(
        "redis+sentinel://user:secret@h1:26379/mymaster?sentinel_password=s1"
    )

    manager = FakeSentinelManager.instances[-1]
    assert manager.connection_kwargs["password"] == "secret"
    assert manager.sentinel_kwargs["password"] == "s1"


def test_create_async_client_sentinel(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(redis.asyncio.sentinel, "Sentinel", FakeSentinelManager)

    client = create_async_client(
        "redis+sentinel://h1:26379/mymaster?db=1",
        base_connection_kwargs={"max_connections": 5},
    )

    assert client == "master-client:mymaster"
    manager = FakeSentinelManager.instances[-1]
    assert manager.connection_kwargs["db"] == 1
    assert manager.connection_kwargs["max_connections"] == 5
    assert manager.sentinel_kwargs == {"ssl": False}


def test_create_async_client_direct():
    client = create_async_client(
        "redis://localhost:6379/0",
        base_connection_kwargs={"socket_timeout": 10},
    )
    assert client.connection_pool.connection_kwargs["socket_timeout"] == 10


# ------------------------------------------------- orchestrator integration


def test_make_rq_queue_with_sentinel_url(monkeypatch: pytest.MonkeyPatch):
    from docling_jobkit.orchestrators.rq.orchestrator import (
        RQOrchestrator,
        RQOrchestratorConfig,
    )

    monkeypatch.setattr(redis.sentinel, "Sentinel", FakeSentinelManager)

    config = RQOrchestratorConfig(
        redis_url=("redis+sentinel://h1:26379,h2:26379/mymaster?sentinel_password=s1"),
        redis_max_connections=42,
        redis_socket_timeout=11.0,
        queue_name="convert",
    )

    conn, queue = RQOrchestrator.make_rq_queue(config)

    assert conn == "master-client:mymaster"
    assert queue.name == "convert"
    assert queue.connection == conn
    manager = FakeSentinelManager.instances[-1]
    assert manager.sentinels == [("h1", 26379), ("h2", 26379)]
    assert manager.connection_kwargs["max_connections"] == 42
    assert manager.connection_kwargs["socket_timeout"] == 11.0
    assert manager.sentinel_kwargs["password"] == "s1"


def test_make_rq_queue_direct_url_unchanged():
    from docling_jobkit.orchestrators.rq.orchestrator import (
        RQOrchestrator,
        RQOrchestratorConfig,
    )

    config = RQOrchestratorConfig(redis_url="redis://localhost:6379/0")
    conn, queue = RQOrchestrator.make_rq_queue(config)

    assert isinstance(conn, redis.Redis)
    assert conn.connection_pool.connection_class is redis.Connection
    assert queue.name == "convert"
    conn.connection_pool.disconnect()
