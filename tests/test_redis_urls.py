"""Unit tests for the Redis URL parser and client factories.

Covers the schemes, credential split (master vs sentinel), TLS handling,
host parsing (incl. IPv6), defaults, and error cases raised by
``docling_jobkit.redis_urls``. All tests are offline: no connection is made.
"""

import pytest

from docling_jobkit.redis_urls import (
    create_async_client,
    create_sync_client,
    parse_redis_url,
)

SENTINEL_URL = "redis+sentinel://host1:26379,host2:26379/mymaster?db=0"


def test_direct_redis_url_is_not_sentinel():
    spec = parse_redis_url("redis://localhost:6379/0")
    assert spec.is_sentinel is False
    assert spec.is_ssl is False


def test_direct_rediss_url_reports_tls():
    spec = parse_redis_url("rediss://localhost:6379/0")
    assert spec.is_sentinel is False
    assert spec.is_ssl is True


def test_sentinel_url_parses_hosts_and_service():
    spec = parse_redis_url(SENTINEL_URL)
    assert spec.is_sentinel is True
    assert spec.is_ssl is False
    assert spec.sentinels == [("host1", 26379), ("host2", 26379)]
    assert spec.service_name == "mymaster"
    assert spec.connection_kwargs["db"] == 0


def test_sentinel_default_port():
    spec = parse_redis_url("redis+sentinel://host1/mymaster")
    assert spec.sentinels == [("host1", 26379)]


def test_sentinel_master_credentials_go_to_master_only():
    spec = parse_redis_url("redis+sentinel://masteruser:masterpass@h1:26379/mymaster")
    assert spec.connection_kwargs["username"] == "masteruser"
    assert spec.connection_kwargs["password"] == "masterpass"
    assert "password" not in spec.sentinel_kwargs


def test_sentinel_auth_params_target_sentinel_connections():
    spec = parse_redis_url(
        "redis+sentinel://h1:26379/mymaster"
        "?sentinel_username=suser&sentinel_password=spass"
    )
    assert spec.sentinel_kwargs["username"] == "suser"
    assert spec.sentinel_kwargs["password"] == "spass"
    assert "username" not in spec.connection_kwargs
    assert "password" not in spec.connection_kwargs


def test_rediss_sentinel_enables_tls_for_both():
    spec = parse_redis_url("rediss+sentinel://h1:26379/mymaster")
    assert spec.is_ssl is True
    assert spec.connection_kwargs["ssl"] is True
    assert spec.sentinel_kwargs["ssl"] is True


def test_tls_params_shared_with_sentinel_connections():
    spec = parse_redis_url(
        "rediss+sentinel://h1:26379/mymaster?ssl_ca_certs=/ca.pem"
    )
    assert spec.connection_kwargs["ssl_ca_certs"] == "/ca.pem"
    assert spec.sentinel_kwargs["ssl_ca_certs"] == "/ca.pem"


def test_sentinel_ssl_false_disables_sentinel_tls_only():
    spec = parse_redis_url(
        "rediss+sentinel://h1:26379/mymaster?sentinel_ssl=false"
    )
    assert spec.is_ssl is True
    assert spec.connection_kwargs["ssl"] is True
    assert spec.sentinel_kwargs["ssl"] is False


def test_ipv6_sentinel_hosts():
    spec = parse_redis_url(
        "redis+sentinel://[::1]:26379,[2001:db8::1]:26379/mymaster"
    )
    assert spec.sentinels == [("::1", 26379), ("2001:db8::1", 26379)]


def test_url_encoded_service_name_is_decoded():
    spec = parse_redis_url("redis+sentinel://h1:26379/my%20master")
    assert spec.service_name == "my master"


def test_empty_host_list_rejected():
    with pytest.raises(ValueError, match="at least one host"):
        parse_redis_url("redis+sentinel:///mymaster")


def test_missing_service_name_rejected():
    with pytest.raises(ValueError, match="master name"):
        parse_redis_url("redis+sentinel://h1:26379")


def test_unknown_scheme_rejected():
    with pytest.raises(ValueError, match="Unsupported Redis URL scheme"):
        parse_redis_url("redis+cluster://h1:6379")


def test_unknown_query_parameter_rejected():
    with pytest.raises(ValueError, match="not_a_redis_param"):
        parse_redis_url("redis+sentinel://h1:26379/mymaster?not_a_redis_param=1")


def test_sentinel_socket_timeout_defaults_to_finite():
    spec = parse_redis_url(SENTINEL_URL)
    assert spec.sentinel_kwargs["socket_timeout"] == 5.0


def test_sentinel_socket_timeout_inherits_non_none_base():
    spec = parse_redis_url(
        SENTINEL_URL, base_connection_kwargs={"socket_timeout": 10.0}
    )
    assert spec.sentinel_kwargs["socket_timeout"] == 10.0


def test_sentinel_socket_timeout_url_param_wins():
    spec = parse_redis_url(SENTINEL_URL + "&sentinel_socket_timeout=2.5")
    assert spec.sentinel_kwargs["socket_timeout"] == 2.5


def test_none_base_socket_timeout_does_not_reach_sentinels():
    spec = parse_redis_url(
        SENTINEL_URL, base_connection_kwargs={"socket_timeout": None}
    )
    assert spec.sentinel_kwargs["socket_timeout"] == 5.0
    assert spec.connection_kwargs["socket_timeout"] is None


def test_sync_client_direct_closes_its_pool():
    client = create_sync_client("redis://localhost:6379/0")
    assert client.auto_close_connection_pool is True


def test_sync_client_sentinel_closes_its_pool():
    client = create_sync_client(SENTINEL_URL)
    assert client.auto_close_connection_pool is True


def test_async_client_direct_closes_its_pool():
    client = create_async_client("redis://localhost:6379/0")
    assert client.auto_close_connection_pool is True


def test_async_client_sentinel_closes_its_pool():
    client = create_async_client(SENTINEL_URL)
    assert client.auto_close_connection_pool is True


def test_invalid_base_parameter_rejected():
    with pytest.raises(ValueError):
        create_sync_client(
            "redis://localhost:6379/0",
            base_connection_kwargs={"not_a_redis_kwarg": 1},
        )
