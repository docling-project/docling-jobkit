"""User delegation SAS signing with a cached, self-refreshing delegation key."""

import threading
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Callable

if TYPE_CHECKING:
    from azure.storage.blob import BlobServiceClient, UserDelegationKey

# Azure allows at most 7 days. Stay below it to leave room for clock skew.
KEY_LIFETIME = timedelta(days=6)
_KEY_START_SKEW = timedelta(minutes=5)
_REFRESH_MARGIN = timedelta(minutes=5)

_lock = threading.Lock()
_keys: dict[str, tuple["UserDelegationKey", datetime]] = {}


def get_cached_user_delegation_key(
    service_client: "BlobServiceClient",
    *,
    account_url: str,
    min_remaining: timedelta,
    now: datetime | None = None,
) -> tuple["UserDelegationKey", datetime]:
    """Return a delegation key and its expiry. Refresh it when less than
    ``min_remaining`` (plus a margin) is left.

    ``min_remaining`` is capped at half the key lifetime. Otherwise a long URL
    lifetime would fetch a new key on every call.
    """
    now = now or datetime.now(timezone.utc)
    needed = min(min_remaining, KEY_LIFETIME / 2) + _REFRESH_MARGIN
    with _lock:
        cached = _keys.get(account_url)
        if cached is not None and cached[1] - now >= needed:
            return cached
        expiry = now + KEY_LIFETIME
        key = service_client.get_user_delegation_key(now - _KEY_START_SKEW, expiry)
        _keys[account_url] = (key, expiry)
        return key, expiry


def build_user_delegation_signer(
    service_client: "BlobServiceClient",
    *,
    account_name: str,
    account_url: str,
    container_name: str,
    expires_at: datetime,
) -> tuple[datetime, Callable[[str], str]]:
    """Return ``(effective_expiry, sign)``. ``sign(blob_name)`` gives a read-only SAS.

    The effective expiry is ``expires_at``, or the key expiry when that is earlier.
    """
    from azure.storage.blob import BlobSasPermissions, generate_blob_sas

    now = datetime.now(timezone.utc)
    key, key_expiry = get_cached_user_delegation_key(
        service_client,
        account_url=account_url,
        min_remaining=expires_at - now,
        now=now,
    )
    effective_expiry = min(expires_at, key_expiry)

    def sign(blob_name: str) -> str:
        return generate_blob_sas(
            account_name=account_name,
            container_name=container_name,
            blob_name=blob_name,
            user_delegation_key=key,
            permission=BlobSasPermissions(read=True),
            expiry=effective_expiry,
        )

    return effective_expiry, sign
