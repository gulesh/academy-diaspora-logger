"""Client construction with recovery from a stale/revoked Globus token."""

from __future__ import annotations

import contextlib
from typing import Any


class DiasporaAuthError(RuntimeError):
    """Cached Globus credentials are stale and must be refreshed."""


class DiasporaTopicError(RuntimeError):
    """A Kafka topic could not be created, and you may not write to it either."""


def get_client(*, interactive: bool = False) -> Any:
    """Construct a ``diaspora_event_sdk.Client``, recovering from a stale token.

    ``interactive=True`` retries once after clearing the token (only safe for a
    human-run CLI command); otherwise raises ``DiasporaAuthError``.
    """
    from diaspora_event_sdk import Client

    def _construct() -> Any:
        client = Client()
        client.namespace  # noqa: B018 -- the first request, which a stale token fails
        return client

    try:
        return _construct()
    except Exception as exc:  # noqa: BLE001
        if not _is_invalid_grant(exc):
            raise
        _clear_stale_token()
        if interactive:
            return _construct()
        raise DiasporaAuthError(
            "Cached Globus credentials have expired or been revoked (invalid_grant). "
            "Run `diaspora setup` to re-authenticate, then try again.",
        ) from exc


def ensure_topic(topic_name: str, *, interactive: bool = False, client: Any = None) -> str:
    """Resolve *topic_name* to its namespace-qualified form, creating it if needed.

    Safe to call repeatedly (existing topics are left alone). Raises
    ``DiasporaTopicError`` if the topic could not be created and you may not
    write to it either -- otherwise the producer would send to nowhere.
    Pass an existing ``client`` to skip a redundant ``get_client()`` call.
    """
    if client is None:
        client = get_client(interactive=interactive)
    qualified = topic_name if "." in topic_name else f"{client.namespace}.{topic_name}"

    try:
        client.create_topic(qualified)
        return qualified
    except Exception as exc:  # noqa: BLE001
        reason = str(exc)

    # Create failed -- usually because another user owns the topic. Confirm that
    # they shared it before handing back a name the producer will write to.
    try:
        topics = client.list_topics()
    except Exception as exc:  # noqa: BLE001
        raise DiasporaTopicError(
            f"Could not create or verify topic {qualified!r}: {reason}",
        ) from exc
    if any(t["name"] == qualified and t["access"] != "read" for t in topics):
        return qualified
    raise DiasporaTopicError(
        f"Topic {qualified!r} could not be created, and you may not write to it: {reason}",
    )


def _is_invalid_grant(exc: BaseException) -> bool:
    try:
        from globus_sdk.exc.api import GlobusAPIError
    except ImportError:
        GlobusAPIError = ()  # noqa: N806
    if GlobusAPIError and not isinstance(exc, GlobusAPIError):
        return False

    raw_json = getattr(exc, "raw_json", None)
    if isinstance(raw_json, dict) and raw_json.get("error") == "invalid_grant":
        return True
    text = getattr(exc, "text", None)
    if isinstance(text, str) and "invalid_grant" in text:
        return True
    if "invalid_grant" in str(exc):
        return True
    return any("invalid_grant" in note for note in getattr(exc, "__notes__", None) or ())


def _clear_stale_token() -> None:
    from diaspora_event_sdk.sdk.auth.globus_app import get_globus_app

    with contextlib.suppress(Exception):
        # sweep=True: a freshly constructed GlobusApp has no scope
        # requirements registered on it yet, so the default (sweep=False,
        # which only clears scopes it knows about) would silently no-op.
        get_globus_app().logout(sweep=True)


__all__ = ["DiasporaAuthError", "DiasporaTopicError", "ensure_topic", "get_client"]
