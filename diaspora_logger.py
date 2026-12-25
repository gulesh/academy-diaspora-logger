"""Diaspora event-fabric logging handler for Academy agents.

Provides :class:`DiasporaLogConfig` — an Academy ``LogConfig`` that ships
every log record to a Diaspora/Kafka topic — and :class:`DiasporaHandler`,
the underlying ``logging.Handler``.

Quickstart (local execution)::

    from diaspora_logger import DiasporaLogConfig
    log_cfg = DiasporaLogConfig(kafka_topic)

Quickstart (Globus Compute / remote execution)::

    from diaspora_logger import DiasporaLogConfig
    # Call prefetch() on the LOCAL machine before launching agents.
    # It gets a Globus token for Diaspora using your local Globus auth so
    # the remote worker never needs to sign in.
    log_cfg = DiasporaLogConfig.prefetch(kafka_topic)

    # Pass log_cfg to the Academy Manager as normal.
    # IMPORTANT: this package must also be pip-installed on the remote
    # Globus Compute endpoint so dill can deserialise DiasporaLogConfig.
"""

from __future__ import annotations

import contextlib
import json
import logging
import sys
import threading
import time
from collections.abc import Callable
from functools import partial
from typing import Any

from academy.logging.configs.base import LogConfig

DEFAULT_FORMAT = (
    "%(asctime)s.%(msecs)03d %(name)s:%(lineno)d "
    "%(process)d %(threadName)s [%(levelname)s] %(message)s"
)

# The web service takes 500 records in a request, 1 MB in a record and 4 MiB in
# a body, where base64 makes the records a third larger.
_MAX_RECORD_BYTES = 1_000_000
_MAX_BATCH_BYTES = 2_000_000  # before the last record
_MAX_BATCH_RECORDS = 500
_MAX_QUEUED_RECORDS = 10_000
_GATHER_SECONDS = 1
_RETRY_SECONDS = 5

# The names of the threads in which KafkaProducer and _HttpProducer write.
_PRODUCER_THREADS = ("kafka-python-producer-", "diaspora-http-producer")


def resolve_kafka_topic(topic_name: str, namespace: str) -> str:
    """Expand a short topic name to ``namespace.topic`` if not already qualified."""
    return topic_name if "." in topic_name else f"{namespace}.{topic_name}"


def get_ssl_cafile() -> str | None:
    """Return certifi's CA bundle path if available, else ``None``."""
    try:
        import certifi
        return certifi.where()
    except ImportError:
        return None


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, bytes):
        return value.decode(errors="replace")
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(v) for v in value]
    return repr(value)


def _report(message: str) -> None:
    with contextlib.suppress(Exception):  # stderr may be closed
        print(message, file=sys.stderr)


def _report_lost(event: dict[str, Any], exc: Exception) -> None:
    text = event.get("formatted", event["message"])
    _report(f"Log record not shipped to Diaspora: {text}\n  because of {exc!r}")


class _HttpProducer:
    """The part of ``KafkaProducer`` that is used here, over HTTP.

    The SDK's ``KafkaProducer`` does not take a Globus token, but its ``Client``
    does, which writes through the Diaspora web service.
    ``send()`` only queues the event, so the agent never waits for a request.
    A thread writes whatever has gathered in the queue.
    """

    def __init__(self, kafka_topic: str, token: str) -> None:
        import globus_sdk
        from diaspora_event_sdk import Client

        self._client = Client(authorizer=globus_sdk.AccessTokenAuthorizer(token))
        self._kafka_topic = kafka_topic
        self._queue: list[tuple[bytes, Any]] = []
        self._closed = False
        self._flushing = False
        self._changed = threading.Condition()
        threading.Thread(target=self._run, name="diaspora-http-producer", daemon=True).start()

    def send(self, _topic: str, event: dict[str, Any]) -> Any:
        from kafka.future import Future

        value = json.dumps(event).encode("utf-8")
        if len(value) > _MAX_RECORD_BYTES:
            raise ValueError(f"The record has {len(value)} bytes, over the limit of {_MAX_RECORD_BYTES}.")
        future = Future()
        with self._changed:
            if self._closed or len(self._queue) >= _MAX_QUEUED_RECORDS:
                raise RuntimeError(f"The producer is closed, or {_MAX_QUEUED_RECORDS} records are waiting.")
            self._queue.append((value, future))
            self._changed.notify_all()
        return future

    def flush(self, timeout: float) -> None:
        with self._changed:
            self._flushing = True
            self._changed.notify_all()
            if not self._changed.wait_for(lambda: self._closed or not self._queue, timeout):
                raise TimeoutError(f"{len(self._queue)} records are still waiting after {timeout} s.")

    def close(self, timeout: float) -> None:
        with self._changed:
            self._closed = True
            self._changed.notify_all()

    def _run(self) -> None:
        while True:
            with self._changed:
                self._changed.wait_for(lambda: self._closed or self._queue)
                if self._closed:
                    return
                count = size = 0
                while count < min(len(self._queue), _MAX_BATCH_RECORDS) and size < _MAX_BATCH_BYTES:
                    size += len(self._queue[count][0])
                    count += 1
                batch = self._queue[:count]
            self._write(batch)
            with self._changed:
                del self._queue[:count]
                self._changed.notify_all()
                # Let a batch gather, so that a steady log takes one request a second.
                self._changed.wait_for(
                    lambda: self._flushing or len(self._queue) >= _MAX_BATCH_RECORDS,
                    _GATHER_SECONDS,
                )

    def _write(self, batch: list[tuple[bytes, Any]]) -> None:
        while not self._closed:
            try:
                self._client.produce_batch(self._kafka_topic, [{"value": value} for value, _ in batch])
                return
            except Exception as exc:  # noqa: BLE001
                if getattr(exc, "http_status", 500) < 500:
                    # Refused, for example because the token has ended.
                    for _, future in batch:
                        future.failure(exc)
                    return
                _report(f"Cannot ship logs to Diaspora, trying again: {exc!r}")
            time.sleep(_RETRY_SECONDS)


class DiasporaHandler(logging.Handler):
    """Logging handler that publishes records to a Diaspora Kafka topic."""

    def __init__(self, producer: Any, kafka_topic: str, send_timeout: int = 30) -> None:
        super().__init__()
        self.producer = producer
        self.kafka_topic = kafka_topic
        self.send_timeout = send_timeout

    def filter(self, record: logging.LogRecord) -> Any:
        # The producer's thread logs its own connections and requests. If this
        # handler is attached to the root logger, shipping those records back
        # through the same producer is a feedback loop, not a real message to
        # ship. This is a filter because emit() runs under the handler's lock:
        # the thread must not wait for that while send() waits for the thread.
        if record.name.startswith("kafka") or str(record.threadName).startswith(_PRODUCER_THREADS):
            return False
        return super().filter(record)

    def emit(self, record: logging.LogRecord) -> None:
        try:
            formatted = self.format(record) if self.formatter is not None else None
            event = {k: _json_safe(v) for k, v in record.__dict__.items()}
            event["message"] = record.getMessage()
            if formatted is not None:
                event["formatted"] = formatted
            self.producer.send(self.kafka_topic, event).add_errback(partial(_report_lost, event))
        except Exception:  # noqa: BLE001
            self.handleError(record)

    def close(self) -> None:
        try:
            self.producer.flush(timeout=self.send_timeout)
        except Exception as exc:  # noqa: BLE001
            _report(f"Log records may not have been shipped to Diaspora: {exc!r}")
        super().close()


class DiasporaLogConfig(LogConfig):
    """Academy ``LogConfig`` that ships logs to a Diaspora Kafka topic.

    The ``KafkaProducer`` is created inside :meth:`init_logging` so the
    config object stays pickleable and can be sent to remote workers.

    For **local execution** (threads/processes on the same machine)::

        log_cfg = DiasporaLogConfig(kafka_topic)

    For **Globus Compute** (or any remote executor without Globus tokens)::

        log_cfg = DiasporaLogConfig.prefetch(kafka_topic)

    ``prefetch`` gets a Globus token on the local machine using your cached
    Globus auth, embeds it in the config, and the remote worker writes over
    HTTP with it — no Globus sign-in needed on the worker side. The token lasts
    up to 48 hours, and can do everything in Diaspora that you can.

    This package must be installed on the remote endpoint::

        pip install academy-diaspora-logger   # on the endpoint machine
    """

    def __init__(
        self,
        kafka_topic: str,
        logger_name: str = "academy",
        level: int = logging.DEBUG,
        send_timeout: int = 30,
        max_block_ms: int = 10000,
        _credentials: dict[str, str] | None = None,
    ) -> None:
        super().__init__()
        self.kafka_topic = kafka_topic
        self.logger_name = logger_name
        self.level = level
        self.send_timeout = send_timeout
        self.max_block_ms = max_block_ms
        self._credentials = _credentials

    @classmethod
    def prefetch(
        cls,
        kafka_topic: str,
        logger_name: str = "academy",
        level: int = logging.DEBUG,
        send_timeout: int = 30,
        max_block_ms: int = 10000,
    ) -> "DiasporaLogConfig":
        """Fetch a Globus token now and embed it in the config.

        Call this on the **local machine** before launching agents on Globus
        Compute.  It uses your locally cached Globus auth to get a new token
        for the Diaspora service.  The token travels with the pickled config
        to the remote worker, so ``init_logging()`` can write to the topic
        without a Globus sign-in on the remote side.

        Args:
            kafka_topic: Fully-qualified topic name (``namespace.topic``).
            logger_name: Root logger name to attach the handler to.
            level: Logging level for the handler.
            send_timeout: Seconds to wait when flushing the producer.
            max_block_ms: Not used, since the worker's producer never blocks.

        Returns:
            A ``DiasporaLogConfig`` with an embedded token ready to be sent
            to a remote Globus Compute worker.
        """
        from diaspora_auth import ensure_topic, get_client
        from diaspora_event_sdk import get_globus_app

        client = get_client()
        # The app signs a person in, and the client signs a program in.
        authorizer = client.authorizer or get_globus_app().get_authorizer(client.resource_server)
        # Have it get a new token, since the cached one may end soon.
        authorizer.handle_missing_authorization()
        credentials = {
            "token": authorizer.get_authorization_header().removeprefix("Bearer "),
        }
        kafka_topic = ensure_topic(kafka_topic, client=client)
        return cls(
            kafka_topic,
            logger_name=logger_name,
            level=level,
            send_timeout=send_timeout,
            max_block_ms=max_block_ms,
            _credentials=credentials,
        )

    def init_logging(self) -> Callable[[], None]:
        if self._credentials is not None:
            # Remote path: use the pre-fetched token so we never sign in on
            # the worker.
            producer: Any = _HttpProducer(self.kafka_topic, self._credentials["token"])
        else:
            # Local path: KafkaProducer handles auth via Globus tokens on disk.
            from diaspora_auth import ensure_topic
            from diaspora_event_sdk.sdk.kafka_client import KafkaProducer

            self.kafka_topic = ensure_topic(self.kafka_topic)  # also serves as an auth pre-check

            local_kwargs: dict[str, Any] = {"max_block_ms": self.max_block_ms}
            ssl_cafile = get_ssl_cafile()
            if ssl_cafile:
                local_kwargs["ssl_cafile"] = ssl_cafile
            producer = KafkaProducer(**local_kwargs)

        handler = DiasporaHandler(producer, self.kafka_topic, self.send_timeout)
        handler.setLevel(self.level)
        handler.setFormatter(logging.Formatter(DEFAULT_FORMAT, datefmt="%Y-%m-%d %H:%M:%S"))

        target = logging.getLogger(self.logger_name)
        target.setLevel(logging.DEBUG)
        target.addHandler(handler)

        def uninitialize() -> None:
            target.removeHandler(handler)
            # Flush via the handler first, then close the producer.
            # Reversing this order causes __del__ to fire during GC with a
            # 1-second timeout (kafka-python hardcoded) and raise KafkaTimeoutError.
            with contextlib.suppress(Exception):
                handler.close()
            with contextlib.suppress(Exception):
                producer.close(timeout=self.send_timeout)
            # Ensure kafka-python's __del__ guard sees the producer as closed.
            with contextlib.suppress(Exception):
                producer._closed = True

        return uninitialize


__all__ = [
    "DEFAULT_FORMAT",
    "DiasporaHandler",
    "DiasporaLogConfig",
    "get_ssl_cafile",
    "resolve_kafka_topic",
]
