import json
import sys
import time
from typing import Any, Callable, Protocol

import pika
from pika.adapters.blocking_connection import BlockingChannel
from pika.exchange_type import ExchangeType


class RetryableError(Exception):
    pass


class FatalError(Exception):
    pass


class MessageContext:
    __slots__ = ("message_id", "correlation_id", "reply_to")

    def __init__(
        self,
        message_id: str,
        correlation_id: str | None,
        reply_to: str | None,
    ):
        self.message_id = message_id
        self.correlation_id = correlation_id
        self.reply_to = reply_to or ""


class InboxStore(Protocol):
    def claim(self, message_id: str) -> bool:
        ...

    def mark_processed(self, message_id: str, *, commit: bool = True) -> None:
        ...

    def mark_failed(self, message_id: str, error: str) -> None:
        ...


class RabbitConsumer:
    def __init__(
        self,
        main_exchange: str,
        dead_exchange: str,
        main_queue: str,
        retry_queue: str,
        dead_queue: str,
        process_message: Callable[[dict[str, Any]], dict[str, Any]],
        inbox_store: InboxStore,
        on_success: Callable[[dict[str, Any], MessageContext], None] | None = None,
        on_reconnect_failure: Callable[[], None] | None = None,
        max_retries: int = 3,
        retry_ttl_ms: int = 30_000,
    ):
        self.main_exchange = main_exchange
        self.on_reconnect_failure = on_reconnect_failure
        self.dead_exchange = dead_exchange
        self.main_queue = main_queue
        self.retry_queue = retry_queue
        self.dead_queue = dead_queue
        self.process_message = process_message
        self.max_retries = max_retries
        self.retry_ttl_ms = retry_ttl_ms
        self.inbox_store = inbox_store
        self.on_success = on_success or (lambda _r, _c, *, commit=True: None)

    def get_retry_count(self, headers: dict | None) -> int:
        if not headers:
            return 0
        value = headers.get("x-retry-count", 0)
        if isinstance(value, bytes):
            value = value.decode()
        return int(value)

    def _build_properties(
        self,
        properties: pika.BasicProperties | None,
        headers: dict[str, Any],
    ) -> pika.BasicProperties:
        return pika.BasicProperties(
            content_type="application/json",
            headers=headers,
            correlation_id=properties.correlation_id if properties else None,
            message_id=properties.message_id if properties else None,
            delivery_mode=2,
        )

    def publish_retry(
        self,
        ch: BlockingChannel,
        body: bytes,
        properties: pika.BasicProperties,
        next_retry: int,
    ) -> None:
        headers = dict(properties.headers or {})
        headers["x-retry-count"] = next_retry
        ok = ch.basic_publish(
            exchange=self.main_exchange,
            routing_key=self.retry_queue,
            body=body,
            mandatory=True,
            properties=self._build_properties(properties, headers),
        )
        if not ok:
            raise RuntimeError("publish_retry was not confirmed by broker")

    def publish_dead(
        self,
        ch: BlockingChannel,
        body: bytes,
        properties: pika.BasicProperties,
        retry_count: int,
        error_text: str,
    ) -> None:
        headers = dict(properties.headers or {})
        headers["x-retry-count"] = retry_count
        headers["x-error"] = error_text
        ok = ch.basic_publish(
            exchange=self.dead_exchange,
            routing_key=self.dead_queue,
            body=body,
            mandatory=True,
            properties=self._build_properties(properties, headers),
        )
        if not ok:
            raise RuntimeError("publish_dead was not confirmed by broker")

    def _republish_or_raise(
        self,
        ch: BlockingChannel,
        body: bytes,
        properties: pika.BasicProperties,
        retry_count: int,
        error_text: str,
    ) -> None:
        next_retry = retry_count + 1
        if next_retry > self.max_retries:
            self.publish_dead(ch, body, properties, next_retry, error_text)
        else:
            self.publish_retry(ch, body, properties, next_retry)

    def on_message(self, ch: BlockingChannel, method, properties: pika.BasicProperties, body: bytes):
        retry_count = self.get_retry_count(dict(properties.headers or {}))
        message_key = properties.message_id or ""
        claim = self.inbox_store.claim(message_id=message_key)
        if claim == False:
            self.chan.basic_ack(delivery_tag=method.delivery_tag)
            return
        try:
            payload = json.loads(body.decode("utf-8"))
            res = self.process_message(payload)
            ctx = MessageContext(
                message_id=message_key,
                correlation_id=properties.correlation_id,
                reply_to=properties.reply_to,
            )
            if getattr(self.inbox_store, "with_transaction", None):
                self.inbox_store.with_transaction(
                    lambda: (
                        self.inbox_store.mark_processed(message_key, commit=False),
                        self.on_success(res, ctx, commit=False),
                    )
                )
            else:
                self.inbox_store.mark_processed(message_key)
                self.on_success(res, ctx)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except FatalError as e:
            try:
                self.publish_dead(ch, body, properties, retry_count, str(e))
                self.inbox_store.mark_failed(message_key, str(e))
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as pub_err:
                print(f"[rabbit] failed to publish to dead queue: {pub_err}", file=sys.stderr)
                raise
        except RetryableError as e:
            try:
                self._republish_or_raise(ch, body, properties, retry_count, str(e))
                self.inbox_store.mark_failed(message_key, str(e))
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as pub_err:
                print(f"[rabbit] failed to republish retryable message: {pub_err}", file=sys.stderr)
                raise
        except Exception as e:
            try:
                self._republish_or_raise(ch, body, properties, retry_count, str(e))
                self.inbox_store.mark_failed(message_key, str(e))
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as pub_err:
                print(f"[rabbit] failed to republish unexpected error: {pub_err}", file=sys.stderr)
                raise

    def connect(self, url: str) -> None:
        self._url = url
        params = pika.URLParameters(url)
        conn = pika.BlockingConnection(params)
        chan = conn.channel()
        chan.confirm_delivery()
        self.conn = conn
        self.chan = chan

    def _close_conn(self) -> None:
        try:
            if self.chan is not None:
                try:
                    self.chan.stop_consuming()
                except Exception:
                    pass
                self.chan = None
        except Exception:
            pass
        try:
            if self.conn is not None:
                self.conn.close()
        except Exception:
            pass
        self.conn = None

    def declare(self) -> None:
        if self.chan is None:
            raise RuntimeError("Rabbit channel is not initialized. Call connect() first.")
        chan = self.chan
        chan.exchange_declare(self.main_exchange, exchange_type=ExchangeType.direct, durable=True)
        chan.exchange_declare(self.dead_exchange, exchange_type=ExchangeType.direct, durable=True)
        chan.queue_declare(self.main_queue, durable=True)
        chan.queue_declare(
            self.retry_queue,
            durable=True,
            arguments={
                "x-message-ttl": self.retry_ttl_ms,
                "x-dead-letter-exchange": self.main_exchange,
                "x-dead-letter-routing-key": self.main_queue,
            },
        )
        chan.queue_declare(self.dead_queue, durable=True)
        chan.queue_bind(self.main_queue, self.main_exchange, self.main_queue)
        chan.queue_bind(self.retry_queue, self.main_exchange, self.retry_queue)
        chan.queue_bind(self.dead_queue, self.dead_exchange, self.dead_queue)
        chan.basic_qos(prefetch_count=1)
        chan.basic_consume(
            queue=self.main_queue,
            on_message_callback=self.on_message,
            auto_ack=False,
        )

    def start(self) -> None:
        if not getattr(self, "_url", None):
            raise RuntimeError("Rabbit URL not set. Call connect(url) first.")
        reconnect_delay = 5
        while True:
            try:
                if self.conn is None or not self.conn.is_open:
                    self.connect(self._url)
                    self.declare()
                self.chan.start_consuming()
            except (
                pika.exceptions.AMQPConnectionError,
                pika.exceptions.StreamLostError,
                ConnectionResetError,
                OSError,
            ) as e:
                print(
                    f"[rabbit] connection lost: {e}, reconnecting in {reconnect_delay}s...",
                    file=sys.stderr,
                    flush=True,
                )
                if self.on_reconnect_failure:
                    self.on_reconnect_failure()
                self._close_conn()
                time.sleep(reconnect_delay)
            except Exception as e:
                print(
                    f"[rabbit] unexpected error: {e}, reconnecting in 10s...",
                    file=sys.stderr,
                    flush=True,
                )
                if self.on_reconnect_failure:
                    self.on_reconnect_failure()
                self._close_conn()
                time.sleep(10)

    def stop(self) -> None:
        if self.chan is not None:
            self.chan.stop_consuming()

    def shutdown(self) -> None:
        try:
            self.stop()
        except Exception:
            pass
        try:
            if self.conn is not None:
                self.conn.close()
        except Exception:
            pass
