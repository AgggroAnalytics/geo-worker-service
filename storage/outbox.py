"""
Outbox store: append-only log of messages to be published.
"""
import json
from typing import Any, Protocol, TypedDict


class OutboxRecord(TypedDict):
    id: int
    message_key: str
    correlation_id: str | None
    reply_to: str
    exchange: str
    payload: dict[str, Any]
    status: str


class OutboxStore(Protocol):
    def insert(
        self,
        *,
        message_key: str,
        correlation_id: str | None,
        reply_to: str,
        payload: dict[str, Any],
        exchange: str = "",
        commit: bool = True,
    ) -> None:
        ...

    def fetch_pending(self, limit: int = 100) -> list[OutboxRecord]:
        ...

    def mark_sent(self, record_id: int) -> None:
        ...

    def mark_failed(self, record_id: int, error: str) -> None:
        ...


class PgOutboxStore:
    def __init__(self, conn):
        self.conn = conn

    def insert(
        self,
        *,
        message_key: str,
        correlation_id: str | None,
        reply_to: str,
        payload: dict[str, Any],
        exchange: str = "",
        commit: bool = True,
    ) -> None:
        with self.conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO outbox_messages
                  (message_key, correlation_id, reply_to, exchange, payload, status)
                VALUES (%s, %s, %s, %s, %s::jsonb, 'pending')
                """,
                (message_key, correlation_id, reply_to, exchange, json.dumps(payload)),
            )
        if commit:
            self.conn.commit()

    def fetch_pending(self, limit: int = 100) -> list[OutboxRecord]:
        with self.conn.cursor() as cur:
            cur.execute(
                """
                UPDATE outbox_messages
                SET status = 'pending', claimed_at = NULL
                WHERE status = 'publishing'
                  AND claimed_at < now() - interval '30 seconds'
                """
            )
            cur.execute(
                """
                WITH claimed AS (
                    SELECT id FROM outbox_messages
                    WHERE status = 'pending'
                    ORDER BY id
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE outbox_messages m
                SET status = 'publishing', claimed_at = now()
                FROM claimed
                WHERE m.id = claimed.id
                RETURNING m.id, m.message_key, m.correlation_id, m.reply_to,
                          m.exchange, m.payload, m.status
                """,
                (limit,),
            )
            rows = cur.fetchall()
        self.conn.commit()
        return [
            {
                "id": r[0],
                "message_key": r[1],
                "correlation_id": r[2],
                "reply_to": r[3],
                "exchange": r[4],
                "payload": r[5] if isinstance(r[5], dict) else json.loads(r[5]),
                "status": r[6],
            }
            for r in rows
        ]

    def mark_sent(self, record_id: int) -> None:
        with self.conn.cursor() as cur:
            cur.execute(
                "UPDATE outbox_messages SET status = 'sent', sent_at = now() WHERE id = %s",
                (record_id,),
            )
        self.conn.commit()

    def mark_failed(self, record_id: int, error: str) -> None:
        with self.conn.cursor() as cur:
            cur.execute(
                "UPDATE outbox_messages SET status = 'failed', error_text = %s WHERE id = %s",
                (error, record_id),
            )
        self.conn.commit()
