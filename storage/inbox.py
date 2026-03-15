class PgInboxStore:
    def __init__(self, conn):
        self.conn = conn

    def with_transaction(self, fn):
        fn()
        self.conn.commit()

    def claim(self, message_id: str) -> bool:
        with self.conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO inbox_messages (message_key, status)
                VALUES (%s, 'processing')
                ON CONFLICT DO NOTHING
                """,
                (message_id,),
            )
            inserted = cur.rowcount == 1
        self.conn.commit()
        return inserted

    def mark_processed(self, message_id: str, *, commit: bool = True) -> None:
        with self.conn.cursor() as cur:
            cur.execute(
                """
                UPDATE inbox_messages
                SET status = 'processed',
                    processed_at = now(),
                    error_text = NULL
                WHERE message_key = %s
                """,
                (message_id,),
            )
        if commit:
            self.conn.commit()

    def mark_failed(self, message_id: str, error: str) -> None:
        with self.conn.cursor() as cur:
            cur.execute(
                """
                UPDATE inbox_messages
                SET status = 'failed',
                    error_text = %s
                WHERE message_key = %s
                """,
                (error, message_id),
            )
        self.conn.commit()
