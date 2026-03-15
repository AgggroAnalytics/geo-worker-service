-- Inbox: deduplication and processing status for incoming messages
CREATE TABLE IF NOT EXISTS inbox_messages (
    message_key TEXT PRIMARY KEY,
    status TEXT NOT NULL DEFAULT 'processing',
    processed_at TIMESTAMPTZ,
    error_text TEXT,
    created_at TIMESTAMPTZ DEFAULT now()
);

-- Outbox: messages to be published by the outbox publisher worker
CREATE TABLE IF NOT EXISTS outbox_messages (
    id BIGSERIAL PRIMARY KEY,
    message_key TEXT NOT NULL,
    correlation_id TEXT,
    reply_to TEXT NOT NULL,
    exchange TEXT NOT NULL DEFAULT '',
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TIMESTAMPTZ DEFAULT now(),
    sent_at TIMESTAMPTZ,
    claimed_at TIMESTAMPTZ,
    error_text TEXT
);

CREATE INDEX IF NOT EXISTS idx_outbox_messages_status
    ON outbox_messages (status) WHERE status = 'pending';
