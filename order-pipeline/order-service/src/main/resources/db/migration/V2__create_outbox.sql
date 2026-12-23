-- The transactional outbox. A row is inserted here in the SAME transaction as the business row,
-- so "order exists" and "event is owed to Kafka" are one atomic fact. A separate publisher sends the rows.
CREATE TABLE outbox (
    id           UUID PRIMARY KEY,           -- also sent to Kafka as the "eventId" header (used for dedup later)
    aggregate_id TEXT        NOT NULL,       -- the order id; becomes the Kafka message key (per-order ordering)
    event_type   TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ                 -- NULL = not yet confirmed by Kafka
);

-- The publisher only ever looks for unpublished rows, so index just those.
CREATE INDEX outbox_unpublished_idx ON outbox (created_at) WHERE published_at IS NULL;
