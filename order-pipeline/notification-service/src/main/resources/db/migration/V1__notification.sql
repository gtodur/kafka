CREATE TABLE processed_event (
    event_id     TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per "e-mail" we decided to send. (Sending is simulated by a log line.)
CREATE TABLE notification (
    id          BIGSERIAL PRIMARY KEY,
    order_id    TEXT        NOT NULL,
    customer_id TEXT        NOT NULL,
    message     TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
