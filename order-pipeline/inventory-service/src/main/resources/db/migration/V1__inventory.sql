-- Dedup table: one row per event already handled. The primary key is the unique constraint that does the work.
CREATE TABLE processed_event (
    event_id     TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE stock (
    sku       TEXT PRIMARY KEY,
    available INT NOT NULL CHECK (available >= 0)
);

-- Deliberately NO unique constraint on order_id: a repeated event must not be rejected "by accident",
-- so the dedup table is the only thing standing between a duplicate and a double reservation.
CREATE TABLE reservation (
    id         BIGSERIAL PRIMARY KEY,
    order_id   TEXT        NOT NULL,
    sku        TEXT        NOT NULL,
    quantity   INT         NOT NULL,
    status     TEXT        NOT NULL,          -- RESERVED or REJECTED
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO stock (sku, available) VALUES ('SKU-RED-1', 100), ('SKU-BLUE-3', 100);
