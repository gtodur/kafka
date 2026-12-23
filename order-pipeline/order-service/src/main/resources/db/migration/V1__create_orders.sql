-- The business table. (The outbox table arrives in step 2, as its own migration.)
CREATE TABLE orders (
    id          UUID PRIMARY KEY,
    customer_id TEXT        NOT NULL,
    sku         TEXT        NOT NULL,
    quantity    INT         NOT NULL CHECK (quantity > 0),
    status      TEXT        NOT NULL DEFAULT 'PENDING',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
