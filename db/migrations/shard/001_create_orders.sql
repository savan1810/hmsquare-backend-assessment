CREATE TABLE IF NOT EXISTS orders (
    order_id       VARCHAR(64)    PRIMARY KEY,
    customer_id    VARCHAR(64)    NOT NULL,
    order_date     TIMESTAMPTZ    NOT NULL,
    order_amount   NUMERIC(14, 2) NOT NULL CHECK (order_amount >= 0),
    status         VARCHAR(20)    NOT NULL CHECK (status IN ('pending', 'processing', 'shipped', 'delivered', 'cancelled', 'refunded')),
    bucket         SMALLINT       NOT NULL,
    upload_job_id  UUID,
    created_at     TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_orders_customer_date ON orders (customer_id, order_date DESC);

CREATE INDEX IF NOT EXISTS idx_orders_bucket ON orders (bucket);
