CREATE TABLE orders (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL,
    amount bigint NOT NULL CHECK (amount > 0),
    description text NOT NULL CHECK (length(description) BETWEEN 1 AND 500),
    status text NOT NULL,
    created_at timestamptz NOT NULL,
    result_message_id uuid UNIQUE,
    payment_id uuid UNIQUE,
    failure_reason text,
    CHECK (
        (status='NEW' AND result_message_id IS NULL AND payment_id IS NULL AND failure_reason IS NULL)
        OR (status='FINISHED' AND result_message_id IS NOT NULL AND payment_id IS NOT NULL AND failure_reason IS NULL)
        OR (status='CANCELLED' AND result_message_id IS NOT NULL AND payment_id IS NOT NULL
            AND failure_reason IS NOT NULL AND failure_reason IN ('ACCOUNT_NOT_FOUND','INSUFFICIENT_FUNDS'))
    )
);
CREATE INDEX orders_by_user ON orders(user_id,created_at DESC,id);
CREATE TABLE result_receipts (
    message_id uuid PRIMARY KEY,
    order_id uuid NOT NULL,
    payload jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX result_receipts_order ON result_receipts(order_id);
