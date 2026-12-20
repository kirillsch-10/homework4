CREATE TABLE outbox (
    message_id uuid PRIMARY KEY,
    order_id uuid NOT NULL UNIQUE,
    type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    attempts bigint NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    lease_token uuid,
    lease_until timestamptz,
    last_error text,
    CHECK ((lease_token IS NULL) = (lease_until IS NULL)),
    CHECK (published_at IS NULL OR lease_token IS NULL)
);
CREATE INDEX outbox_ready ON outbox(next_attempt_at,created_at) WHERE published_at IS NULL;

CREATE TABLE recovery_log (
    operation_id uuid PRIMARY KEY,
    order_id uuid NOT NULL,
    source_message_id uuid NOT NULL,
    action text NOT NULL,
    operator_id text NOT NULL,
    reason text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    state text NOT NULL CHECK (state IN ('READY','SENT','DONE')),
    details text NOT NULL DEFAULT '',
    replay_payload jsonb,
    completed_at timestamptz,
    CHECK (action <> 'REPLAY' OR replay_payload IS NOT NULL)
);
