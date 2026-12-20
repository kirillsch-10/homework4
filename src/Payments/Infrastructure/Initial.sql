CREATE TABLE accounts (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL UNIQUE,
    balance bigint NOT NULL DEFAULT 0 CHECK (balance >= 0)
);
CREATE TABLE payments (
    id uuid PRIMARY KEY,
    order_id uuid NOT NULL UNIQUE,
    user_id uuid NOT NULL,
    amount bigint NOT NULL CHECK(amount > 0),
    status text NOT NULL,
    failure_reason text,
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((status IN ('PROCESSING','SUCCESS') AND failure_reason IS NULL)
        OR (status='FAILED' AND failure_reason IS NOT NULL
            AND failure_reason IN ('ACCOUNT_NOT_FOUND','INSUFFICIENT_FUNDS')))
);
CREATE FUNCTION check_payment_finished() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM payments WHERE id=NEW.id AND status='PROCESSING') THEN
        RAISE EXCEPTION 'An unfinished payment cannot be committed';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER payment_finished
AFTER INSERT OR UPDATE ON payments DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION check_payment_finished();

CREATE TABLE inbox (
    message_id uuid PRIMARY KEY,
    order_id uuid NOT NULL,
    payload jsonb NOT NULL,
    state text NOT NULL DEFAULT 'PENDING',
    received_at timestamptz NOT NULL DEFAULT now(),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    processed_at timestamptz,
    last_error text,
    replaced boolean NOT NULL DEFAULT false,
    CHECK ((state='PENDING' AND processed_at IS NULL)
           OR (state='PROCESSED' AND processed_at IS NOT NULL)
           OR (state='QUARANTINED' AND processed_at IS NULL AND last_error IS NOT NULL)),
    CHECK (NOT replaced OR state='QUARANTINED')
);
CREATE INDEX inbox_ready ON inbox(next_attempt_at,received_at,message_id) WHERE state='PENDING';
