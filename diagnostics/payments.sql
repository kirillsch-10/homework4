SELECT message_id, order_id, state, replaced, now() - received_at AS age,
       revision, attempts, next_attempt_at, last_error
FROM inbox WHERE state <> 'PROCESSED' ORDER BY received_at;

SELECT order_id, message_id, now() - created_at AS age, attempts, last_error,
       next_attempt_at, lease_until
FROM outbox WHERE published_at IS NULL ORDER BY created_at;

SELECT operation_id, order_id, now() - created_at AS age
FROM recovery_log WHERE state = 'READY' ORDER BY created_at;
