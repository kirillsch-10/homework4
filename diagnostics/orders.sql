SELECT id AS order_id, now() - created_at AS age
FROM orders WHERE status = 'NEW' AND created_at < now() - interval '2 minutes'
ORDER BY created_at;

SELECT order_id, message_id, now() - created_at AS age, attempts, last_error,
       next_attempt_at, lease_until
FROM outbox WHERE published_at IS NULL ORDER BY created_at;

SELECT operation_id, order_id, now() - created_at AS age
FROM recovery_log WHERE state = 'READY' ORDER BY created_at;
