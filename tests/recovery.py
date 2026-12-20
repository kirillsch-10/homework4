"""Fault injection against a disposable development stack. Do not run on real customer data.

Uses temporary database triggers to fail precisely between debit and commit or during result application.
Run after integration.py: python3 tests/recovery.py --disposable
"""
import json
import os
import subprocess
import sys
from integration import (api, balance, command, create_account, create_order, management,
                         processed, publish, report, result, sql, sql_client, user, wait_for)

DOTNET = os.getenv("LOCAL_DOTNET")


def cli(service, *args, vhost=None, expected=0):
    host = "127.0.0.1:55672" if DOTNET else "rabbitmq:5672"
    uri = f"amqp://market:market-dev@{host}/{vhost}"
    if DOTNET:
        env = dict(os.environ, ConnectionStrings__Database=f"Host=127.0.0.1;Port=55432;Database={service};Username=agent")
        if vhost:
            env["Rabbit__Uri"] = uri
        cmd = [DOTNET, f"src/{service.capitalize()}/bin/{os.getenv('LOCAL_BUILD_CONFIGURATION', 'Debug')}/net10.0/{service.capitalize()}.dll"]
    else:
        env = None
        cmd = ["docker", "compose", "exec", "-T"]
        if vhost:
            cmd.extend(["-e", "Rabbit__Uri=" + uri])
        cmd.extend([service, "dotnet", service.capitalize() + ".dll"])
    run = subprocess.run(cmd + list(args), env=env, capture_output=True, text=True, timeout=30)
    assert run.returncode == expected, (run.returncode, run.stdout, run.stderr)
    return run.stderr


def competing_commands():
    # Hold the account row until both commands have reached Inbox.
    # In a scaled stack the second worker must wait for the first payment reservation.
    u = user()
    create_account(u, 1000)
    with subprocess.Popen(sql_client("payments"), stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, text=True) as session:
        try:
            session.stdin.write(f"""
                SET application_name = 'test-{u}';
                SET idle_in_transaction_session_timeout = '60s';
                BEGIN;
                SELECT 1 FROM accounts WHERE user_id='{u}' FOR UPDATE;
            """)
            session.stdin.flush()
            wait_for(lambda: sql("payments", f"""
                SELECT count(*) FROM pg_stat_activity
                WHERE application_name='test-{u}' AND state='idle in transaction'
            """) == "1", timeout=15)
            order = create_order(u, 700)
            publish("payment.requests", command(order))
            wait_for(lambda: sql("payments", f"""
                SELECT count(*) FROM inbox WHERE order_id='{order['id']}' AND state='PENDING'
            """) == "2", timeout=20)
            assert balance(u) == 1000
        finally:
            session.stdin.close()  # Closing the session rolls back and releases the lock.
            session.wait(timeout=10)
    result(u, order, "FINISHED")
    processed(order, 2)
    assert balance(u) == 300
    report("two commands before first debit, one payment, one result and one debit")


def invalid_states():
    # SQLSTATE 23514 means a CHECK violation. P0001 comes from the deferred trigger at commit.
    order = user()
    for status, reason, code in (("FAILED", "NULL", "23514"), ("SUCCESS", "'INSUFFICIENT_FUNDS'", "23514"),
                                 ("PROCESSING", "NULL", "P0001")):
        sql("payments", f"""
            INSERT INTO payments(id, order_id, user_id, amount, status, failure_reason)
            VALUES (gen_random_uuid(), '{order}', gen_random_uuid(), 50, '{status}', {reason})
        """, rejected=code)
    assert sql("payments", f"SELECT count(*) FROM payments WHERE order_id='{order}'") == "0"
    sql("orders", f"""
        INSERT INTO orders(id, user_id, amount, description, status, created_at, payment_id, result_message_id)
        VALUES ('{order}', gen_random_uuid(), 50, 'test', 'CANCELLED', now(), gen_random_uuid(), gen_random_uuid())
    """, rejected="23514")
    report("database rejects unfinished payments and contradictory terminal states")


def order_rollback():
    u = user()
    sql("orders", f"""
      CREATE FUNCTION test_skip_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF NEW.payload->>'userId' = '{u}' THEN RETURN NULL; END IF;
        RETURN NEW;
      END $$;
      CREATE TRIGGER test_skip_outbox BEFORE INSERT ON outbox
      FOR EACH ROW EXECUTE FUNCTION test_skip_outbox();
    """)
    try:
        api(u, "POST", "/orders", {"amount": 50, "description": "rollback"}, 500)
        assert api(u, "GET", "/orders") == []
        assert sql("orders", f"SELECT count(*) FROM outbox WHERE payload->>'userId'='{u}'") == "0"
    finally:
        sql("orders", "DROP TRIGGER test_skip_outbox ON outbox; DROP FUNCTION test_skip_outbox();")
    report("T1 rolled back when Outbox insert affected zero rows")


def rollback_and_retry():
    u = user()
    create_account(u, 1000)
    # Only this user's PaymentSucceeded publication fails. Debit happened earlier in T3.
    sql("payments", f"""
      CREATE OR REPLACE FUNCTION test_fail_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF NEW.payload->>'userId' = '{u}' THEN RAISE EXCEPTION 'test after debit'; END IF;
        RETURN NEW;
      END $$;
      CREATE TRIGGER test_fail_outbox BEFORE INSERT ON outbox
      FOR EACH ROW EXECUTE FUNCTION test_fail_outbox();
    """)
    try:
        o = create_order(u, 700)
        second = create_order(u, 100)
        wait_for(lambda: sql("payments", f"SELECT attempts FROM inbox WHERE order_id='{o['id']}'") not in ("", "0"))
        assert balance(u) == 1000
        assert sql("payments", f"SELECT count(*) FROM payments WHERE order_id='{o['id']}'") == "0"
        # Another row progresses while the failed command is being retried.
        other = user()
        create_account(other, 100)
        result(other, create_order(other, 10), "FINISHED")
        wait_for(lambda: sql("payments", f"SELECT state FROM inbox WHERE order_id='{o['id']}'") == "QUARANTINED")
        entry = sql("payments", f"SELECT message_id,revision,attempts FROM inbox WHERE order_id='{o['id']}'").split("|")
        assert entry[2] == "5" and balance(u) == 1000
        wait_for(lambda: sql("payments", f"SELECT state FROM inbox WHERE order_id='{second['id']}'") == "QUARANTINED")
        old = sql("payments", f"SELECT message_id,revision FROM inbox WHERE order_id='{second['id']}'").split("|")
    finally:
        sql("payments", "DROP TRIGGER IF EXISTS test_fail_outbox ON outbox; DROP FUNCTION IF EXISTS test_fail_outbox();")
    operation = user()
    cli("payments", "release", *entry[:2], operation, "integration-test", "fault removed")
    cli("payments", "release", *entry[:2], user(), "integration-test", "stale revision", expected=1)
    result(u, o, "FINISHED")
    assert balance(u) == 300
    assert sql("payments", f"SELECT count(*) FROM payments WHERE order_id='{o['id']}'") == "1"
    report("T3 rollback after debit, retry schedule, quarantine and release")
    cli("payments", "replace", *old, operation, "integration-test", "reused ID", expected=1)
    cli("payments", "replace", *old, user(), "integration-test", "replace")
    row = sql("payments", f"SELECT revision FROM inbox WHERE message_id='{old[0]}' AND replaced")
    assert int(row) == int(old[1]) + 1
    cli("payments", "release", old[0], row, user(), "integration-test", "already replaced", expected=1)
    cli("orders", "replay", second["id"], user(), "integration-test", "new command", "new-id")
    result(u, second, "FINISHED")
    assert balance(u) == 200
    report("replacement blocks release; replay with new ID; operation ID cannot be reused")


def recover_result():
    u = user()
    create_account(u, 1000)
    # Simulate a permanent local conflict after the payment's commit.
    sql("orders", f"""
      CREATE OR REPLACE FUNCTION test_reject_result() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF NEW.user_id='{u}' AND NEW.status='FINISHED' THEN
          RAISE unique_violation USING MESSAGE='test result conflict';
        END IF;
        RETURN NEW;
      END $$;
      CREATE TRIGGER test_reject_result BEFORE UPDATE ON orders
      FOR EACH ROW EXECUTE FUNCTION test_reject_result();
    """)
    before = management("GET", "queues/%2F/payment.results.dlq")["messages"]
    try:
        o = create_order(u, 700)
        wait_for(lambda: management("GET", "queues/%2F/payment.results.dlq")["messages"] > before)
        assert balance(u) == 300
        assert api(u, "GET", "/orders/" + o["id"])["status"] == "NEW"
        assert sql("orders", f"SELECT count(*) FROM result_receipts WHERE order_id='{o['id']}'") == "0"
    finally:
        sql("orders", "DROP TRIGGER IF EXISTS test_reject_result ON orders; DROP FUNCTION IF EXISTS test_reject_result();")
    op = user()
    cli("payments", "replay", o["id"], op, "integration-test", "result handler repaired")
    result(u, o, "FINISHED")
    cli("payments", "replay", o["id"], op, "integration-test", "same recovery operation")
    assert balance(u) == 300
    assert sql("payments", f"SELECT state FROM recovery_log WHERE operation_id='{op}'") == "SENT"
    assert sql("payments", f"SELECT count(*) FROM payments WHERE order_id='{o['id']}'") == "1"
    report("replay saved result after DLQ without another debit")


def mandatory_return():
    # The real payment queue remains untouched. Only the CLI connects to this temporary vhost.
    u = user()
    create_account(u, 1000)
    o = create_order(u, 700)
    result(u, o, "FINISHED")
    op = user()
    host = "test-" + user()
    queue = f"queues/{host}/payment.requests"
    args = ["orders", "replay", o["id"], op, "integration-test", "routing check"]
    management("PUT", "vhosts/" + host, {}, 201)
    try:
        error = cli(*args, vhost=host, expected=1)
        assert "Replay not confirmed" in error, error
        query = f"SELECT state,replay_payload->>'messageId' FROM recovery_log WHERE operation_id='{op}'"
        state, message = sql("orders", query).split("|")
        assert state == "READY"
        management("PUT", queue, {
            "durable": True, "auto_delete": False, "arguments": {"x-queue-type": "quorum"}
        }, 201)
        cli(*args, vhost=host)
        assert sql("orders", query) == "SENT|" + message
        deliveries = management("POST", queue + "/get", {
            "count": 2, "ackmode": "ack_requeue_false", "encoding": "auto"
        })
        assert len(deliveries) == 1 and json.loads(deliveries[0]["payload"])["messageId"] == message
    finally:
        management("DELETE", "vhosts/" + host, expected=204)
    assert balance(u) == 300
    report("mandatory return leaves replay READY; same message confirmed after routing is restored")


if __name__ == "__main__":
    if sys.argv[1:] != ["--disposable"]:
        sys.exit("Run only on an isolated test stack using --disposable.")
    competing_commands()
    invalid_states()
    order_rollback()
    rollback_and_retry()
    recover_result()
    mandatory_return()
    print("All recovery groups passed.", flush=True)
