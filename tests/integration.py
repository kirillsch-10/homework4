"""Integration checks against a running, disposable VyshMarket stack.

Uses only Python's standard library. The management API is needed for fault/duplicate injection.
Run: python3 tests/integration.py
"""
import base64
import concurrent.futures
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
import uuid

BASE = os.getenv("MARKET_URL", "http://localhost:8080")
BROKER = os.getenv("RABBIT_MANAGEMENT_URL", "http://127.0.0.1:15672")
AUTH = base64.b64encode(b"market:market-dev").decode()
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
PG = os.getenv("LOCAL_PSQL")


def sql_client(service):
    if PG:
        cmd = [PG, "-h", "127.0.0.1", "-p", "55432", "-U", "agent", "-d", service]
    else:
        cmd = ["docker", "compose", "exec", "-T", service + "-db", "psql", "-U", service, "-d", service]
    return cmd + ["-X", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose", "-qAt"]


def sql(service, statement, *, rejected=None):
    process = subprocess.run(sql_client(service) + ["-c", statement],
                             text=True, capture_output=True, timeout=30)
    if rejected:
        assert process.returncode != 0 and rejected in process.stderr, process.stderr
    else:
        assert process.returncode == 0, process.stderr
    return process.stdout.strip()


def request(method, url, body=None, headers=None, expected=200):
    headers = dict(headers or {})
    if body is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(
        url, body if body is None or isinstance(body, bytes) else json.dumps(body).encode(), headers, method=method
    )
    try:
        response = OPENER.open(req, timeout=30)
    except urllib.error.HTTPError as exc:
        response = exc
    with response:
        data = response.read()
        assert response.status == expected, (method, url, response.status, expected, data)
        return json.loads(data) if data and "json" in response.headers.get("Content-Type", "") else None


def api(user, method, path, body=None, expected=200):
    return request(method, BASE + path, body, {"X-User-Id": user}, expected)


def management(method, path, body=None, expected=200):
    return request(method, BROKER + "/api/" + path, body, {"Authorization": "Basic " + AUTH}, expected)


def user():
    return str(uuid.uuid4())


def create_account(u, amount=0):
    assert api(u, "POST", "/accounts", expected=201)["balance"] == 0
    if amount:
        assert api(u, "POST", "/accounts/top-ups", {"amount": amount})["balance"] == amount


def create_order(u, amount, description="test order"):
    return api(u, "POST", "/orders", {"amount": amount, "description": description}, 201)


def balance(u):
    return api(u, "GET", "/accounts/balance")["balance"]


def wait_for(check, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.25)
    raise AssertionError("Timed out waiting for: " + repr(check))


def result(u, order, status):
    def check():
        row = api(u, "GET", "/orders/" + order["id"])
        return row if row["status"] != "NEW" else None
    row = wait_for(check)
    assert row["status"] == status, row
    return row


def publish(queue, payload):
    answer = management("POST", "exchanges/%2F/amq.default/publish", {
        "properties": {"delivery_mode": 2, "content_type": "application/json"},
        "routing_key": queue, "payload": json.dumps(payload), "payload_encoding": "string"
    })
    assert answer["routed"], answer


def command(order, message_id=None):
    return {
        "messageId": message_id or user(), "correlationId": order["id"], "orderId": order["id"],
        "userId": order["userId"], "amount": order["amount"], "type": "ProcessPayment", "version": 1
    }


def report(name):
    print("PASS", name, flush=True)


def validation():
    u = user()
    create_account(u, 1000)
    request("GET", BASE + "/orders", expected=400)
    for invalid in ("not-a-uuid", str(uuid.UUID(int=0)), u + "," + u):
        api(invalid, "GET", "/orders", expected=400)
    for body in ({"amount": "500"}, {"amount": 1.25}, {"amount": 2**63},
                 {"amount": 1, "userId": u}, b'{"amount":1,"amount":2}'):
        api(u, "POST", "/accounts/top-ups", body, 400)
    for text in (" ", "a\x00b", "🙂" * 501, None):
        api(u, "POST", "/orders", {"amount": 1, "description": text}, 422)
    assert api(u, "GET", "/orders") == [] and balance(u) == 1000
    order = create_order(u, 100, "  " + "🙂" * 500 + " ")
    assert result(u, order, "FINISHED")["description"] == "🙂" * 500 and balance(u) == 900
    report("invalid headers and JSON, NUL rejection, Unicode length and trimming")


def processed(order, count):
    query = f"SELECT count(*) FROM inbox WHERE order_id='{order['id']}' AND state='PROCESSED'"
    wait_for(lambda: sql("payments", query) == str(count))
    for table in ("payments", "outbox"):
        assert sql("payments", f"SELECT count(*) FROM {table} WHERE order_id='{order['id']}'") == "1"


def main():
    validation()
    u = user()
    create_account(u, 50000)
    api(u, "POST", "/accounts", expected=409)
    order = create_order(u, 15000)
    assert order["status"] == "NEW"
    paid = result(u, order, "FINISHED")
    assert balance(u) == 35000
    assert len(api(u, "GET", "/orders")) == 1
    stranger = user()
    api(stranger, "GET", "/orders/" + order["id"], expected=404)
    assert api(stranger, "GET", "/orders") == []
    api(stranger, "POST", "/accounts/top-ups", {"amount": 1}, 404)
    api(user(), "GET", "/accounts/balance", expected=404)
    api(u, "POST", "/accounts/top-ups", {"amount": 0}, 422)
    api(u, "POST", "/orders", {"amount": -1, "description": "bad"}, 422)
    report("six endpoints, isolation, validation and successful payment")

    missing = user()
    assert result(missing, create_order(missing, 100), "CANCELLED")["failureReason"] == "ACCOUNT_NOT_FOUND"
    poor = user()
    create_account(poor, 10)
    declined = create_order(poor, 100)
    assert result(poor, declined, "CANCELLED")["failureReason"] == "INSUFFICIENT_FUNDS"
    api(poor, "POST", "/accounts/top-ups", {"amount": 200})
    publish("payment.requests", command(declined))
    processed(declined, 2)
    assert balance(poor) == 210
    assert api(poor, "GET", "/orders/" + declined["id"])["status"] == "CANCELLED"
    report("missing account, insufficient funds, final failed payment")

    duplicate = command(order)
    for _ in range(10):
        publish("payment.requests", duplicate)
    for _ in range(4):
        publish("payment.requests", command(order))
    processed(order, 6)
    assert balance(u) == 35000
    report("transport duplicates and distinct message IDs for one order")

    # A duplicate result with a new transport ID must preserve the original terminal state.
    event = command(order)
    event.update(type="PaymentSucceeded", paymentId=paid["paymentId"])
    publish("payment.results", event)
    publish("payment.results", event)
    wait_for(lambda: sql("orders", f"SELECT count(*) FROM result_receipts WHERE order_id='{order['id']}'") == "2")
    assert api(u, "GET", "/orders/" + order["id"]) == paid
    report("idempotent result application")

    race = user()
    create_account(race, 1000)
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
        orders = list(executor.map(lambda _: create_order(race, 700), range(2)))
    statuses = []
    for item in orders:
        statuses.append(wait_for(lambda: (x if (x := api(race, "GET", "/orders/" + item["id"]))["status"] != "NEW" else None))["status"])
    assert sorted(statuses) == ["CANCELLED", "FINISHED"] and balance(race) == 300
    report("two concurrent orders competing for one balance")

    load = user()
    create_account(load, 20000)
    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as executor:
        first = create_order(load, 100)
        jobs = []
        for _ in range(99):
            jobs.append(executor.submit(api, load, "POST", "/accounts/top-ups", {"amount": 30}))
            jobs.append(executor.submit(create_order, load, 100))
        # The last credit must happen after at least one debit.
        result(load, first, "FINISHED")
        api(load, "POST", "/accounts/top-ups", {"amount": 30})
        for job in jobs:
            job.result()
    all_orders = wait_for(lambda: (rows if len(rows := api(load, "GET", "/orders")) == 100
                                   and all(x["status"] != "NEW" for x in rows) else None))
    assert all(x["status"] == "FINISHED" for x in all_orders)
    assert balance(load) == 13000
    assert sql("payments", f"SELECT count(*) FROM payments WHERE user_id='{load}' AND status='SUCCESS'") == "100"
    report("100 concurrent top-ups and 100 successful payments")

    big = user()
    create_account(big, 2**63 - 6)
    def top():
        try:
            api(big, "POST", "/accounts/top-ups", {"amount": 4})
            return 200
        except AssertionError as exc:
            assert exc.args[0][2] == 422, exc
            return 422
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
        statuses = list(executor.map(lambda _: top(), range(2)))
    assert sorted(statuses) == [200, 422] and balance(big) == 2**63 - 2
    report("concurrent overflow protection")

    # Verify policy-based DLQ actually works, including rejection of a reused ID.
    dlq = "queues/%2F/payment.requests.dlq"
    before = management("GET", dlq)["messages"]
    invalid = [dict(command(order), **change) for change in (
        {"amount": 0}, {"amount": "15000"}, {"amount": 1.5},
        {"userId": str(uuid.UUID(int=0))}, {"version": 2}, {"type": "Unknown"},
        {"unexpected": 1}, {"correlationId": user()})]
    invalid.append(dict(duplicate, amount=1))
    for message in invalid:
        publish("payment.requests", message)
    wait_for(lambda: management("GET", dlq)["messages"] >= before + len(invalid))
    assert sql("payments", f"SELECT count(*) FROM inbox WHERE order_id='{order['id']}'") == "6"
    assert balance(u) == 35000
    report("invalid and conflicting messages in durable DLQ")

    result_dlq = "queues/%2F/payment.results.dlq"
    before = management("GET", result_dlq)["messages"]
    publish("payment.results", dict(event, messageId=user(), type="PaymentFailed", reason="INSUFFICIENT_FUNDS"))
    publish("payment.results", dict(event, amount=1))
    wait_for(lambda: management("GET", result_dlq)["messages"] >= before + 2)
    assert sql("orders", f"SELECT count(*) FROM result_receipts WHERE order_id='{order['id']}'") == "2"
    assert api(u, "GET", "/orders/" + order["id"]) == paid
    assert balance(u) == 35000
    report("contradicting result isolated; terminal status unchanged")
    print("All integration groups passed.", flush=True)


if __name__ == "__main__":
    main()
