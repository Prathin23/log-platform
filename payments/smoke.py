"""Exercise live Kafka, Redis and PostgreSQL via the public API."""

import json
import time
import uuid
from urllib.request import Request, urlopen


def api(path, data=None, method=None, key=None):
    req = Request(
        "http://localhost:8090/api/" + path,
        None if data is None else json.dumps(data).encode(),
        {
            "Content-Type": "application/json",
            "Idempotency-Key": key or str(uuid.uuid4()),
        },
        method=method,
    )
    with urlopen(req, timeout=8) as response:
        return json.loads(response.read() or "null")


def wait(ids):
    for _ in range(60):
        found = {t["id"]: t["result"] for t in api("history")}
        if all(found.get(k) == v for k, v in ids.items()):
            return
        time.sleep(1)
    raise RuntimeError((found, ids))


if __name__ == "__main__":
    key = str(uuid.uuid4())
    pay = api("transfers", {"cents": 450}, key=key)
    assert pay == api("transfers", {"cents": 450}, key=key)
    entries = api("entries/" + pay["id"])
    assert len(entries) == 2 and sum(e["delta"] for e in entries) == 0
    assert api("entries/" + pay["id"]) == entries
    refund = api("transfers", {"cents": 150, "original": pay["id"]})
    expected = {pay["id"]: "MATCHED", refund["id"]: "MATCHED"}
    for scenario, result in [
        ("TIMEOUT", "MATCHED"),
        ("SHORT", "MISMATCH"),
        ("MISSING", "MISSING"),
    ]:
        item = api("transfers", {"cents": 100, "scenario": scenario})
        expected[item["id"]] = result
    wait(expected)
    print("Reconciled", expected)
    for ref, outcome in expected.items():
        if outcome != "MATCHED":
            api("settlements/" + ref, 100, "PUT")
    wait(dict.fromkeys(expected, "MATCHED"))
    print("All corrected statements matched")
