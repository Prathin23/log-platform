"""Run against both local stacks. Creates five one-dollar synthetic payments."""

import json
import time
from urllib.request import Request, urlopen
from uuid import uuid4


def call(port, path, data=None):
    request = Request(
        f"http://localhost:{port}/api/{path}",
        json.dumps(data).encode() if data is not None else None,
        {"Content-Type": "application/json", "Idempotency-Key": str(uuid4())},
    )
    with urlopen(request, timeout=80) as response:
        return json.load(response)


def wait_for(check, name):
    for _ in range(60):
        if value := check():
            return value
        time.sleep(1)
    raise TimeoutError(name)


def main():
    service = "clearing-" + uuid4().hex[:6]
    ids = {
        call(8090, "transfers", {"cents": 100, "scenario": "SHORT"})["id"]
        for _ in range(5)
    }

    def mismatches():
        rows = [
            t
            for t in call(8090, "history")
            if t["id"] in ids and t["result"] == "MISMATCH"
        ]
        return rows if len(rows) == len(ids) else None

    rows = wait_for(
        mismatches, "Waiting for the five statements on an idle payment stack"
    )
    signals = [
        {
            "id": t["id"],
            "service": service,
            "level": "ERROR",
            "trace_id": t["id"],
            "message": f"Settlement mismatch. Expected {t['expected']} cents, received {t['actual']}.",
        }
        for t in rows
    ]
    signals.append(
        {
            "service": service,
            "kind": "metric",
            "metric": "exception_count",
            "value": len(rows),
        }
    )
    call(8091, "events", signals)
    wait_for(
        lambda: any(
            s["service"] == service and s["spike"] for s in call(8091, "services")
        ),
        "Waiting for the incident detector",
    )
    case = call(8091, "investigate/" + service)
    print(case["report"])
    assert case["cause"] == "settlement"
    assert any(e["id"] in ids for e in case["citations"])


if __name__ == "__main__":
    main()
