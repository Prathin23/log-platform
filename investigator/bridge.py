"""Copy actual sandbox discrepancies into Casebook once per exception ID and outcome."""

import json
from urllib.request import Request, urlopen


def forward():
    with urlopen("http://localhost:8090/api/summary", timeout=8) as res:
        data = json.load(res)
    events = [
        {
            "service": "clearing",
            "level": "ERROR",
            "id": row["id"] + "-" + row["result"],
            "message": "Settlement statement " + row["result"].lower(),
            "trace_id": row["id"],
        }
        for row in data["exceptions"]
    ]
    events.append(
        {
            "service": "clearing",
            "kind": "metric",
            "metric": "exception_count",
            "value": len(events),
        }
    )
    req = Request(
        "http://localhost:8091/api/events",
        json.dumps(events).encode(),
        {"Content-Type": "application/json"},
    )
    with urlopen(req, timeout=20) as res:
        print(json.load(res))


if __name__ == "__main__":
    forward()
