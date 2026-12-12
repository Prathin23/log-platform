"""End-to-end fault injection and diagnostic accuracy on synthetic scenarios."""

import json
import time
from urllib.request import Request, urlopen


def api(path, method="GET"):
    with urlopen(
        Request("http://localhost:8091/api/" + path, method=method), timeout=80
    ) as r:
        return json.load(r)


if __name__ == "__main__":
    cases = ["memory", "pool", "upstream", "settlement", "unknown", "quiet"]
    hits = 0
    for expected in cases:
        injected = api("simulate/" + expected, "POST")
        name = injected["service"]
        for _ in range(60):
            if any(
                s["service"] == name and s["errors"] == injected["errors"]
                for s in api("services")
            ):
                break
            time.sleep(1)
        else:
            raise TimeoutError("Kafka ingestion timed out for " + name)
        result = api("investigate/" + name)
        print(expected, "=>", result["cause"], result["books"])
        hits += int(result["cause"] == expected)
        if expected not in ("quiet", "unknown"):
            assert result["citations"] and all(
                e["id"] in result["report"] for e in result["citations"]
            )
            assert result["snapshot"]["deployment"]["id"] in result["report"]
    print(f"Correct: {hits}/{len(cases)}")
    assert hits == len(cases)
