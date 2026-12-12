import json
import os
from datetime import datetime
from collections import Counter

import httpx
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from diagnostics import BOOKS, fuse, vector

DSN = os.getenv("DATABASE_URL", "postgresql://demo:demo@db:5432/incidents")
SEARCH = os.getenv("SEARCH_URL", "http://search:9200")


def connect():
    return psycopg.connect(DSN, row_factory=dict_row, connect_timeout=4)


def initialize():
    with connect() as db, httpx.Client(base_url=SEARCH, timeout=12) as client:
        db.execute("CREATE EXTENSION IF NOT EXISTS vector")
        db.execute("""CREATE TABLE IF NOT EXISTS events(
            id text PRIMARY KEY, service text, at timestamptz, payload jsonb)""")
        db.execute("CREATE INDEX IF NOT EXISTS timeline ON events(service,at DESC)")
        db.execute(
            "CREATE TABLE IF NOT EXISTS manuals(id text PRIMARY KEY, embedding vector(4))"
        )
        for book in BOOKS:
            text = " ".join(book["examples"] + [book["title"]])
            db.execute(
                """INSERT INTO manuals VALUES (%s,%s::vector)
                       ON CONFLICT(id) DO UPDATE SET embedding=excluded.embedding""",
                (book["id"], json.dumps(vector(text))),
            )
            client.put(
                "/manuals/_doc/" + book["id"], json={"text": text}
            ).raise_for_status()
        client.post("/manuals/_refresh").raise_for_status()


def save(events):
    with connect() as db:
        with db.cursor() as cur:
            cur.executemany(
                """INSERT INTO events VALUES (%s,%s,%s,%s)
                          ON CONFLICT DO NOTHING""",
                [(e["id"], e["service"], e["timestamp"], Jsonb(e)) for e in events],
            )


def services():
    with connect() as db:
        rows = db.execute("""SELECT service, max(at) AS latest,
            count(*) FILTER (WHERE at >= now()-interval '35 min' AND at < now()-interval '5 min'
                AND payload->>'level' IN ('ERROR','FATAL') AND payload->>'kind'='log') AS prior,
            count(*) FILTER (WHERE at >= now()-interval '5 min'
                AND payload->>'level' IN ('ERROR','FATAL') AND payload->>'kind'='log') AS errors
            FROM events WHERE at<=now() GROUP BY service ORDER BY latest DESC LIMIT 50""").fetchall()
        for row in rows:
            row["spike"] = row["errors"] >= max(5, row.pop("prior") / 2)
        return rows


def snapshot(service):
    # A single SQL snapshot keeps counts aligned with samples under concurrent ingestion.
    with connect() as db:
        db.execute("SET TRANSACTION READ ONLY")
        rows = db.execute(
            """SELECT payload,extract(epoch FROM now()-at)::float AS age
            FROM events WHERE service=%s AND at BETWEEN now()-interval '35 minutes' AND now()
            ORDER BY at DESC""",
            (service,),
        ).fetchall()
    return summarize(rows)


def summarize(rows):
    recent, previous, metrics, deployment = [], 0, {}, None
    bins = Counter()
    for row in rows:
        e, age = row["payload"], row["age"]
        if not 0 <= age <= 2100:
            continue
        if e["kind"] == "deploy" and age <= 1800 and not deployment:
            deployment = e
        if e["kind"] == "metric" and age <= 300:
            metrics.setdefault(e["metric"], e)
        if e["kind"] == "log" and e["level"] in ("ERROR", "FATAL"):
            bins[min(int(age // 60), 34)] += 1
            if age <= 300:
                recent.append(e)
            else:
                previous += 1
    baseline = previous / 6
    if (
        deployment
        and recent
        and datetime.fromisoformat(deployment["timestamp"])
        > datetime.fromisoformat(recent[-1]["timestamp"])
    ):
        deployment = None
    return dict(
        errors=recent[:12],
        count=len(recent),
        baseline=round(baseline, 2),
        spike=len(recent) >= max(5, baseline * 3),
        metrics=list(metrics.values())[:20],
        deployment=deployment,
        trend=[bins[i] for i in reversed(range(35))],
    )


def retrieve(query):
    response = httpx.post(
        SEARCH + "/manuals/_search",
        timeout=5,
        json={"query": {"match": {"text": query}}, "size": 4},
    )
    lexical = [h["_id"] for h in response.raise_for_status().json()["hits"]["hits"]]
    with connect() as db:
        db.execute("SET TRANSACTION READ ONLY")
        rows = db.execute(
            "SELECT id FROM manuals ORDER BY embedding <=> %s::vector LIMIT 4",
            (json.dumps(vector(query)),),
        ).fetchall()
    return fuse(lexical, [row["id"] for row in rows])
