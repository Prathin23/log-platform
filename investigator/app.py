import asyncio
import logging
import os
import sys
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.staticfiles import StaticFiles
from google.protobuf.message import DecodeError
from kafka import KafkaProducer, KafkaConsumer
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from prometheus_client import Counter, Gauge, generate_latest
from starlette.concurrency import run_in_threadpool

import store
from agent import graph
from diagnostics import BY_ID
from events import Event, FAULTS, inject, otlp

BROKER = os.getenv("BROKER", "broker:9092")
TOPIC = os.getenv("TOPIC", "logs")
INGESTED = Counter("signals", "Events accepted by Kafka", ["kind"])
INVALID = Counter("signals_invalid", "Invalid Kafka records skipped")
ALIVE = Gauge("signal_worker_ready", "Consumer joined the signal stream")
logger = logging.getLogger("uvicorn.error")


def consume(stop):
    while not stop.is_set():
        client = None
        try:
            client = KafkaConsumer(
                TOPIC,
                bootstrap_servers=BROKER,
                group_id="casebook-v1",
                enable_auto_commit=False,
                auto_offset_reset="earliest",
            )
            while not stop.is_set():
                batch = client.poll(timeout_ms=500, max_records=500)
                if client.assignment():
                    ALIVE.set(1)
                if not batch:
                    continue
                valid = []
                for messages in batch.values():
                    for msg in messages:
                        try:
                            valid.append(
                                Event.model_validate_json(msg.value).model_dump(
                                    mode="json"
                                )
                            )
                        except ValueError:
                            INVALID.inc()
                store.save(valid)
                client.commit()
        except Exception:
            logger.exception(
                "Ingestion paused. Rejoining from the last committed offset"
            )
            stop.wait(2)
        finally:
            ALIVE.set(0)
            if client:
                client.close()


@asynccontextmanager
async def lifespan(app):
    store.initialize()
    app.state.kafka = KafkaProducer(
        bootstrap_servers=BROKER, retries=4, acks="all", max_block_ms=12000
    )
    stop = threading.Event()
    thread = threading.Thread(target=consume, args=(stop,), daemon=True)
    thread.start()
    try:
        params = StdioServerParameters(
            command=sys.executable,
            args=["tools_server.py"],
            env={
                k: os.environ[k]
                for k in ("DATABASE_URL", "SEARCH_URL")
                if k in os.environ
            },
        )
        async with stdio_client(params) as streams, ClientSession(*streams) as session:
            await session.initialize()
            app.state.agent = graph(session)
            yield
    finally:
        stop.set()
        thread.join(timeout=4)
        app.state.kafka.close(timeout=5)


app = FastAPI(title="Casebook", lifespan=lifespan)


def publish(events):
    if not 1 <= len(events) <= 500:
        raise HTTPException(422, "Submit between 1 and 500 signals")
    pending = [
        app.state.kafka.send(
            TOPIC, key=e.service.encode(), value=e.model_dump_json().encode()
        )
        for e in events
    ]
    for ack, event in zip(pending, events):
        ack.get(timeout=15)
        INGESTED.labels(event.kind).inc()
    return {"accepted": len(events)}


@app.post("/api/events", status_code=202)
def ingest(events: list[Event]):
    return publish(events)


@app.post("/v1/{signal}")
async def collect(signal: str, request: Request):
    if signal not in ("logs", "metrics"):
        raise HTTPException(404)
    if (
        request.headers.get("content-type", "").split(";")[0]
        != "application/x-protobuf"
    ):
        raise HTTPException(415, "Send uncompressed OTLP/HTTP protobuf")
    try:
        batch = list(otlp(await request.body(), signal == "logs"))
    except (DecodeError, ValueError, TypeError, OverflowError) as exc:
        raise HTTPException(422, "Invalid OTLP payload") from exc
    if batch:
        await run_in_threadpool(publish, batch)
    return Response(content=b"", media_type="application/x-protobuf")


@app.post("/api/simulate/{fault}")
def simulate(fault: str):
    if fault not in FAULTS:
        raise HTTPException(404, "Unknown fault")
    events = inject(fault)
    publish(events)
    return {"service": events[0].service, "errors": 2 if fault == "quiet" else 16}


@app.get("/api/services")
def services():
    return store.services()


@app.get("/api/investigate/{service}")
async def investigate(service: str):
    try:
        result = await asyncio.wait_for(
            app.state.agent.ainvoke({"service": service}), timeout=65
        )
    except (RuntimeError, TimeoutError) as exc:
        raise HTTPException(503, "Diagnostic tools unavailable") from exc
    result["manuals"] = [BY_ID[key] for key in result["books"]]
    return result


@app.get("/metrics")
def metrics():
    return Response(content=generate_latest(), media_type="text/plain; version=0.0.4")


@app.get("/health")
def health():
    return {"status": "ready"}


app.mount("/", StaticFiles(directory="static", html=True, check_dir=False), name="web")
