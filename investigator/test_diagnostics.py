import unittest
from datetime import timedelta
from unittest.mock import Mock, AsyncMock
import json

from agent import graph
from diagnostics import BY_ID, diagnose, fuse
from events import (
    Event,
    inject,
    now,
    FAULTS,
    otlp,
    ExportLogsServiceRequest,
    ExportMetricsServiceRequest,
)
from store import summarize


def sample(name):
    events = sorted(inject(name), key=lambda e: e.timestamp, reverse=True)
    return summarize(
        [
            dict(
                payload=e.model_dump(mode="json"),
                age=(now() - e.timestamp).total_seconds(),
            )
            for e in events
        ]
    )


class Diagnostics(unittest.TestCase):
    def test_controlled_faults(self):
        for name in FAULTS:
            with self.subTest(name):
                snap = sample(name)
                cause, refs, _ = diagnose(snap, BY_ID)
                self.assertEqual(cause, name)
                self.assertEqual(snap["baseline"], 1)
                if name in BY_ID:
                    self.assertEqual(len(refs), 2)
                    self.assertIn(refs[0], snap["errors"])

    def test_relative_threshold(self):
        rows = [
            {"age": age, "payload": {"kind": "log", "level": "ERROR"}}
            for age in [20] * 7 + [700] * 18
        ]
        self.assertFalse(summarize(rows)["spike"])
        self.assertTrue(summarize(rows[:7])["spike"])

    def test_retrieval_guard(self):
        self.assertEqual(diagnose(sample("memory"), ["upstream"])[0], "unknown")
        self.assertEqual(fuse(["b", "a"], ["c", "a"])[0], "a")

    def test_metrics_validation(self):
        with self.assertRaises(ValueError):
            Event(service="api", kind="metric", metric="heap")

    def test_protobuf(self):
        logs = ExportLogsServiceRequest()
        record = logs.resource_logs.add().scope_logs.add().log_records.add()
        record.body.string_value = "gateway failure"
        record.severity_number = 17
        self.assertEqual(next(otlp(logs.SerializeToString(), True)).level, "ERROR")
        metrics = ExportMetricsServiceRequest()
        metric = metrics.resource_metrics.add().scope_metrics.add().metrics.add()
        metric.name = "memory_pct"
        metric.gauge.data_points.add().as_double = 89
        self.assertEqual(next(otlp(metrics.SerializeToString(), False)).value, 89)

    def test_deployment_after_onset(self):
        events = [
            Event(service="a", kind="deploy", message="late"),
            Event(
                service="a",
                level="ERROR",
                message="boom",
                timestamp=now() - timedelta(minutes=1),
            ),
        ]
        self.assertIsNone(
            summarize(
                [
                    dict(payload=e.model_dump(mode="json"), age=i * 60)
                    for i, e in enumerate(events)
                ]
            )["deployment"]
        )


class Workflow(unittest.IsolatedAsyncioTestCase):
    async def test_grounded_report(self):
        snap = sample("pool")
        session = Mock()
        session.call_tool = AsyncMock(
            side_effect=[
                Mock(isError=False, content=[Mock(text=json.dumps(value))])
                for value in [snap, ["pool", "memory"]]
            ]
        )
        result = await graph(session).ainvoke({"service": "checkout"})
        self.assertIn(snap["deployment"]["id"], result["report"])
        self.assertIn(result["citations"][0]["id"], result["report"])
        self.assertEqual(session.call_tool.await_count, 2)
