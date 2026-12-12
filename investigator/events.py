from datetime import datetime, timezone, timedelta
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, Field, AwareDatetime, model_validator
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
)
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (
    ExportMetricsServiceRequest,
)


def now():
    return datetime.now(timezone.utc)


class Event(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid4()), min_length=1, max_length=100)
    timestamp: AwareDatetime = Field(default_factory=now)
    service: str = Field(pattern=r"^[a-zA-Z0-9._-]{1,80}$")
    kind: Literal["log", "metric", "deploy"] = "log"
    level: Literal["INFO", "WARN", "ERROR", "FATAL", "DEBUG"] = "INFO"
    message: str = Field(default="", max_length=2000)
    metric: str = Field(default="", max_length=100)
    value: float | None = Field(default=None, allow_inf_nan=False)
    trace_id: str = Field(default="", max_length=100)

    @model_validator(mode="after")
    def validate_event(self):
        self.timestamp = self.timestamp.astimezone(timezone.utc)
        if self.kind == "metric" and (not self.metric or self.value is None):
            raise ValueError("Metric name and numeric value required")
        if self.kind != "metric" and not self.message:
            raise ValueError("Message required")
        return self


def otlp(body, logs):
    message = ExportLogsServiceRequest() if logs else ExportMetricsServiceRequest()
    message.ParseFromString(body)
    for group in message.resource_logs if logs else message.resource_metrics:
        service = next(
            (
                a.value.string_value
                for a in group.resource.attributes
                if a.key == "service.name"
            ),
            "unknown",
        )
        for scope in group.scope_logs if logs else group.scope_metrics:
            if logs:
                for r in scope.log_records:
                    yield Event(
                        service=service,
                        timestamp=instant(r.time_unix_nano),
                        message=r.body.string_value or str(r.body),
                        level="ERROR"
                        if r.severity_number >= 17
                        or r.severity_text.upper() in ("ERROR", "FATAL")
                        else "INFO",
                        trace_id=r.trace_id.hex(),
                    )
            else:
                for m in scope.metrics:
                    if m.HasField("gauge"):
                        for point in m.gauge.data_points:
                            yield Event(
                                service=service,
                                kind="metric",
                                metric=m.name,
                                timestamp=instant(point.time_unix_nano),
                                value=getattr(point, point.WhichOneof("value")),
                            )


def instant(ns):
    return datetime.fromtimestamp(ns / 1e9, timezone.utc) if ns else now()


# Held out from the training phrases. The service name contains no cause label.
FAULTS = {
    "pool": (
        "Timed out borrowing database connection from HikariPool",
        "pool_used_pct",
        99,
    ),
    "memory": ("Worker killed after heap memory allocation failed", "memory_pct", 97),
    "upstream": (
        "Gateway read deadline exceeded calling upstream API",
        "upstream_ms",
        3200,
    ),
    "settlement": (
        "Processor statement net amount differs from settlement",
        "exception_count",
        6,
    ),
    "unknown": ("Unclassified protocol zeta", "samples", 12),
    "quiet": ("Gateway deadline exceeded", "upstream_ms", 110),
}


def inject(fault):
    text, metric, value = FAULTS[fault]
    service = "checkout-" + uuid4().hex[:6]
    at = now()
    events = [
        Event(
            service=service,
            kind="deploy",
            message="checkout v2.8.1",
            timestamp=at - timedelta(minutes=6),
        ),
        Event(service=service, kind="metric", metric=metric, value=value),
    ]
    for i in range(6):
        events.append(
            Event(
                service=service,
                level="ERROR",
                message="Periodic retry",
                timestamp=at - timedelta(minutes=7 + 5 * i),
            )
        )
    for i in range(2 if fault == "quiet" else 16):
        events.append(
            Event(
                service=service,
                level="ERROR",
                message=text,
                timestamp=at - timedelta(seconds=3 + 7 * i),
                trace_id=uuid4().hex,
            )
        )
    return events
