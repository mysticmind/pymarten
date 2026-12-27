"""Collects what is reported to OpenTelemetry."""

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from functools import cache

import pytest
from opentelemetry import metrics, trace
from opentelemetry.sdk.metrics import Counter, Histogram, MeterProvider, ObservableGauge
from opentelemetry.sdk.metrics.export import (
    AggregationTemporality,
    HistogramDataPoint,
    InMemoryMetricReader,
    NumberDataPoint,
)
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter


@dataclass(frozen=True)
class Measured:
    name: str
    unit: str
    value: float
    """For a histogram, the sum."""
    tags: dict[str, object]


@dataclass(frozen=True)
class Collected:
    """What was reported since the test began."""

    exporter: InMemorySpanExporter
    reader: InMemoryMetricReader

    @property
    def spans(self) -> Sequence[ReadableSpan]:
        return self.exporter.get_finished_spans()

    def measured(self) -> list[Measured]:
        """What was measured since this was last asked."""
        data = self.reader.get_metrics_data()
        found = []
        for metric in data.resource_metrics[0].scope_metrics[0].metrics if data and data.resource_metrics else ():
            for point in metric.data.data_points:
                assert isinstance(point, HistogramDataPoint | NumberDataPoint)
                value = point.sum if isinstance(point, HistogramDataPoint) else point.value
                found.append(Measured(metric.name, metric.unit or "", value, dict(point.attributes or {})))
        return found


@cache
def _collect() -> Collected:
    # These can only be set once for each process.
    exporter = InMemorySpanExporter()
    tracing = TracerProvider()
    tracing.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(tracing)
    delta = dict.fromkeys((Counter, Histogram, ObservableGauge), AggregationTemporality.DELTA)
    reader = InMemoryMetricReader(preferred_temporality=delta)  # type: ignore[arg-type]
    metrics.set_meter_provider(MeterProvider([reader]))
    return Collected(exporter, reader)


@pytest.fixture
def telemetry() -> Iterator[Collected]:
    collected = _collect()
    collected.measured()
    collected.exporter.clear()
    yield collected
    collected.exporter.clear()
