"""Traces and metrics for OpenTelemetry, with the names that .NET Marten uses.

They go nowhere, and cost next to nothing, unless the application sets up the OpenTelemetry SDK.
"""

import re
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum, auto
from functools import cache
from typing import TYPE_CHECKING, Any

from opentelemetry import metrics, trace
from opentelemetry.metrics import CallbackOptions, Observation
from opentelemetry.trace import INVALID_SPAN, Span, SpanContext, TraceFlags
from psycopg.conninfo import conninfo_to_dict

if TYPE_CHECKING:
    from pymarten.events.model import Event

SOURCE = "Marten"
_EVENT_TYPE, _TENANT, _DATABASE = "event.type", "tenant.id", "database.uri"
_NOT_IN_NAMES = re.compile(r"[^-_./a-zA-Z0-9]")

_tracer = trace.get_tracer(SOURCE)
_meter = metrics.get_meter(SOURCE)


class TrackLevel(Enum):
    NONE = auto()
    NORMAL = auto()
    """A span for each session, with an event for each time that it uses a connection, and with errors."""
    VERBOSE = auto()
    """Also an event for each document and event that the session has saved."""


@dataclass(frozen=True, slots=True, kw_only=True)
class TelemetryOptions:
    """What sessions report to OpenTelemetry. The async daemon always reports."""

    track_connections: TrackLevel = TrackLevel.NONE
    event_counters: bool = True
    """Count the events that are appended, as `marten.event.append`."""
    fetch_for_writing_metrics: bool = True
    """Measure how many events `fetch_for_writing` has to apply, as `marten.fetch_for_writing.events_replayed`."""


@cache
def _counter(name: str, unit: str = "") -> metrics.Counter:
    return _meter.create_counter(name, unit)


@cache
def _histogram(name: str, unit: str = "") -> metrics.Histogram:
    return _meter.create_histogram(name, unit)


def database_uri(conninfo: str, schema: str) -> str:
    """The name of a database in traces and metrics, without its port or anything secret, as in .NET."""
    settings = conninfo_to_dict(conninfo)
    return f"postgresql://{settings.get('host') or 'localhost'}/{settings.get('dbname', '')}/{schema}".lower()


def ambient_ids() -> tuple[str | None, str | None]:
    """The correlation and causation id for now: the trace, and the span that the current one is part of."""
    span = trace.get_current_span()
    context = span.get_span_context()
    if not context.is_valid:
        return None, None
    # Only the SDK knows the parent of a span.
    parent: SpanContext | None = getattr(span, "parent", None)
    causation = None
    if parent is not None and parent.is_valid:
        ids = trace.format_trace_id(parent.trace_id), trace.format_span_id(parent.span_id)
        causation = f"00-{ids[0]}-{ids[1]}-{parent.trace_flags & TraceFlags.SAMPLED:02x}"
    return trace.format_trace_id(context.trace_id), causation


def count_events(events: Sequence[Event[Any]]) -> None:
    for (name, tenant), count in Counter((event.type_name, event.tenant_id) for event in events).items():
        _counter("marten.event.append", "events").add(count, {_EVENT_TYPE: name, _TENANT: tenant})


def measure_fetch(aggregate_type: type, lifecycle: str, events: int) -> None:
    tags = {"aggregate.type": aggregate_type.__name__, "fetch.plan": lifecycle}
    _histogram("marten.fetch_for_writing.events_replayed", "events").record(events, tags)


class SessionSpan:
    """The span of a session, which starts and ends with it."""

    def __init__(self, level: TrackLevel, tenant: str) -> None:
        self._verbose = level is TrackLevel.VERBOSE
        self._span: Span = INVALID_SPAN
        if level is not TrackLevel.NONE:
            self._span = _tracer.start_span("marten.connection", attributes={_TENANT: tenant})

    def add(self, name: str, **tags: str) -> None:
        self._span.add_event(name, tags)

    @property
    def wants_details(self) -> bool:
        return self._verbose and self._span.is_recording()

    def fail(self, error: BaseException) -> None:
        self._span.record_exception(error)

    def end(self) -> None:
        self._span.end()


@dataclass(slots=True)
class ShardTelemetry:
    """What the async daemon reports about one projection or subscription."""

    name: str
    database: str
    shard_key: str = "All"
    parked: int | None = field(default=None, init=False)

    @property
    def _prefix(self) -> str:
        return f"marten.{self.name.lower()}.{self.shard_key.lower()}"

    @property
    def _tags(self) -> dict[str, str]:
        return {_DATABASE: self.database}

    @contextmanager
    def span(self, part: str, **tags: int) -> Iterator[Span]:
        named = {name.replace("_", "."): value for name, value in tags.items()}
        with _tracer.start_as_current_span(f"{self._prefix}.page.{part}", attributes={**self._tags, **named}) as span:
            yield span

    def count(self, what: str, number: int, unit: str = "", **tags: str) -> None:
        if number:
            _counter(self._metric(what), unit).add(number, {**self._tags, **tags})

    def measure_gap(self, gap: int) -> None:
        _histogram(self._metric("gap")).record(gap, self._tags)

    def note_parked(self, number: int) -> None:
        """Tell how many documents are parked now, from the first time that there are any."""
        if self.parked is None:
            if not number:
                return
            _parked_gauge(self._metric("parked.current"))
        self.parked = number
        _PARKED[self._metric("parked.current")][self.database] = number

    def _metric(self, name: str) -> str:
        # Unlike .NET, OpenTelemetry for Python refuses names with spaces, for example.
        return _NOT_IN_NAMES.sub("_", f"{self._prefix}.{name}")


_PARKED: dict[str, dict[str, int]] = {}


@cache
def _parked_gauge(name: str) -> metrics.ObservableGauge:
    numbers = _PARKED.setdefault(name, {})

    def observe(_: CallbackOptions) -> list[Observation]:
        return [Observation(number, {_DATABASE: database}) for database, number in numbers.items()]

    return _meter.create_observable_gauge(name, [observe], "identities")


@contextmanager
def high_water_span(database: str) -> Iterator[Span]:
    with _tracer.start_as_current_span("marten.daemon.highwatermark", attributes={_DATABASE: database}) as span:
        yield span


def note_late_event(event_type: str, tenant: str, reason: str) -> None:
    """Count an event that was committed where the high water mark had already passed."""
    attributes = {"event.type": event_type, "tenant.id": tenant, "skip.reason": reason}
    _counter("marten.daemon.late_events", "events").add(1, attributes)


def note_high_water(status: str, sequence: int, mark: int, skipped_from: int | None = None) -> None:
    tags: Mapping[str, str | int] = {"sequence": sequence, "status": status, "current.mark": mark}
    span = trace.get_current_span()
    span.set_attributes(tags)
    if skipped_from is not None:
        span.set_attributes({"skipped": "true", "last.mark": skipped_from})
        _counter("marten.daemon.skipping").add(1)
