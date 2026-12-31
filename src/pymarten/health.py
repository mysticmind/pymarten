"""Health checks for the async daemon, such as for the endpoint that Kubernetes asks.

Create them once for each store, and keep them, because they remember what they have seen::

    checks = [ProjectionLagCheck(store, max_event_lag=500), HighWaterCheck(store), ParkedIdentitiesCheck(store)]


    @app.get("/health")
    async def health() -> Response:
        reports = [await check() for check in checks]
        healthy = all(report.status is not HealthStatus.UNHEALTHY for report in reports)
        return JSONResponse([report.description for report in reports], status_code=200 if healthy else 503)

The daemon can run in any process, and can be one of .NET, because they read what daemons note in the database.
"""

from abc import ABC, abstractmethod
from collections.abc import Callable, Hashable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import Enum
from itertools import groupby, product
from typing import TYPE_CHECKING, override

from pymarten.events.high_water import HIGH_WATER_MARK
from pymarten.events.shards import shard_names
from pymarten.events.subscriptions import Subscription

if TYPE_CHECKING:
    from pymarten.store import DocumentStore

type Clock = Callable[[], datetime]

_LISTED = 5
"""How many parked documents of each projection are named."""


class HealthStatus(Enum):
    HEALTHY = "Healthy"
    DEGRADED = "Degraded"
    """Somebody should look at it, but a restart would not help."""
    UNHEALTHY = "Unhealthy"


@dataclass(frozen=True, slots=True)
class HealthReport:
    status: HealthStatus
    description: str
    error: Exception | None = None
    """Why the check itself has failed. That is unhealthy."""
    details: Mapping[str, Sequence[str]] = field(default_factory=dict)


def _now() -> datetime:
    return datetime.now(UTC)


class HealthCheck(ABC):
    """Call it to find out how things are. It never raises an error."""

    async def __call__(self) -> HealthReport:
        try:
            return await self._check()
        except Exception as error:
            return HealthReport(HealthStatus.UNHEALTHY, f"{type(error).__name__}: {error}", error)

    @abstractmethod
    async def _check(self) -> HealthReport: ...


async def partitions_of(store: DocumentStore) -> list[str | None]:
    """The tenants that have a high water mark of their own, or only `None`, which stands for the whole store."""
    return [*await store.fetch_tenants()] if store.options.partition_events_by_tenant else [None]


class _Stopwatch:
    """Tells for how long something has been at the same place, as far as it was looked at."""

    def __init__(self, clock: Clock) -> None:
        self._clock = clock
        self._seen: dict[Hashable, tuple[int, datetime]] = {}

    def stuck_for(self, name: Hashable, place: int) -> timedelta:
        now = self._clock()
        seen = self._seen.get(name)
        if seen is None or seen[0] != place:
            self._seen[name] = seen = (place, now)
        return now - seen[1]

    def reset(self, name: Hashable) -> None:
        self._seen.pop(name, None)


class ProjectionLagCheck(HealthCheck):
    """Whether every async projection of the store keeps up with the high water mark.

    One is late if it is `max_event_lag` events behind, or more. With `max_same_lag_time`, that only counts once it has
    not moved for so long. Subscriptions are not checked. If the mark itself is stuck, this does not notice, but
    `HighWaterCheck` does.
    """

    def __init__(
        self,
        store: DocumentStore,
        *,
        max_event_lag: int = 100,
        max_same_lag_time: timedelta | None = None,
        clock: Clock = _now,
    ) -> None:
        self._store, self._max_event_lag, self._max_same_lag_time = store, max_event_lag, max_same_lag_time
        self._stopwatch = _Stopwatch(clock)

    @override
    async def _check(self) -> HealthReport:
        progress = {row.name: row.sequence for row in await self._store.projection_progress()}
        marks = {
            tenant: progress[name]
            for tenant in await partitions_of(self._store)
            for name in [HIGH_WATER_MARK if tenant is None else f"{HIGH_WATER_MARK}:{tenant}"]
            if name in progress
        }
        if not marks:
            return HealthReport(HealthStatus.HEALTHY, "no daemon has run yet")
        late = []
        projections = [each for each in self._store.projections.asynchronous if not isinstance(each, Subscription)]
        shards = [
            (name, mark)
            for projection, (tenant, mark) in product(projections, marks.items())
            for name in shard_names(projection, tenant)
        ]
        for name, mark in shards:
            sequence = progress.get(name, 0)
            if sequence > mark - self._max_event_lag:
                self._stopwatch.reset(name)
            elif (
                self._max_same_lag_time is None or self._stopwatch.stuck_for(name, sequence) >= self._max_same_lag_time
            ):
                late.append(name)
        if not late:
            return HealthReport(HealthStatus.HEALTHY, "all projections keep up")
        still = "" if self._max_same_lag_time is None else f", and have not moved for {self._max_same_lag_time}"
        return HealthReport(
            HealthStatus.UNHEALTHY,
            f"these projections are {self._max_event_lag} events behind or more{still}: {', '.join(late)}",
            details={"late": late},
        )


class HighWaterCheck(HealthCheck):
    """Whether a daemon still looks for new events, if any projection or subscription needs one.

    It does not if the mark has been at the same place for `stale_after`, although there are events after it. For a
    while that is normal, because the daemon waits for events that are still being saved. A distance of up to
    `minimum_gap` never counts.
    """

    def __init__(
        self,
        store: DocumentStore,
        *,
        stale_after: timedelta = timedelta(seconds=30),
        minimum_gap: int = 1,
        clock: Clock = _now,
    ) -> None:
        self._store, self._stale_after, self._minimum_gap = store, stale_after, minimum_gap
        self._stopwatch = _Stopwatch(clock)

    @override
    async def _check(self) -> HealthReport:
        if not self._store.projections.asynchronous:
            return HealthReport(HealthStatus.HEALTHY, "nothing here needs a daemon")
        stuck = []
        for tenant in await partitions_of(self._store):
            seen = await self._store.preview_high_water_advance(tenant=tenant)
            is_behind = seen.ceiling - seen.mark > self._minimum_gap
            if is_behind and self._stopwatch.stuck_for(tenant, seen.mark) >= self._stale_after:
                whose = "" if tenant is None else f" of tenant {tenant}"
                stuck.append(
                    f"the high water mark{whose} has been at {seen.mark} for {self._stale_after} or longer, but there"
                    f" are events up to {seen.ceiling}"
                )
        if stuck:
            return HealthReport(HealthStatus.UNHEALTHY, f"{'; '.join(stuck)}; is there a daemon?")
        return HealthReport(HealthStatus.HEALTHY, "the high water mark keeps up")


class ParkedIdentitiesCheck(HealthCheck):
    """Whether documents are parked, which is degraded, or a projection has stopped because there are too many."""

    def __init__(self, store: DocumentStore) -> None:
        self._store = store

    @override
    async def _check(self) -> HealthReport:
        full = [
            row.name
            for row in await self._store.projection_progress()
            if row.failure is not None and row.failure.category == "ParkedLimitReached"
        ]
        if full:
            return HealthReport(
                HealthStatus.UNHEALTHY,
                f"these projections wait, because they have parked too many documents: {', '.join(full)}; replay or"
                " discard those once the projection is repaired",
                details={"waiting": full},
            )
        parked = await self._store.projection_daemon().parked_identities()
        if not parked:
            return HealthReport(HealthStatus.HEALTHY, "no documents are parked")
        details, listed = {}, []
        ordered = sorted(parked, key=lambda each: each.projection_name)
        for name, group in groupby(ordered, lambda each: each.projection_name):
            identities = [str(each.identity) for each in group]
            details[name] = identities[:_LISTED]
            more = f" and {len(identities) - _LISTED} more" if len(identities) > _LISTED else ""
            listed.append(f"{name}: {', '.join(details[name])}{more}")
        count = "1 document is" if len(parked) == 1 else f"{len(parked)} documents are"
        return HealthReport(HealthStatus.DEGRADED, f"{count} parked: {'; '.join(listed)}", details=details)
