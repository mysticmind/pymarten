"""OpenTelemetry gets the same from PyMarten as from .NET Marten."""

from collections import Counter
from collections.abc import Iterable, Mapping
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    DEFAULT_TENANT,
    AutoCreate,
    DocumentStore,
    ProjectionLifecycle,
    StoreOptions,
    TelemetryOptions,
    TenancyStyle,
    TrackLevel,
    applies,
)
from tests.compat.bridge import DotnetMarten
from tests.compat.test_inline_projections import OrderShipped
from tests.compat.test_slice_index import Fleet, FleetProjection
from tests.database import MartenDatabases
from tests.telemetry import Collected

NEW = "1a 2a 1x 2b"


class Carrier(BaseModel):
    id: str
    version: int = 0
    shipments: int = 0


class Order(BaseModel):
    id: UUID

    @applies
    def on_shipped(self, event: OrderShipped) -> None:
        pass


type Tags = tuple[tuple[str, str], ...]


def freeze(tags: Mapping[str, object]) -> Tags:
    """Tags that can be compared. Each side has a database of its own."""
    return tuple(
        sorted((name, _own(str(value)) if name == "database.uri" else str(value)) for name, value in tags.items())
    )


def _own(uri: str) -> str:
    [scheme, _, host, _, schema] = uri.split("/")
    return f"{scheme}//{host}/x/{schema}"


def details(events: Iterable[tuple[str, Mapping[str, object]]]) -> Counter[tuple[str, Tags]]:
    """What was saved. How many commands that took is different."""
    return Counter((name, freeze(tags)) for name, tags in events if not name.endswith(".started"))


async def test_both_sides_report_the_same(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    telemetry: Collected,
    tenancy: str | None,
) -> None:
    options = StoreOptions(
        tenancy=TenancyStyle.CONJOINED if tenancy else TenancyStyle.SINGLE,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        telemetry=TelemetryOptions(track_connections=TrackLevel.VERBOSE),
    )
    theirs = dotnet_marten(
        "telemetry",
        marten_databases.new(options),
        options,
        tenant=tenancy,
        stream=(stream := uuid4()),
        taken=NEW,
        broken=True,
        timeoutSeconds=20,
    )

    async with DocumentStore(marten_databases.new(options), options) as store:
        store.projections.add(projection := FleetProjection(), ProjectionLifecycle.ASYNC)
        store.documents.register(Carrier)
        async with store.lightweight_session(tenant=tenancy) as session:
            session.events.append(stream, OrderShipped(carrier="12"))
            await session.save_changes()
        daemon = store.projection_daemon()
        await daemon.catch_up()
        telemetry.measured()
        telemetry.exporter.clear()
        async with store.lightweight_session(tenant=tenancy) as session:
            session.events.append(stream, *[OrderShipped(carrier=name) for name in NEW.split()])
            session.store(Carrier(id="stored"))
            session.insert(Carrier(id="inserted"))
            session.delete(Carrier, "deleted")
            await session.save_changes()
            await session.events.fetch_for_writing(Order, stream)
        await daemon.catch_up()
        projection.broken = False
        await daemon.replay_parked_identity(Fleet, 1, tenant=tenancy or DEFAULT_TENANT)

    # What the session did
    mine = next(span for span in telemetry.spans if span.name == "marten.connection")
    their = next(span for span in theirs["spans"] if span["name"] == "marten.connection")
    assert freeze(mine.attributes or {}) == freeze(their["tags"])
    own = details((event.name, event.attributes or {}) for event in mine.events)
    assert own == details((event["name"], event["tags"]) for event in their["events"])
    assert len(own) == 4

    # What the daemon did. .NET replays in a page without events, and reports that too.
    pages = [(name(span.name), freeze(span.attributes or {})) for span in telemetry.spans if ".page." in span.name]
    expected = [(name(span["name"]), freeze(span["tags"])) for span in theirs["spans"] if ".page." in span["name"]]
    assert sorted(pages) == sorted(page for page in expected if ("page.size", "0") not in page[1])
    assert len(pages) == 3
    [poll, *_] = [span.attributes for span in telemetry.spans if span.name == "marten.daemon.highwatermark"]
    polls = {freeze(span["tags"]) for span in theirs["spans"] if span["name"] == "marten.daemon.highwatermark"}
    assert freeze(poll or {}) in polls

    # What was measured
    found = Counter[tuple[str, str, Tags]]()
    for each in telemetry.measured():
        found[each.name, each.unit, freeze(each.tags)] += int(each.value)
    wanted = Counter[tuple[str, str, Tags]]()
    for measured in theirs["measured"]:
        wanted[name(measured["name"]), measured["unit"] or "", freeze(measured["tags"])] += int(measured["value"])
    # Both keep these for as long as the process runs, so projections of earlier tests can be among them.
    for counted in found, wanted:
        for key in [key for key in counted if key[0].endswith(".parked.current") and ".my_fleets." not in key[0]]:
            del counted[key]
    gap = next(key for key in wanted if key[0].endswith(".gap"))
    wanted[gap] = 0  # .NET measures it before the page too, and we afterwards.
    assert dict(found) == dict(wanted)
    assert len(found) == 7


def name(theirs: str) -> str:
    """OpenTelemetry for Python has no metrics with spaces in their names."""
    return theirs.replace(" ", "_")


@pytest.fixture(params=[None, "blue"])
def tenancy(request: pytest.FixtureRequest) -> str | None:
    tenant: str | None = request.param
    return tenant
