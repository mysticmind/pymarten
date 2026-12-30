"""A projection that changes without a new version is noticed."""

import asyncio
import json
import logging
import sys
from collections.abc import Callable
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from types import ModuleType
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel
from sqlalchemy import Column, Integer, MetaData, Table, Uuid

from pymarten import (
    AutoCreate,
    ChangeNeeds,
    DefinitionTracking,
    DocumentStore,
    Event,
    EventProjection,
    FlatTableProjection,
    MultiStreamProjection,
    ProjectionDefinitionChangedError,
    ProjectionLifecycle,
    RebuildStrategy,
    SnapshotLifecycle,
    StoreOptions,
    projects,
)
from pymarten.cli import run as run_command
from pymarten.events.base import Projection
from pymarten.events.definitions import (
    ProjectionDefinition,
    as_dict,
    compare,
    define,
    definition_from,
    read_lock,
    settle,
    write_lock,
)
from tests.database import MartenDatabases

ASYNC, INLINE = ProjectionLifecycle.ASYNC, ProjectionLifecycle.INLINE
WARN, REFUSE, RECORD = DefinitionTracking.WARN, DefinitionTracking.REFUSE, DefinitionTracking.RECORD


class Started(BaseModel):
    name: str


class Moved(BaseModel):
    miles: int


class Ended(BaseModel):
    pass


SOURCE = """
from uuid import UUID
from pydantic import BaseModel
from pymarten import SingleStreamProjection, applies
from tests.integration.test_projection_definitions import Ended, Moved, Started

class Trip(BaseModel):
    id: UUID
    name: str = ""
    miles: int = 0
    ended: bool = False

class Trips(SingleStreamProjection[Trip]):
    def create(self, event: Started) -> Trip:
        return Trip(id=UUID(int=0), name=event.name)

    @applies
    def moved(self, event: Moved, trip: Trip) -> None:
        trip.miles += event.miles
"""
ENDS = """
    @applies
    def finished(self, event: Ended, trip: Trip) -> None:
        trip.ended = True
"""

type Build = Callable[[str], Projection]


@pytest.fixture
def build(tmp_path: Path) -> Build:
    """Makes a projection from its code, as another version of an application would have it."""

    def build(code: str) -> Projection:
        path = tmp_path / f"trips_{uuid4().hex}.py"
        path.write_text(code)
        module = ModuleType("shop_trips")
        module.__file__ = str(path)

        sys.modules["shop_trips"] = module
        exec(compile(code, str(path), "exec"), module.__dict__)  # noqa: S102
        projection: Projection = module.Trips()
        projection_definition(projection)  # reads the code while this is the module
        return projection

    return build


def projection_definition(projection: Projection, lifecycle: ProjectionLifecycle = ASYNC) -> ProjectionDefinition:
    store = DocumentStore("", StoreOptions())
    store.projections.add(projection, lifecycle)
    [(_, runnable)] = store.projections.stored
    return define(runnable, lifecycle)


def needs(build: Build, before: str, after: str) -> ChangeNeeds:
    return compare(projection_definition(build(before)), projection_definition(build(after))).needs


# Comparing


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        ("        trip.miles += event.miles", "        # faster\n        trip.miles   +=   event.miles", None),
        ("        trip.miles += event.miles", '        """Adds them."""\n        trip.miles += event.miles', None),
        ("trip.miles += event.miles", "trip.miles += 2 * event.miles", ChangeNeeds.REBUILD),
        ("miles: int = 0", "miles: int = 1", None),  # the model has no methods that handle events
        ("miles: int = 0", "miles: float = 0", ChangeNeeds.NEW_VERSION),
        ("    ended: bool = False\n", "", ChangeNeeds.REBUILD),
        ("    ended: bool", "    driver: str = ''\n    ended: bool", ChangeNeeds.BACKFILL),
        ("trip.miles += event.miles\n", "trip.miles += event.miles\n" + ENDS, ChangeNeeds.REBUILD),
        ("event: Moved", "event: Ended", ChangeNeeds.NEW_VERSION),
        ("(SingleStreamProjection[Trip]):", "(SingleStreamProjection[Trip]):\n    batch_size = 7", None),
        ("(SingleStreamProjection[Trip]):", "(SingleStreamProjection[Trip]):\n    x = 7", ChangeNeeds.REBUILD),
        (
            "(SingleStreamProjection[Trip]):",
            "(SingleStreamProjection[Trip]):\n    stream_type = Trip",
            ChangeNeeds.NEW_VERSION,
        ),
    ],
)
def test_what_a_change_needs(build: Build, old: str, new: str, expected: ChangeNeeds | None) -> None:
    assert old in SOURCE
    before, after = projection_definition(build(SOURCE)), projection_definition(build(SOURCE.replace(old, new)))
    change = compare(before, after)
    assert change.is_same == (expected is None)
    assert change.needs is (expected or ChangeNeeds.NOTHING)


def test_a_new_field_with_its_handler_is_only_missing(build: Build) -> None:
    after = SOURCE.replace("    ended: bool", "    driver: str = ''\n    ended: bool")
    after = after.replace("name=event.name", "name=event.name, driver='Alice'")
    assert needs(build, SOURCE, after) is ChangeNeeds.BACKFILL


def test_a_new_event_depends_on_what_is_stored(build: Build) -> None:
    change = compare(projection_definition(build(SOURCE)), projection_definition(build(SOURCE + ENDS)))
    assert change.depends_on_events
    assert change.new_events == [f"{__name__}.Ended"]
    assert settle(change, has_events=False).needs is ChangeNeeds.NOTHING
    assert settle(change, has_events=True).needs is ChangeNeeds.REBUILD


def test_a_lock_file_keeps_everything(build: Build) -> None:
    definition = projection_definition(build(SOURCE))
    text = write_lock({"shop": [definition]})
    assert read_lock(text) == {"shop": [definition]}
    assert '"document.member:miles": "int"' in text
    with pytest.raises(ValueError, match="lock file"):
        read_lock("{}")


def test_code_that_is_not_there(build: Build) -> None:
    seen = projection_definition(build(SOURCE))
    components = {key: value for key, value in seen.components.items() if not key.startswith("code:")}
    unseen = replace(seen, components=components, scheme=0, code_notes=("the source of Trips is not available",))
    change = compare(unseen, seen)
    assert change.is_same
    assert "not compared" in str(change)


# Tracking


class Shop:
    """Runs one version of an application after the other with the same database."""

    def __init__(self, databases: MartenDatabases, build: Build, tracking: DefinitionTracking | None = WARN) -> None:
        self.options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, track_definitions=tracking)
        self.conninfo = databases.new(StoreOptions())
        self.build = build

    def store(self, code: str, lifecycle: ProjectionLifecycle = ASYNC, **changes: Any) -> DocumentStore:  # noqa: ANN401
        store = DocumentStore(self.conninfo, replace(self.options, **changes))
        store.projections.add(self.build(code), lifecycle)
        for kind in (Started, Moved, Ended):
            store.events.register(kind)
        return store

    async def run(self, code: str, *events: BaseModel, **changes: Any) -> bool:  # noqa: ANN401
        """Append these events and project them. Returns whether documents are a mix then."""
        async with self.store(code, **changes) as store:
            if events:
                await append(store, *events)
            await store.projection_daemon().catch_up()
            return await is_mixed(store)

    def rows(self, query: str) -> list[Any]:
        with psycopg.connect(self.conninfo) as connection:
            return connection.execute(query.encode()).fetchall()


async def append(store: DocumentStore, *events: BaseModel) -> UUID:
    stream = uuid4()
    async with store.lightweight_session() as session:
        session.events.append(stream, *events)
        await session.save_changes()
    return stream


async def is_mixed(store: DocumentStore) -> bool:
    [state] = await store.projection_definitions()
    assert (state.change is not None) == state.is_mixed
    return state.is_mixed


BOTH = (Started(name="Berlin"), Moved(miles=3), Ended())
OTHER = SOURCE.replace("+= event", "+= 2 * event")


@pytest.fixture
def shop(marten_databases: MartenDatabases, build: Build) -> Shop:
    return Shop(marten_databases, build)


@pytest.fixture
def said(caplog: pytest.LogCaptureFixture) -> Callable[[int], list[str]]:
    caplog.set_level(logging.INFO, "pymarten")

    def said(level: int) -> list[str]:
        found = [each.getMessage() for each in caplog.records if each.levelno == level and "Trip" in each.getMessage()]
        caplog.clear()
        return found

    return said


type Said = Callable[[int], list[str]]


@pytest.mark.baseline(
    "DaemonTests.tracking_projection_definitions.a_store_that_does_not_opt_in_gets_no_table_no_query_and_no_log_line"
)
async def test_nothing_happens_without_the_option(shop: Shop, said: Said) -> None:
    async with shop.store(SOURCE, track_definitions=None) as store:
        await append(store, *BOTH)
        await store.projection_daemon().catch_up()
        assert await store.projection_definitions() == []
        with pytest.raises(Exception, match="track_definitions"):
            await store.accept_projection_definition("Trip")
    assert not shop.rows("select from pg_tables where tablename = 'mt_projection_definitions'")
    assert not said(logging.WARNING)


@pytest.mark.baseline(
    "DaemonTests.tracking_projection_definitions.the_first_start_records_the_definition_as_clean",
    "DaemonTests.tracking_projection_definitions.an_unchanged_definition_writes_nothing_and_logs_nothing",
)
async def test_the_first_definition_is_clean(shop: Shop, said: Said) -> None:
    assert not await shop.run(SOURCE, *BOTH)
    assert len(said(logging.INFO)) == 1
    before = shop.rows("select * from mt_projection_definitions")
    assert not await shop.run(SOURCE)
    assert shop.rows("select * from mt_projection_definitions") == before
    assert said(logging.INFO) == said(logging.WARNING) == []


@pytest.mark.baseline(
    "DaemonTests.tracking_projection_definitions.a_changed_definition_stays_mixed_across_restarts_and_is_reported_at_every_start",
    "DaemonTests.tracking_projection_definitions.a_finished_rebuild_clears_the_mixed_state",
)
@pytest.mark.parametrize("strategy", list(RebuildStrategy))
async def test_a_change_is_said_until_a_rebuild(shop: Shop, said: Said, strategy: RebuildStrategy) -> None:
    head = "(SingleStreamProjection[Trip]):"
    extra = f"{head}\n    from pymarten import RebuildStrategy\n    rebuild_strategy = RebuildStrategy.{strategy.name}"
    before, after = SOURCE.replace(head, extra), (SOURCE + ENDS).replace(head, extra)
    await shop.run(before, *BOTH)
    assert await shop.run(after)
    [warning] = said(logging.WARNING)
    assert "has changed, but not its version" in warning
    assert "Ended" in warning
    assert "--accept Trip" in warning
    assert await shop.run(after)
    assert "neither rebuilt nor accepted" in said(logging.WARNING)[0]
    async with shop.store(after) as store:
        await store.projection_daemon().rebuild("Trip")
        assert not await is_mixed(store)
    said(logging.INFO)
    assert not await shop.run(after)
    assert said(logging.WARNING) == []


@pytest.mark.baseline(
    "DaemonTests.tracking_projection_definitions.accepting_the_change_clears_the_mixed_state_without_a_rebuild",
    "DaemonTests.tracking_projection_definitions.a_change_can_be_accepted_before_any_node_runs_the_new_build",
)
@pytest.mark.parametrize("ran", [False, True])
async def test_accepting(shop: Shop, said: Said, *, ran: bool) -> None:
    await shop.run(SOURCE, *BOTH)
    if ran:
        assert await shop.run(OTHER)
    async with shop.store(OTHER) as store:
        assert await store.accept_projection_definition("Trip")
        assert not await store.accept_projection_definition("Trip")
        assert not await is_mixed(store)
    said(logging.WARNING)
    assert not await shop.run(OTHER, track_definitions=REFUSE)
    assert said(logging.WARNING) == []


@pytest.mark.baseline(
    "DaemonTests.classifying_a_changed_projection_definition.an_added_event_type_needs_nothing_when_the_store_holds_no_events_of_it"
)
async def test_a_new_event_that_never_happened(shop: Shop, said: Said) -> None:
    await shop.run(SOURCE, Started(name="Paris"), Moved(miles=1))
    assert not await shop.run(SOURCE + ENDS)
    assert said(logging.WARNING) == []


@pytest.mark.baseline(
    "DaemonTests.tracking_projection_definitions.record_mode_stores_the_change_and_logs_it_at_information_level"
)
async def test_only_recording(shop: Shop, said: Said) -> None:
    await shop.run(SOURCE, *BOTH)
    said(logging.INFO)
    assert await shop.run(OTHER, track_definitions=RECORD)
    assert "has changed" in said(logging.INFO)[0]


@pytest.mark.baseline(
    "DaemonTests.tracking_projection_definitions.throw_mode_refuses_to_start_the_shard_until_the_change_is_accepted"
)
async def test_refusing(shop: Shop, said: Said) -> None:
    await shop.run(SOURCE, *BOTH)
    said(logging.WARNING)
    async with shop.store(OTHER, track_definitions=REFUSE) as store:
        await append(store, Started(name="London"))
        with pytest.raises(ProjectionDefinitionChangedError, match="--accept Trip"):
            await store.projection_daemon().catch_up()
        assert shop.rows("select count(*) from mt_doc_trip") == [(1,)]
        async with store.projection_daemon() as daemon:
            for _ in range(100):
                if daemon.failures:
                    break
                await asyncio.sleep(0.05)
            assert isinstance(daemon.failures["Trip"], ProjectionDefinitionChangedError)
            assert len(said(logging.WARNING)) == 1
            await store.accept_projection_definition("Trip")
            await store.wait_for_non_stale_projection_data(timedelta(seconds=20))
        assert shop.rows("select count(*) from mt_doc_trip") == [(2,)]


@pytest.mark.baseline(
    "DaemonTests.tracking_projection_definitions.an_old_node_whose_definition_was_superseded_logs_it_and_still_starts",
    "DaemonTests.tracking_projection_definitions.under_throw_a_superseded_node_still_starts",
)
@pytest.mark.parametrize("tracking", [WARN, REFUSE])
async def test_an_old_process_goes_on(shop: Shop, said: Said, tracking: DefinitionTracking) -> None:
    await shop.run(SOURCE, *BOTH)
    await shop.run(OTHER)
    before = shop.rows("select * from mt_projection_definitions")
    said(logging.WARNING)
    assert await shop.run(SOURCE, Started(name="Paris"), track_definitions=tracking)
    assert "already replaced" in said(logging.WARNING)[0]
    assert shop.rows("select * from mt_projection_definitions") == before
    assert shop.rows("select count(*) from mt_doc_trip") == [(2,)]


async def test_inline_projections(shop: Shop, said: Said) -> None:
    async with shop.store(SOURCE, INLINE) as store:
        await append(store, *BOTH)
    async with shop.store(OTHER, INLINE, track_definitions=REFUSE) as store:
        for _ in range(2):
            with pytest.raises(ProjectionDefinitionChangedError):
                await append(store, *BOTH)
        assert shop.rows("select count(*) from mt_streams") == [(1,)]
        await store.accept_projection_definition("Trip")
        await append(store, *BOTH)
        assert not await is_mixed(store)
    said(logging.WARNING)
    async with shop.store(SOURCE.replace("+=", "-="), INLINE) as store:
        await append(store, *BOTH)
        await append(store, *BOTH)
        assert await is_mixed(store)
    assert len(said(logging.WARNING)) == 1


@pytest.mark.baseline(
    "DaemonTests.tracking_projection_definitions.a_database_that_was_not_migrated_keeps_starting_its_shards"
)
async def test_a_schema_without_the_table(shop: Shop, caplog: pytest.LogCaptureFixture) -> None:
    async with shop.store(SOURCE, auto_create=AutoCreate.NONE, track_definitions=None) as store:
        await store.storage.apply_all_configured_changes_to_database()
        await append(store, *BOTH)
    async with shop.store(SOURCE, auto_create=AutoCreate.NONE, track_definitions=REFUSE) as store:
        await store.projection_daemon().catch_up()
        assert await store.projection_definitions() == []
        assert not await store.accept_projection_definition("Trip")
    assert caplog.text.count("mt_projection_definitions") == 1


async def test_a_rebuild_that_goes_on_with_other_code(shop: Shop) -> None:
    """Some of its documents are from before, so they are still a mix."""
    head = "(SingleStreamProjection[Trip]):"
    extra = f"{head}\n    from pymarten import RebuildStrategy\n    rebuild_strategy = RebuildStrategy.BY_IDENTITY"
    before = SOURCE.replace(head, f"{extra}\n    rebuild_page_size = 1")
    await shop.run(before, *BOTH)
    async with shop.store(before) as store:
        await append(store, *BOTH)
        daemon = store.projection_daemon()
        await daemon.catch_up()
        built, count = daemon._build_page, 0

        async def once(*arguments: Any) -> bool:  # noqa: ANN401
            nonlocal count
            count += 1
            if count > 1:
                raise RuntimeError("the power is gone")
            return await built(*arguments)

        daemon._build_page = once  # type: ignore[method-assign, assignment]
        with pytest.raises(RuntimeError):
            await daemon.rebuild("Trip")
    async with shop.store(before.replace("+= event", "+= 2 * event")) as store:
        await store.projection_daemon().resume_rebuild("Trip")
        assert await is_mixed(store)
        await store.projection_daemon().rebuild("Trip")
        assert not await is_mixed(store)


async def test_after_dotnet(shop: Shop, said: Said) -> None:
    """Its words for the same projection are others, so nothing is said to have changed."""
    await shop.run(SOURCE, *BOTH)
    theirs = json.dumps(
        {"name": "Trips", "version": 1, "scheme": 1, "code": "visible", "components": {"document": "Shop.Trip"}}
    )
    with psycopg.connect(shop.conninfo) as connection:
        connection.execute("update mt_projection_definitions set clean = %s::jsonb, current = %s::jsonb", [theirs] * 2)
    said(logging.WARNING)
    assert not await shop.run(SOURCE)
    assert said(logging.WARNING) == []


@pytest.mark.baseline(
    "DaemonTests.tracking_projection_definitions.the_fingerprint_command_accepts_a_change_in_the_database",
    "DaemonTests.tracking_projection_definitions.the_fingerprint_command_refuses_to_accept_on_a_store_that_does_not_track_definitions",
)
async def test_the_command_accepts(shop: Shop, capsys: pytest.CaptureFixture[str]) -> None:
    await shop.run(SOURCE, *BOTH)
    assert await shop.run(OTHER)
    command = ["projections", "fingerprint", "--accept", "Trip", "--yes"]
    assert await asyncio.to_thread(run_command, shop.store(OTHER), command) == 0
    assert "accepted Trip" in capsys.readouterr().out
    assert not await shop.run(OTHER)
    assert await asyncio.to_thread(run_command, shop.store(OTHER, track_definitions=None), command) != 0
    assert "track_definitions" in capsys.readouterr().err


def test_the_command_compares_with_a_file(build: Build, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def run(code: str, *arguments: str) -> int:
        store = DocumentStore("host=nowhere.invalid", StoreOptions())  # It needs no database.
        store.projections.add(build(code), ASYNC)
        return run_command(store, ["projections", "fingerprint", *arguments])

    file = str(tmp_path / "projections.lock.json")
    assert run(SOURCE) == 0
    assert '"kind": "SingleStreamProjection"' in capsys.readouterr().out
    assert run(SOURCE, "--check", file) != 0
    assert run(SOURCE, "--write", file) == 0
    assert run(SOURCE, "--check", file) == 0
    capsys.readouterr()
    assert run(OTHER, "--check", file) != 0
    assert "needs a rebuild" in capsys.readouterr().out
    assert run(OTHER, "--check", file, "--fail-on", "new_version") == 0
    assert run(SOURCE.replace("miles: int", "miles: float"), "--check", file, "--fail-on", "new_version") != 0


class Day(BaseModel):
    id: str
    count: int = 0


class Days(MultiStreamProjection[Day]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Moved, lambda event: str(event.miles))

    def create(self, event: Moved) -> Day:
        return Day(id="", count=event.miles)


class Log(EventProjection):
    @projects
    def moved(self, event: Event[Moved]) -> Day:
        return Day(id=str(event.id))


class Rows(FlatTableProjection):
    table = Table("rows", MetaData(), Column("id", Uuid, primary_key=True), Column("miles", Integer))

    def __init__(self) -> None:
        super().__init__()
        self.project(Moved).map("miles")


class Counted(BaseModel):
    """Follows the Decider pattern."""

    id: UUID
    count: int

    @classmethod
    def evolve(cls, _: Counted | None, event: Event[Started | Moved]) -> Counted | None:
        return cls(id=UUID(int=0), count=event.version)


def test_all_kinds_of_projections() -> None:
    store = DocumentStore("", StoreOptions())
    store.projections.add(Days(), INLINE)
    store.projections.add(Log(), INLINE)
    store.projections.snapshot(Counted, SnapshotLifecycle.INLINE)
    both = store.projections.composite("Both", version=2)
    both.add(Rows())
    found = {each.name: define(each, lifecycle) for lifecycle, each in store.projections.stored}
    here = __name__
    assert found["Day"].components["kind"] == "MultiStreamProjection"
    assert found["Day"].components[f"identity.rule:{here}.Moved"] == "Identity"
    assert found["Log"].components[f"event:{here}.Moved"] == "handled"
    assert found["Log"].components["document"] == f"{here}.Day"
    assert found["Counted"].components[f"event:{here}.Started"] == "handled"
    assert f"code:{here}.Counted:evolve" in found["Counted"].components
    assert found["Both"].components["composite.stage:1"] == "Rows"
    [rows] = found["Both"].members
    assert (rows.version, rows.components["document.member:miles"]) == (2, "INTEGER")
    for definition in found.values():
        assert definition_from(as_dict(definition)) == definition
        assert not definition.code_notes
    changed = replace(rows, components={**rows.components, "document.member:miles": "BIGINT"})
    change = compare(found["Both"], replace(found["Both"], members=(changed,)))
    assert change.needs is ChangeNeeds.NEW_VERSION
    assert "INTEGER -> BIGINT" in str(change)
