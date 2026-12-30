"""The command line."""

import asyncio
import json
import os
import re
import signal
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    DaemonOptions,
    DatabaseTable,
    DocumentStore,
    Event,
    MultiDatabaseStore,
    NewEvent,
    RebuildStrategy,
    SingleServer,
    SnapshotLifecycle,
    StaticDatabases,
    StoreOptions,
    TenancyStyle,
    applies,
)
from pymarten.cli import main, run
from tests.database import MartenDatabases

QUERY = "EventSourcingTests.event_query_command_end_to_end"
STREAMS = "EventSourcingTests.stream_query_command_end_to_end"
ONE, TWO = UUID(int=1), UUID(int=2)


class Loaded(BaseModel):
    cargo: str


class Port(RootModel[str], frozen=True):
    pass


class Inspected(BaseModel):
    inspector: str


class Cargo(BaseModel):
    id: UUID
    name: str = ""
    inspections: int = 0

    @classmethod
    def create(cls, event: Event[Loaded]) -> Cargo:
        assert isinstance(event.stream_id, UUID)
        return cls(id=event.stream_id, name=event.data.cargo)

    @applies
    def on_inspected(self, event: Inspected) -> None:
        if event.inspector == "nobody":
            raise ValueError("nobody has inspected it")
        self.inspections += 1


class Manifest(Cargo):
    pass


class Inspection(BaseModel):
    id: UUID
    done: bool = False

    @applies
    def on_inspected(self, _: Inspected) -> None:
        self.done = True


class Commands:
    """Runs commands as another process would, but with stores of this one."""

    def __init__(self, conninfo: str, capsys: pytest.CaptureFixture[str]) -> None:
        self.conninfo = conninfo
        self.schema = f"cli_{uuid4().hex}"
        self._capsys = capsys

    def store(self) -> DocumentStore:
        return configure(DocumentStore(self.conninfo, StoreOptions(schema=self.schema, auto_create=AutoCreate.NONE)))

    async def __call__(
        self, *arguments: str, store: Callable[[], DocumentStore | MultiDatabaseStore] | None = None
    ) -> tuple[int, str, str]:
        self._capsys.readouterr()
        code = await asyncio.to_thread(run, (store or self.store)(), arguments)
        output = self._capsys.readouterr()
        return code, output.out, output.err

    async def query(self, *arguments: str) -> Any:  # noqa: ANN401
        code, output, _ = await self(*arguments)
        report = json.loads(output)
        assert code == ("error" in report and report["error"] is not None)
        return report


def configure[S: DocumentStore | MultiDatabaseStore](store: S) -> S:
    store.projections.snapshot(Cargo, SnapshotLifecycle.INLINE)
    store.projections.snapshot(Manifest, SnapshotLifecycle.ASYNC)
    store.projections.snapshot(Inspection, SnapshotLifecycle.ASYNC)
    return store


@pytest.fixture
def command(marten_databases: MartenDatabases, capsys: pytest.CaptureFixture[str]) -> Commands:
    return Commands(marten_databases.empty(), capsys)


@pytest.fixture
async def filled(command: Commands) -> Commands:
    await command("db-apply")
    async with command.store() as store, store.lightweight_session() as session:
        session.events.start_stream(ONE, Loaded(cargo="grain"), Inspected(inspector="alice"), aggregate=Cargo)
        await session.save_changes()
        session.events.start_stream(TWO, Loaded(cargo="coal"))
        await session.save_changes()
    return command


async def test_the_schema(command: Commands, tmp_path: Path) -> None:
    code, _, error = await command("db-assert")
    assert code == 1
    assert "mt_doc_cargo" in error
    patch = tmp_path / "1.cargo.sql"
    assert (await command("db-patch", str(patch)))[0] == 0
    assert "mt_doc_cargo" in patch.read_text()
    assert (tmp_path / "1.cargo.drop.sql").exists()
    assert "Main: made " in (await command("db-apply"))[1]
    assert await command("db-apply") == (0, "Main: nothing to change\n", "")
    assert await command("db-assert") == (0, "Main: no differences\n", "")
    assert "nothing to write" in (await command("db-patch", str(tmp_path / "2.sql")))[1]
    assert not (tmp_path / "2.sql").exists()
    dump = tmp_path / "all.sql"
    await command("db-dump", str(dump))
    code, output, _ = await command("db-dump")
    # A default that .NET quotes is the time when the script was made.
    moment = re.compile(r"'\d{4}-[^']*'")
    assert moment.sub("", output) == moment.sub("", f"{dump.read_text()}\n")
    assert "mt_events" in output
    assert command.schema in (await command("db-list"))[1]


async def test_what_is_registered(filled: Commands) -> None:
    code, output, _ = await filled("describe")
    assert code == 0
    assert [line.split()[:3] for line in output.splitlines() if line.startswith(("Cargo", "loaded", "Manifest"))] == [
        ["Cargo", "mt_doc_cargo", "uuid"],
        ["Manifest", "mt_doc_manifest", "uuid"],
        ["loaded", "Loaded", "Cargo"],
        ["Cargo", "1", "single-stream"],
        ["Manifest", "1", "single-stream"],
    ]
    assert output.endswith((await filled("projections", "list"))[1])


@pytest.mark.baseline(f"{QUERY}.queries_a_real_store_with_an_event_type_filter_and_page_size")
async def test_finding_events(filled: Commands) -> None:
    report = await filled.query("event-query", "--event-type", "loaded", "--page-size", "10")
    assert (report["totalCount"], report["pageNumber"], report["pageSize"], report["hasMore"]) == (2, 1, 10, False)
    assert report["store"] == "marten://main/"
    assert [event["data"] for event in report["events"]] == [{"Cargo": "grain"}, {"Cargo": "coal"}]
    first = report["events"][0]
    assert {name: first[name] for name in ("sequence", "streamId", "version", "eventType")} == {
        "sequence": 1,
        "streamId": str(ONE),
        "version": 1,
        "eventType": "loaded",
    }
    report = await filled.query("event-query", "--page-size", "2", "--no-payloads")
    assert (len(report["events"]), report["totalCount"], report["hasMore"]) == (2, 3, True)
    assert "data" not in report["events"][0]

    async def find(*arguments: str) -> list[int]:
        return [event["sequence"] for event in (await filled.query("event-query", *arguments))["events"]]

    assert await find("--page-size", "2", "--page", "2") == [3]
    assert await find("--stream", str(ONE)) == [1, 2]
    assert await find("--sequence-floor", "2") == [2, 3]
    assert await find("--sequence-ceiling", "2") == [1, 2]
    assert await find("--event-type", "loaded, inspected", "--sequence-floor", "2", "--sequence-ceiling", "2") == [2]
    assert await find("--timestamp-from", "2020-01-01T00:00:00Z") == [1, 2, 3]
    assert await find("--timestamp-from", "2999-01-01") == []
    assert await find("--timestamp-to", "2020-01-01") == []
    code, output, _ = await filled("event-query", "--format", "Text", "--stream", str(TWO))
    assert code == 0
    assert '{"Cargo": "coal"}' in output.splitlines()[-1]


@pytest.mark.baseline(f"{QUERY}.refuses_an_unsupported_filter_by_name_with_a_failing_return")
async def test_conditions_that_cannot_be_checked(filled: Commands) -> None:
    for arguments, reason in {
        ("--correlation-id", "x"): "correlation_id",
        ("--stream", "x"): "UUID",
        ("--tags", '{"Nope": "x"}'): "Nope",
    }.items():
        report = await filled.query("event-query", *arguments)
        assert reason in report["error"]
        assert (report["events"], report["totalCount"]) == ([], 0)
        code, output, error = await filled("event-query", "--format", "Text", *arguments)
        assert (code, output) == (1, "")
        assert reason in error


@pytest.mark.compliance(
    "EventQueryCompliance.the_event_query_commands_tags_flag_builds_a_filter_this_store_can_answer",
)
async def test_tags(filled: Commands) -> None:
    def tagged() -> DocumentStore:
        store = filled.store()
        store.events.register_tag(Port)
        return store

    await filled("db-apply", store=tagged)
    async with tagged() as store, store.lightweight_session() as session:
        session.events.append(ONE, NewEvent(Inspected(inspector="bob"), tags=[Port("Goa")]))
        session.events.append(TWO, NewEvent(Inspected(inspector="eve"), tags=[Port("Kochi")]))
        await session.save_changes()
    code, output, _ = await filled("event-query", "--tags", '{"Port": "Goa"}', store=tagged)
    report = json.loads(output)
    assert (code, report["totalCount"]) == (0, 1)
    assert report["events"][0]["data"] == {"Inspector": "bob"}
    arguments = ("Inspection", "--tag", "Port=Kochi", "--json")
    code, output, _ = await filled("projection-run", *arguments, store=tagged)
    assert code == 0
    [aggregate] = json.loads(output)["aggregates"]
    assert (aggregate["identity"], aggregate["finalState"]["Done"]) == (str(TWO), True)


async def test_finding_streams(filled: Commands) -> None:
    async with filled.store() as store, store.lightweight_session() as session:
        session.events.archive_stream(TWO)
        await session.save_changes()

    async def find(*arguments: str) -> list[str]:
        return [stream["streamId"] for stream in (await filled.query("stream-query", *arguments))["streams"]]

    one, two = str(ONE), str(TWO)
    [first, second] = (await filled.query("stream-query"))["streams"]
    assert first.keys() == {
        "streamId",
        "version",
        "compactedVersion",
        "versionsSinceCompaction",
        "aggregateType",
        "created",
        "lastTimestamp",
        "isArchived",
    }
    assert (first["version"], first["versionsSinceCompaction"], first["isArchived"]) == (2, 2, False)
    assert first["aggregateType"] == "Cargo"
    assert "aggregateType" not in second
    assert await find("--order-by", "version") == [two, one]
    assert await find("--order-by", "Version desc") == [one, two]
    assert await find("--min-version", "2") == [one]
    assert await find("--version-above-compacted", "1") == [one]
    assert await find("--archived", "true") == [two]
    assert await find("--archived", "false") == [one]
    assert await find("--aggregate-type", "Cargo") == [one]
    assert await find("--created-to", "2020-01-01") == await find("--updated-to", "2020-01-01") == []
    assert await find("--created-from", "2020-01-01", "--updated-from", "2020-01-01") == [one, two]


async def test_replaying_a_projection(filled: Commands) -> None:
    report = await filled.query("projection-run", "Cargo", "--stream", str(ONE), "--json")
    assert (report["projection"], report["eventCount"], report["truncated"]) == ("Cargo", 2, False)
    [aggregate] = report["aggregates"]
    assert aggregate["identity"] == str(ONE)
    before, after = aggregate["steps"]
    assert before["before"] is None
    assert before["after"] == after["before"] == {"Id": str(ONE), "Name": "grain", "Inspections": 0}
    assert aggregate["finalState"] == after["after"] == {"Id": str(ONE), "Name": "grain", "Inspections": 1}
    report = await filled.query("projection-run", "Cargo", "--stream", str(ONE), "--max-events", "1", "--json")
    assert (report["eventCount"], report["truncated"]) == (1, True)
    report = await filled.query("projection-run", "Cargo", "--stream", str(ONE), "--from", "1", "--to", "1", "--json")
    assert (report["eventCount"], report["source"]["toVersion"]) == (1, 1)
    code, output, _ = await filled("projection-run", "Cargo", "--stream", str(ONE))
    assert code == 0
    assert '"Inspections": 1' in output.splitlines()[-1]
    async with filled.store() as store, store.query_session() as session:
        assert await session.load(Cargo, ONE) == Cargo(id=ONE, name="grain", inspections=1)
    for arguments, reason in {
        ("Cargo",): "either --stream or --tag",
        ("Cargo", "--stream", str(ONE), "--from", "1"): "belong together",
        ("Nope", "--stream", str(ONE)): "Nope",
    }.items():
        code, _, error = await filled("projection-run", *arguments)
        assert code == 1
        assert reason in error


async def test_rebuilding(filled: Commands) -> None:
    async with filled.store() as store:
        await store.clean.delete_all_documents()
    code, output, _ = await filled("projections", "rebuild", "--projection", "Cargo", "--advance")
    assert code == 0
    assert output.startswith("Main: the high water mark went from 0 to 3\nMain: rebuilt Cargo in ")
    async with filled.store() as store, store.query_session() as session:
        assert await session.query(Cargo).count() == 2
        assert await session.query(Manifest).count() == 0
    code, output, _ = await filled("projections", "rebuild")
    assert (code, output.count("rebuilt")) == (0, 3)
    async with filled.store() as store, store.query_session() as session:
        assert await session.query(Manifest).count() == 2
    code, _, error = await filled("projections", "rebuild", "--shard-timeout", "0ms")
    assert code == 1
    assert "longer than" in error
    code, _, error = await filled("projections", "rebuild", "-p", "Nope")
    assert code == 1
    assert "Nope" in error


async def test_a_rebuild_that_was_interrupted(filled: Commands) -> None:
    broken = {"yes"}

    class Checked(BaseModel):
        id: UUID
        count: int = 0

        @applies
        def on_loaded(self, _: Loaded) -> None:
            if broken:
                raise ValueError("broken")
            self.count += 1

    def store() -> DocumentStore:
        opened = filled.store()
        opened.projections.snapshot(Checked, SnapshotLifecycle.ASYNC, rebuild_strategy=RebuildStrategy.BY_IDENTITY)
        return opened

    async def execute(*arguments: str) -> tuple[int, str, str]:
        return await filled("projections", "rebuild", *arguments, store=store)

    assert (await filled("db-apply", store=store))[0] == 0
    assert "need --projection" in (await execute("--resume"))[2]
    assert "no rebuild of Checked that could go on" in (await execute("-p", "Checked", "--resume"))[2]
    async with store() as opened:
        await opened.advance_high_water_mark_to_latest()
        with pytest.raises(ValueError, match="broken"):
            await opened.projection_daemon(DaemonOptions(park_failures=False)).rebuild(Checked)
    broken.clear()
    code, output, _ = await execute("-p", "Checked", "--resume")
    assert (code, output.startswith("Main: finished the rebuild of Checked in ")) == (0, True)
    async with store() as opened, opened.query_session() as session:
        assert await session.query(Checked).count() == 2
    code, output, _ = await execute("-p", "Checked", "--abandon")
    assert (code, output.startswith("Main: abandoned the rebuild of Checked in ")) == (0, True)
    async with store() as opened, opened.query_session() as session:
        assert await session.query(Checked).count() == 2  # It was complete, so there was nothing to give up.


async def test_floors(filled: Commands) -> None:
    async def floor(*arguments: str) -> str:
        code, output, _ = await filled("projections", "floor", *arguments)
        assert code == 0
        return output.split()[-1]

    assert await floor() == "none"
    assert await floor("-p", "Manifest", "--set", "2", "--yes") == "2"
    assert await floor("-p", "Manifest") == "2"
    assert await floor() == "none"  # of the last one
    assert await floor("-p", "Manifest", "--pin-current", "--yes") == "3"
    assert await floor("-p", "Manifest", "--clear", "--yes") == "none"
    assert "--projection" in (await filled("projections", "floor", "--clear", "--yes"))[2]


async def test_nothing_changes_without_confirmation(filled: Commands, monkeypatch: pytest.MonkeyPatch) -> None:
    for arguments in (("projections", "floor", "-p", "Manifest", "--set", "2"), ("marten", "--reset")):
        code, _, error = await filled(*arguments)
        assert code == 1
        assert "--yes" in error
    monkeypatch.setattr("sys.stdin.isatty", lambda: True, raising=False)
    monkeypatch.setattr("builtins.input", lambda _: "")
    assert (await filled("marten", "--reset"))[0] == 1
    assert (await filled.query("event-query"))["totalCount"] == 3
    monkeypatch.setattr("builtins.input", lambda _: "y")
    assert (await filled("marten", "--reset"))[0] == 0
    assert (await filled.query("event-query"))["totalCount"] == 0
    assert "--advance or --reset" in (await filled("marten"))[2]
    assert "from 0 to 0" in (await filled("marten", "--advance"))[1]


async def test_parked_documents(filled: Commands) -> None:
    assert (await filled("projections", "parked"))[1] == "Nothing is parked.\n"
    async with filled.store() as store:
        store.projections.inline.clear()  # It could not be saved with this.
        async with store.lightweight_session() as session:
            for stream in (ONE, TWO):
                session.events.append(stream, Inspected(inspector="nobody"))
            await session.save_changes()
        await store.projection_daemon().catch_up()
    parked = ("projections", "parked")
    code, output, _ = await filled(*parked)
    assert code == 0
    assert [str(stream) in output for stream in (ONE, TWO)] == [True, True]
    assert "nobody has inspected it" in output
    change = (*parked, "--projection", "Manifest", "--yes")
    code, output, _ = await filled(*change, "--replay", "--oldest", "1")
    assert (code, output.count("failed again")) == (1, 1)
    code, output, _ = await filled(*change, "--discard", "--identity", str(ONE))
    assert (code, output.splitlines()[-1]) == (0, f"{ONE}: discarded")
    code, output, _ = await filled(*change, "--replay", "--all")
    assert (code, str(ONE) in output, str(TWO) in output) == (1, False, True)
    for arguments in (
        (*parked, "--replay", "--all"),
        (*change, "--replay"),
        (*change, "--discard", "--all"),
        (*change, "--all"),
    ):
        assert (await filled(*arguments))[0] == 1


async def test_events_that_are_partitioned_by_tenant(command: Commands) -> None:
    def store() -> DocumentStore:
        options = StoreOptions(schema=command.schema, tenancy=TenancyStyle.CONJOINED, partition_events_by_tenant=True)
        return configure(DocumentStore(command.conninfo, options))

    async def execute(*arguments: str) -> list[str]:
        code, output, error = await command(*arguments, store=store)
        assert (code, error) == (0, "")
        return output.splitlines()

    await execute("db-apply")
    await store().storage.add_tenants(["acme", "beta"])
    async with store() as opened:
        for tenant, stream, count in (("acme", ONE, 1), ("beta", TWO, 2)):
            async with opened.lightweight_session(tenant=tenant) as session:
                session.events.start_stream(stream, *[Loaded(cargo="grain")] * count)
                await session.save_changes()
    output = await execute("projections", "rebuild", "-p", "Manifest", "--advance", "-t", "acme")
    assert output[0] == "Main: the high water mark of tenant acme went from 0 to 1"
    assert output[1].startswith("Main: rebuilt Manifest")
    async with store() as opened:
        for tenant, expected in (("acme", 1), ("beta", 0)):
            async with opened.query_session(tenant=tenant) as reader:
                assert await reader.query(Manifest).count() == expected
    floors = await execute("projections", "floor", "-p", "Manifest", "--pin-current", "--yes")
    assert [line.split()[1:] for line in floors[2:]] == [
        ["Manifest", "of", "acme", "1"],
        ["Manifest", "of", "beta", "2"],
    ]
    floors = await execute("projections", "floor", "-p", "Manifest", "--clear", "--yes", "-t", "beta")
    assert [line.split()[-1] for line in floors[2:]] == ["none"]
    assert [line.split()[-1] for line in (await execute("projections", "floor", "-p", "Manifest"))[2:]] == ["1", "none"]


async def test_several_databases(marten_databases: MartenDatabases, capsys: pytest.CaptureFixture[str]) -> None:
    conninfos = {"east": marten_databases.empty(), "west": marten_databases.new(StoreOptions())}
    command = Commands(conninfos["east"], capsys)

    def store() -> MultiDatabaseStore:
        tenancy = StaticDatabases({name: (conninfo, [f"{name}ern"]) for name, conninfo in conninfos.items()})
        return configure(MultiDatabaseStore(tenancy, StoreOptions(schema=command.schema)))

    async def execute(*arguments: str) -> tuple[int, str, str]:
        return await command(*arguments, store=store)

    assert (await execute("db-assert"))[0] == 1
    assert (await execute("db-apply", "--database", "west"))[1].startswith("west: made")
    code, output, error = await execute("db-assert")
    assert (code, output) == (1, "west: no differences\n")
    assert error.startswith("east: ")
    code, output, _ = await execute("db-apply")
    assert (code, output.splitlines()[-1]) == (0, "west: nothing to change")
    assert [line.split()[0] for line in (await execute("db-list"))[1].splitlines()[2:]] == ["east", "west"]
    # A store cannot be opened with a function missing, but its database can be repaired.
    with psycopg.connect(conninfos["west"]) as connection:
        connection.execute(sql.SQL("drop function {}.mt_quick_append_events").format(sql.Identifier(command.schema)))
    assert (await execute("projections", "floor"))[0] == 1
    assert (await execute("db-apply"))[1].splitlines()[-1].startswith("west: made")
    code, _, error = await execute("db-dump")
    assert code == 1
    assert "choose one with --database: east, west" in error
    assert "no database 'north'" in (await execute("db-assert", "--database", "north"))[2]
    async with store() as opened, opened.lightweight_session(tenant="western") as session:
        session.events.start_stream(ONE, Loaded(cargo="grain"))
        await session.save_changes()
    for choice in (("--tenant", "western"), ("--database", "west")):
        code, output, _ = await execute("event-query", *choice)
        assert (code, json.loads(output)["totalCount"]) == (0, 1)
        code, output, _ = await execute("projections", "rebuild", "-p", "Cargo", *choice)
        assert (code, output.startswith("west: rebuilt Cargo"), output.count("\n")) == (0, True, 1)
    assert (await execute("projections", "rebuild"))[1].count("rebuilt") == 6


@pytest.mark.baseline(
    "MultiTenancyTests.using_static_database_multitenancy"
    ".run_describe_with_single_document_store_and_static_multi_tenancy",
    "MultiTenancyTests.using_master_table_multi_tenancy.run_describe",
)
@pytest.mark.parametrize("in_table", [False, True])
async def test_describes_a_store_with_several_databases(
    marten_databases: MartenDatabases, capsys: pytest.CaptureFixture[str], *, in_table: bool
) -> None:
    east, west = marten_databases.empty(), marten_databases.new(None)
    command = Commands(east, capsys)
    tenancy: DatabaseTable | StaticDatabases
    if in_table:
        tenancy = DatabaseTable(marten_databases.new(None), "tenants")
        for name, conninfo in (("east", east), ("west", west)):
            await tenancy.add(name, conninfo)
    else:
        tenancy = StaticDatabases({"east": (east, ["a", "b"]), "west": (west, ["west"])})
    code, output, _ = await command(
        "describe", store=lambda: configure(MultiDatabaseStore(tenancy, StoreOptions(schema=command.schema)))
    )
    assert code == 0
    for expected in (command.schema, "Manifest", "mt_doc_manifest", "loaded"):
        assert expected in output


CREATION = "MultiTenancyTests.single_server_command_line_database_creation"
SETUP = "CoreTests.Bug_6229_database_creation_before_resource_setup"


@pytest.mark.baseline(
    f"{CREATION}.the_read_only_commands_never_create_a_tenant_database",
    f"{CREATION}.db_list_names_the_missing_databases_and_lists_the_existing_one",
    f"{CREATION}.db_assert_fails_naming_the_missing_database",
    f"{CREATION}.db_patch_fails_naming_the_missing_database_and_writes_no_patch",
    f"{CREATION}.the_mutating_commands_create_the_tenant_database",
    f"{CREATION}.db_apply_creates_every_configured_database",
    f"{CREATION}.a_session_still_creates_its_database_after_read_only_discovery",
    f"{SETUP}.the_read_only_commands_never_create_a_missing_database",
    f"{SETUP}.the_command_line_never_drops_an_existing_database",
    f"{SETUP}.the_mutating_commands_create_a_missing_database",
    f"{SETUP}.db_apply_creates_the_database_without_starting_the_host",
    f"{SETUP}.db_list_names_each_missing_tenant_database",
    f"{SETUP}.db_assert_fails_naming_the_missing_database",
    f"{SETUP}.db_patch_fails_naming_the_missing_database_and_writes_no_patch",
)
async def test_only_some_commands_create_databases(
    marten_databases: MartenDatabases, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    server = marten_databases.empty()
    command = Commands(server, capsys)
    prefix = f"cli_{uuid4().hex[:8]}"
    shared, solo, later = (f"{prefix}_{name}" for name in ("shared", "solo", "later"))

    def store() -> MultiDatabaseStore:
        tenancy = SingleServer(server, {shared: ["acme", "globex"]}, tenants=[solo])
        options = StoreOptions(schema=command.schema, auto_create=AutoCreate.CREATE_OR_UPDATE)
        return configure(MultiDatabaseStore(tenancy, options))

    async def execute(*arguments: str) -> tuple[int, str, str]:
        return await command(*arguments, store=store)

    def existing() -> set[str]:
        with psycopg.connect(server) as connection:
            rows = connection.execute("select datname from pg_database where datname like %s", (f"{prefix}%",))
            return {name for (name,) in rows}

    missing = f"database '{shared}' for tenants 'acme', 'globex' does not exist"
    patch = tmp_path / "patch.sql"
    try:
        for arguments in (
            ("db-assert",),
            ("db-dump", "--database", shared),
            ("db-patch", str(patch), "--database", shared),
            ("projections", "rebuild"),
            ("event-query", "--database", shared),
        ):
            code, output, error = await execute(*arguments)
            assert (code, missing in output + error) == (1, True), arguments
        for tenant in ("acme", solo, later):
            code, output, _ = await execute("event-query", "--tenant", tenant)
            assert (code, f"there is no database for tenant '{tenant}'" in output) == (1, True)
        assert not patch.exists()
        assert existing() == set()

        async with store() as opened, opened.lightweight_session(tenant=later) as session:
            session.events.start_stream(ONE, Loaded(cargo="grain"))
            await session.save_changes()
        assert json.loads((await execute("event-query", "--tenant", later))[1])["totalCount"] == 1
        assert (await execute("db-apply", "--database", solo))[0] == 0
        assert existing() == {solo, later}
        async with store() as opened:
            async with opened.lightweight_session(tenant=solo):
                pass
            assert [each.database for each in await opened.databases(create=False)] == [solo]
        code, output, _ = await execute("db-list")
        assert (code, missing in output, f"database '{solo}'" in output) == (0, True, False)

        code, output, _ = await execute("db-apply")
        assert (code, output.count("\n")) == (0, 2)
        assert existing() == {shared, solo, later}
        assert (await execute("db-assert"))[0] == 0
        assert json.loads((await execute("event-query", "--tenant", later))[1])["totalCount"] == 1
        assert "does not exist" not in (await execute("db-list"))[1]
    finally:
        with psycopg.connect(server, autocommit=True) as connection:
            for name in existing():
                connection.execute(sql.SQL("drop database {} with (force)").format(sql.Identifier(name)))


APPLICATION = """
from pymarten import DocumentStore, StoreOptions
from tests.integration.test_cli import configure

def store():
    return configure(DocumentStore({conninfo!r}, StoreOptions(schema={schema!r})))

not_a_store = 1
"""


async def test_a_process_of_its_own(filled: Commands, tmp_path: Path) -> None:
    (tmp_path / "shop.py").write_text(APPLICATION.format(conninfo=filled.conninfo, schema=filled.schema))
    root = Path(__file__).parents[2]
    environment = {**os.environ, "PYTHONPATH": f"{root / 'src'}{os.pathsep}{root}", "PYMARTEN_STORE": "shop:store"}
    arguments = [sys.executable, "-m", "pymarten", "projections", "run", "--projection", "Manifest"]
    process = await asyncio.create_subprocess_exec(
        *arguments, cwd=tmp_path, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    try:
        assert process.stdout
        assert b"Running" in await process.stdout.readline()
        async with filled.store() as store, store.query_session() as session, asyncio.timeout(30):
            while await session.query(Manifest).count() < 2:  # noqa: ASYNC110
                await asyncio.sleep(0.05)
        async with filled.store() as store:
            assert {row.name for row in await store.projection_progress()} >= {"HighWaterMark", "Manifest:All"}
    finally:
        process.send_signal(signal.SIGTERM)
        _, error = await process.communicate()
    assert (process.returncode, error) == (0, b"")


def test_naming_the_store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    module = f"shop_{uuid4().hex}"
    (tmp_path / f"{module}.py").write_text(APPLICATION.format(conninfo="host=nowhere.invalid", schema="public"))
    monkeypatch.syspath_prepend(tmp_path)
    monkeypatch.delenv("PYMARTEN_STORE", raising=False)
    for arguments, reason in {
        (): "name the store",
        ("--store", "nope"): "module:attribute",
        ("--store", "nope:store"): "no module 'nope'",
        ("--store", f"{module}:nope"): "nope",
        ("--store", f"{module}:not_a_store"): "is not a DocumentStore",
    }.items():
        with pytest.raises(SystemExit) as failure:
            main([*arguments, "db-list"])
        assert failure.value.code == 2
        assert reason in capsys.readouterr().err
    assert main(["--store", f"{module}:store", "db-list"]) == 0
    assert "postgresql://nowhere.invalid//public" in capsys.readouterr().out
    assert main(["--store", f"{module}:store", "db-assert"]) == 1
    assert "nowhere.invalid" in capsys.readouterr().err
