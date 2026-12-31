"""What once was wrong with tags in .NET Marten, from ``EventSourcingTests/Dcb/Bug_*``."""

from collections.abc import AsyncIterator
from datetime import date, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
from psycopg import AsyncConnection, sql
from pydantic import BaseModel, RootModel

from pymarten import (
    ConfigurationError,
    DocumentStore,
    NewStream,
    TagConcurrencyError,
    TagQuery,
    TenancyStyle,
    applies,
)
from tests.compliance.tagging import TagStores, append, count, find, tagged


def storage(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"EventSourcingTests.dcb_tag_storage_regressions.{name}" for name in names))


class Pupil(RootModel[UUID]):
    pass


class Subject(RootModel[str]):
    pass


class Enrolled(BaseModel):
    pupil: Pupil
    course: str = "Math"


class Graded(BaseModel):
    pupil: UUID
    score: int = 80


class Noted(BaseModel):
    text: str


class Transcript(BaseModel):
    seen: list[str] = []

    @applies
    def on_enrolled(self, _: Enrolled) -> None:
        self.seen.append("enrolled")

    @applies
    def on_graded(self, _: Graded) -> None:
        self.seen.append("graded")

    @applies
    def on_noted(self, event: Noted) -> None:
        self.seen.append(event.text)


def register(store: DocumentStore) -> None:
    store.events.register_tag(Pupil, "pupil")
    store.events.register_tag(Subject, "subject")
    store.events.tag_with(Graded, lambda event: Pupil(event.pupil))
    store.events.tag_with(Enrolled, lambda event: event.pupil)


@pytest.fixture
async def store(tag_stores: TagStores) -> AsyncIterator[DocumentStore]:
    async with tag_stores.open(register) as store:
        yield store


@pytest.fixture
async def tenants(tag_stores: TagStores) -> AsyncIterator[DocumentStore]:
    async with tag_stores.open(register, tenancy=TenancyStyle.CONJOINED) as store:
        yield store


def record_of(pupil: Pupil, *more: RootModel[Any], stream_id: UUID | None = None) -> NewStream:
    """A stream with tags from rules, and from the event itself."""
    note = tagged(Noted(text="note"), pupil, *more)
    return NewStream(id=stream_id or uuid4(), events=[Enrolled(pupil=pupil), Graded(pupil=pupil.root), note])


@storage(
    "every_tag_source_is_found_by_a_tag_query_after_a_bulk_insert",
    "tags_are_applied_to_an_event_the_store_did_not_build",
    "aggregate_by_tags_and_fetch_for_writing_by_tags_see_bulk_inserted_events",
)
async def test_streams_inserted_in_bulk_have_tags(store: DocumentStore) -> None:
    pupil, subject = Pupil(uuid4()), Subject(f"subject-{uuid4()}")
    await store.bulk_insert_streams([record_of(pupil, subject), record_of(Pupil(uuid4()))])
    assert [type(event.data) for event in await find(store, pupil)] == [Enrolled, Graded, Noted]
    assert [type(event.data) for event in await find(store, subject)] == [Noted]
    async with store.lightweight_session() as session:
        assert await session.events.aggregate_by_tags(Transcript, TagQuery(pupil)) == Transcript(
            seen=["enrolled", "graded", "note"]
        )
        boundary = await session.events.fetch_for_writing_by_tags(Transcript, TagQuery(pupil))
        assert len(boundary.events) == 3
        boundary.append(Graded(pupil=pupil.root))
        await session.save_changes()
    assert await count(store, pupil) == 4


@storage("a_boundary_that_read_before_the_bulk_insert_conflicts_with_it")
@pytest.mark.parametrize("by_type", [True, False])
async def test_a_bulk_insert_conflicts(store: DocumentStore, by_type: bool) -> None:
    pupil = Pupil(uuid4())
    query = TagQuery(pupil, types=[Graded]) if by_type else TagQuery(pupil)
    async with store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(Transcript, query)
        assert boundary.aggregate is None
        await store.bulk_insert_streams([record_of(pupil)])
        boundary.append(Graded(pupil=pupil.root))
        with pytest.raises(TagConcurrencyError):
            await session.save_changes()


@storage("archived_stream_partitioning_writes_the_tag_rows_too")
async def test_a_bulk_insert_with_a_partition_for_archived_streams(tag_stores: TagStores) -> None:
    pupil = Pupil(uuid4())
    async with tag_stores.open(register, partition_archived_streams=True) as store:
        stream_id = uuid4()
        await store.bulk_insert_streams([record_of(pupil, stream_id=stream_id)])
        assert await count(store, pupil) == 3
        async with store.lightweight_session() as session:
            session.events.archive_stream(stream_id)
            await session.save_changes()
        assert await count(store, pupil) == 0


@storage("conditions_over_two_tag_types_select_exactly_their_events")
async def test_conditions_for_two_types_of_tags(store: DocumentStore) -> None:
    pupil, subject = Pupil(uuid4()), Subject(str(uuid4()))
    await append(store, Noted(text="of the pupil"), pupil)
    await append(store, Graded(pupil=pupil.root))
    await append(store, Enrolled(pupil=Pupil(uuid4())), subject)
    await append(store, Noted(text="of both"), pupil, subject)
    await append(store, Noted(text="of others"), Pupil(uuid4()))
    query = TagQuery(pupil, types=[Noted]) | TagQuery(subject)
    names = ["of the pupil", "Enrolled", "of both"]
    found = await find(store, query)
    assert [getattr(event.data, "text", type(event.data).__name__) for event in found] == names
    async with store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(Transcript, query)
        assert [event.sequence for event in boundary.events] == [event.sequence for event in found]


@storage("conditions_over_two_tag_types_stay_within_the_tenant")
async def test_conditions_for_two_types_stay_within_the_tenant(tenants: DocumentStore) -> None:
    pupil, subject = Pupil(uuid4()), Subject(str(uuid4()))
    for tenant in ("a", "b"):
        await append(tenants, Noted(text=f"{tenant} pupil"), pupil, tenant=tenant)
        await append(tenants, Noted(text=f"{tenant} subject"), subject, tenant=tenant)
    found = await find(tenants, TagQuery(pupil) | TagQuery(subject), tenant="a")
    assert [event.data.text for event in found] == ["a pupil", "a subject"]


@pytest.mark.baseline(
    "EventSourcingTests.dcb_boundary_regressions.the_check_leaves_the_version_of_a_row_it_only_read_alone"
)
@pytest.mark.parametrize("exists", [True, False])
async def test_a_check_changes_no_versions(store: DocumentStore, exists: bool) -> None:
    pupil, subject = Pupil(uuid4()), Subject(str(uuid4()))
    if exists:
        await append(store, Noted(text="there"), pupil)
    else:
        await append(store, Noted(text="for the tables"))
    before = await version_of(store, pupil)
    assert (before is not None) == exists
    async with store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(Transcript, TagQuery(pupil))
        boundary.append(tagged(Noted(text="new"), subject))
        await session.save_changes()
    # If there was none, one that says so may have been made, to be locked.
    assert (await version_of(store, pupil) or 0) == (before or 0)
    assert (await version_of(store, subject) or 0) > 0


async def version_of(store: DocumentStore, tag: RootModel[Any]) -> int | None:
    found: list[int] = []

    async def read(connection: AsyncConnection[Any]) -> None:
        table = sql.Identifier(store.options.schema, "mt_dcb_tag_version")
        query = sql.SQL("select version from {} where position(':' in tag_table) = 0 and tag_value = %s").format(table)
        found.extend([version for (version,) in await (await connection.execute(query, (str(tag.root),))).fetchall()])

    async with store.lightweight_session() as session:
        session.add_transaction_participant(read)
        await session.save_changes()
    return found[0] if found else None


class Moment(RootModel[datetime]):
    pass


class Day(RootModel[date]):
    pass


@pytest.mark.compliance(
    "DcbTagLifecycleCompliance.a_date_time_tag_is_refused_by_each_registration_overload_and_leaves_nothing_registered",
    "DcbTagLifecycleCompliance.a_store_configured_with_a_tag_type_it_cannot_store_is_refused_when_it_is_built",
    "DcbTagLifecycleCompliance.each_supported_inner_type_registers_date_only_included",
)
@storage(
    "register_tag_type_through_the_options_interface_refuses_a_date_time_tag",
    "register_tag_type_with_a_table_suffix_refuses_a_date_time_tag",
    "register_tag_type_accepts_a_date_only_tag",
    "a_refused_registration_leaves_nothing_registered",
    "supported_inner_types_still_register",
)
@pytest.mark.parametrize("suffix", ["moment", None])
def test_tags_of_some_types_are_refused(suffix: str | None) -> None:
    store = DocumentStore("")
    for _ in range(2):
        with pytest.raises(ConfigurationError, match="Moment"):
            store.events.register_tag(Moment, suffix)
    store.events.register_tag(Day, suffix)
    store.events.register_tag(Pupil)
    store.events.register_tag(Subject)
