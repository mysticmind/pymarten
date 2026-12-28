"""Changes to stored events. Ports ``EventDataMaskingCompliance`` and ``EventRewriteCompliance``."""

import asyncio
from dataclasses import replace
from typing import Any

import psycopg
import pytest
from pydantic import BaseModel, ConfigDict

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    EventNotFoundError,
    RewriteProgress,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases
from tests.loose import fields

MASKED = "*****"
e = fields(Event)


def masking(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"EventDataMaskingCompliance.{name}" for name in names))


def rewriting(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"EventRewriteCompliance.{name}" for name in names))


class SubjectEvent(BaseModel):
    subject: str


class SubjectRegistered(SubjectEvent):
    email: str


class SubjectContacted(SubjectEvent):
    channel: str


class SubjectNoteAdded(BaseModel):
    model_config = ConfigDict(frozen=True)

    author: str
    note: str


class SubjectClosed(BaseModel):
    reason: str


class SubjectRelocated(BaseModel):
    previous_address: str
    new_address: str


HILDA = [
    SubjectRegistered(subject="Hilda", email="hilda@example.com"),
    SubjectContacted(subject="Hilda", channel="email"),
    SubjectNoteAdded(author="caseworker", note="Lives at 14 Rookery Lane"),
    SubjectRelocated(previous_address="14 Rookery Lane", new_address="3 Mill Row"),
    SubjectClosed(reason="resolved"),
]
MASKED_HILDA = [
    SubjectRegistered(subject=MASKED, email=MASKED),
    SubjectContacted(subject=MASKED, channel="email"),
    SubjectNoteAdded(author="caseworker", note=MASKED),
    SubjectRelocated(previous_address=MASKED, new_address=MASKED),
    SubjectClosed(reason="resolved"),
]


class Noted(BaseModel):
    text: str


class Remarked(BaseModel):
    text: str


def hide(*names: str) -> Any:  # noqa: ANN401
    def rule(event: BaseModel) -> None:
        for name in names:
            setattr(event, name, MASKED)

    return rule


@pytest.fixture(params=StreamIdentity)
def options(request: pytest.FixtureRequest) -> StoreOptions:
    return StoreOptions(stream_identity=request.param, auto_create=AutoCreate.CREATE_ONLY)


@pytest.fixture
async def store(marten_databases: MartenDatabases, options: StoreOptions) -> Any:  # noqa: ANN401
    async with DocumentStore(marten_databases.new(options, metadata=True), options) as store:
        events = store.events
        events.add_masking_rule(SubjectEvent, hide("subject"))
        events.add_masking_rule(SubjectRegistered, hide("email"))
        events.add_masking_rule(SubjectNoteAdded, lambda event: event.model_copy(update={"note": MASKED}))
        events.add_masking_rule(SubjectRelocated, hide("previous_address"))
        events.add_masking_rule(SubjectRelocated, hide("new_address"))
        events.register(SubjectClosed, Noted, Remarked)
        yield store


async def append(store: DocumentStore, *events: BaseModel, tenant: str | None = None) -> StreamId:
    async with store.lightweight_session(tenant=tenant) as session:
        stream_id = session.events.start_stream(None, *events)
        await session.save_changes()
        return stream_id


async def fetch(store: DocumentStore, stream_id: StreamId, tenant: str | None = None) -> list[Event[Any]]:
    async with store.query_session(tenant=tenant) as session:
        return await session.events.fetch_stream(stream_id)


@masking(
    "a_rule_masks_the_matching_event_in_an_included_stream",
    "rules_compose_rather_than_replace_one_another",
    "every_rule_against_one_concrete_type_runs",
    "a_rule_registered_against_an_interface_reaches_every_implementing_event",
    "the_replacing_rule_form_masks_a_record",
    "an_event_type_with_no_rule_is_left_alone",
    "a_stream_that_was_not_included_is_untouched",
    "masking_does_not_add_events_or_change_the_stream_version",
    "a_string_identified_stream_masks_the_same_way",
)
async def test_masking_a_stream(store: DocumentStore) -> None:
    included, excluded = await append(store, *HILDA), await append(store, *HILDA)
    before = await fetch(store, included)
    assert await store.apply_event_data_masking(e.stream_id == included) == 4
    after = await fetch(store, included)
    assert [event.data for event in after] == MASKED_HILDA
    assert [replace(event, data=None) for event in after] == [replace(event, data=None) for event in before]
    assert [event.data for event in await fetch(store, excluded)] == HILDA
    async with store.query_session() as session:
        state = await session.events.fetch_stream_state(included)
        assert state is not None
        assert state.version == 5


@masking("a_stream_filter_narrows_the_masking_to_matching_events", "added_headers_land_on_the_masked_events_only")
async def test_masking_some_events(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.metadata.headers["source"] = "import"
        stream_id = session.events.start_stream(None, *HILDA)
        await session.save_changes()
    chosen = (e.stream_id == stream_id, e.type_name.in_(["subject_contacted", "subject_closed"]))
    assert await store.apply_event_data_masking(*chosen, headers={"erasure": "case-17"}) == 1
    events = await fetch(store, stream_id)
    assert [event.data for event in events] == [HILDA[0], MASKED_HILDA[1], *HILDA[2:]]
    expected: list[dict[str, str]] = [{"source": "import"} for _ in HILDA]
    expected[1]["erasure"] = "case-17"
    assert [event.headers for event in events] == expected
    with pytest.raises(ConfigurationError, match="needs a condition"):
        await store.apply_event_data_masking()


@masking("an_included_stream_is_masked_after_it_is_archived", "an_event_filter_reaches_archived_events")
async def test_masking_archived_and_skipped_events(store: DocumentStore) -> None:
    archived, skipped = await append(store, HILDA[1]), await append(store, HILDA[1])
    async with store.lightweight_session() as session:
        session.events.archive_stream(archived)
        await session.save_changes()
    await store.mark_events_as_skipped([event.sequence for event in await fetch(store, skipped)])
    assert await store.apply_event_data_masking(e.stream_id.in_([archived, skipped])) == 2
    async with store.query_session() as session:
        found = await session.events.query_all_raw_events().include_archived().to_list()
        assert [event.data for event in found] == [MASKED_HILDA[1], MASKED_HILDA[1]]


async def test_overwriting_an_event(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.metadata.correlation_id = "import-5"
        session.metadata.headers["source"] = "import"
        stream_id = session.events.start_stream(None, Noted(text="one"), Noted(text="two"))
        await session.save_changes()
    before = await fetch(store, stream_id)
    async with store.lightweight_session() as session:
        session.events.overwrite_event(replace(before[0], data=Remarked(text="uno"), headers={"by": "support"}))
        assert await fetch(store, stream_id) == before
        await session.save_changes()
        await session.save_changes()  # Nothing is left to do.
    assert await fetch(store, stream_id) == [
        replace(before[0], data=Remarked(text="uno"), type_name="remarked", headers={"by": "support"}),
        before[1],
    ]


async def test_replacing_an_event(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.metadata.correlation_id = "import-5"
        session.metadata.causation_id = "command-3"
        session.metadata.last_modified_by = "alice"
        session.metadata.headers["source"] = "import"
        stream_id = session.events.start_stream(None, Noted(text="one"))
        await session.save_changes()
        [before] = await session.events.fetch_stream(stream_id)
        new_id = session.events.completely_replace_event(before.sequence, Remarked(text="gone"))
        await session.save_changes()
    [after] = await fetch(store, stream_id)
    assert after.timestamp > before.timestamp
    assert after == replace(
        before,
        id=new_id,
        type_name="remarked",
        data=Remarked(text="gone"),
        timestamp=after.timestamp,
        correlation_id=None,
        causation_id=None,
        user_name=None,
        headers={},
    )


async def test_changing_an_event_that_does_not_exist(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        stream_id = session.events.start_stream(None, Noted(text="lost with the rest"))
        session.events.completely_replace_event(987654, Noted(text=""))
        with pytest.raises(EventNotFoundError, match="987654"):
            await session.save_changes()
    assert await fetch(store, stream_id) == []


def notes(count: int) -> list[BaseModel]:
    return [Noted(text=f"note-{i}") for i in range(count)]


def bang(event: Noted) -> Noted:
    return Noted(text=f"{event.text}!")


def bangs(events: list[Event[Any]]) -> list[int]:
    return [event.data.text.count("!") for event in events]


@pytest.mark.baseline(
    "EventSourcingTests.rewriting_stored_events.a_transform_corrects_the_stored_events",
    "EventSourcingTests.rewriting_stored_events.other_event_types_are_left_alone",
)
@rewriting(
    "every_selected_event_goes_through_the_transform_exactly_once",
    "each_page_is_reported_with_the_cursor_stored_with_it",
)
async def test_rewriting(store: DocumentStore) -> None:
    stream_id = await append(store, *notes(5), Remarked(text="left alone"))
    pages: list[RewriteProgress] = []

    async def report(progress: RewriteProgress) -> None:
        # What is reported is stored already.
        assert sum(bangs(await fetch(store, stream_id))) == progress.rewritten
        pages.append(progress)

    result = await store.rewrite_stored_events(transforms={Noted: bang}, batch_size=2, on_progress=report)
    events = await fetch(store, stream_id)
    assert bangs(events) == [1, 1, 1, 1, 1, 0]
    assert (result.visited, result.rewritten, result.skipped, result.unknown_types) == (5, 5, 0, 0)
    assert result.bytes_after > result.bytes_before > 0
    assert [page.completed for page in pages] == [False, False, True]
    assert [page.cursor.sequence for page in pages] == [events[i].sequence for i in (1, 3, 4)]


@pytest.mark.baseline(
    "EventSourcingTests.rewriting_stored_events.it_runs_in_pages_and_resumes_from_a_reported_cursor",
    "EventSourcingTests.choosing_what_a_rewrite_touches.cancelling_stops_between_pages_and_the_last_reported_cursor_resumes",
)
@rewriting(
    "a_stopped_rewrite_resumes_after_its_cursor_without_rewriting_an_event_twice",
    "a_completed_rewrite_does_nothing_when_run_again",
)
async def test_resuming(store: DocumentStore) -> None:
    stream_id = await append(store, *notes(7))
    seen: list[RewriteProgress] = []

    async def stop(progress: RewriteProgress) -> None:
        seen.append(progress)
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await store.rewrite_stored_events(transforms={Noted: bang}, batch_size=2, on_progress=stop)
    assert bangs(await fetch(store, stream_id)) == [1, 1, 0, 0, 0, 0, 0]
    result = await store.rewrite_stored_events(transforms={Noted: bang}, resume_from=seen[0].cursor)
    assert bangs(await fetch(store, stream_id)) == [1] * 7
    again = await store.rewrite_stored_events(transforms={Noted: bang}, resume_from=result.cursor)
    assert (again.visited, again.rewritten, again.completed) == (0, 0, True)


@pytest.mark.baseline(
    "EventSourcingTests.rewriting_stored_events.a_dry_run_reports_what_would_change_and_writes_nothing",
    "EventSourcingTests.rewriting_through_the_event_store_seam.the_stop_after_option_leaves_later_events_alone",
)
@rewriting("events_appended_after_the_ceiling_are_left_alone", "a_dry_run_counts_but_writes_nothing")
async def test_limits(store: DocumentStore) -> None:
    before = await append(store, *notes(3))
    ceiling = (await fetch(store, before))[-1].sequence
    after = await append(store, *notes(3))
    dry = await store.rewrite_stored_events(transforms={Noted: bang}, dry_run=True)
    assert dry.rewritten == 6
    assert bangs(await fetch(store, before)) == [0, 0, 0]
    await store.rewrite_stored_events(transforms={Noted: bang}, stop_after=ceiling)
    assert bangs(await fetch(store, before)) == [1, 1, 1]
    assert bangs(await fetch(store, after)) == [0, 0, 0]


@pytest.mark.baseline(
    "EventSourcingTests.choosing_what_a_rewrite_touches.one_tenant_of_a_conjoined_store_is_rewritten_alone",
)
@rewriting("tenants_are_rewritten_one_after_another_each_with_its_own_cursor")
async def test_tenants(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(tenancy=TenancyStyle.CONJOINED, auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.events.add_masking_rule(Noted, hide("text"))
        streams = {tenant: await append(store, *notes(3), tenant=tenant) for tenant in ("a", "b", "c")}
        for tenant in ("a", "b"):
            result = await store.rewrite_stored_events(transforms={Noted: bang}, tenant=tenant, batch_size=2)
            assert result.rewritten == 3
        for tenant, expected in (("a", 1), ("b", 1), ("c", 0)):
            assert bangs(await fetch(store, streams[tenant], tenant)) == [expected] * 3
        assert (await store.rewrite_stored_events(transforms={Noted: bang})).rewritten == 9

        [event, *_] = await fetch(store, streams["b"], "b")
        async with store.lightweight_session(tenant="a") as session:
            session.events.overwrite_event(event)
            with pytest.raises(EventNotFoundError):
                await session.save_changes()
        assert await store.apply_event_data_masking(e.version == 1, tenant="c") == 1
        assert [event.data.text for event in await fetch(store, streams["c"], "c")] == [MASKED, "note-1!", "note-2!"]
        assert (await fetch(store, streams["a"], "a"))[0].data.text == "note-0!!"


@pytest.mark.baseline(
    "EventSourcingTests.rewriting_stored_events.once_rewritten_the_upcaster_can_be_retired",
    "EventSourcingTests.rewriting_stored_events.events_already_stored_in_their_current_form_are_not_written",
    "EventSourcingTests.choosing_what_a_rewrite_touches.events_of_a_type_the_application_no_longer_knows_are_left_alone",
)
async def test_an_upcast_becomes_permanent(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        stream_id = await append(store, Noted(text="old"), SubjectClosed(reason="unknown to the next store"))
    async with DocumentStore(conninfo, options) as store:
        store.events.upcast("noted", Remarked, lambda old: Remarked(text=old["Text"].upper()))
        result = await store.rewrite_stored_events(BaseModel)
        assert (result.visited, result.rewritten, result.unknown_types) == (2, 1, 1)
        again = await store.rewrite_stored_events(BaseModel)
        assert (again.visited, again.rewritten) == (2, 0)
    async with DocumentStore(conninfo, options) as store:
        store.events.register(Remarked, SubjectClosed)
        [event, _] = await fetch(store, stream_id)
        assert (event.type_name, event.data) == ("remarked", Remarked(text="OLD"))


@pytest.mark.baseline(
    "EventSourcingTests.rewriting_through_the_event_store_seam.a_page_that_fails_leaves_its_events_and_its_cursor_as_they_were"
)
async def test_a_page_that_fails(store: DocumentStore) -> None:
    stream_id = await append(store, *notes(4))
    pages: list[RewriteProgress] = []

    async def report(progress: RewriteProgress) -> None:
        pages.append(progress)

    def fail(event: Noted) -> Noted:
        if event.text == "note-3":
            raise ArithmeticError
        return bang(event)

    with pytest.raises(ArithmeticError):
        await store.rewrite_stored_events(transforms={Noted: fail}, batch_size=2, on_progress=report)
    assert bangs(await fetch(store, stream_id)) == [1, 1, 0, 0]
    await store.rewrite_stored_events(transforms={Noted: bang}, resume_from=pages[-1].cursor)
    assert bangs(await fetch(store, stream_id)) == [1, 1, 1, 1]


@pytest.mark.baseline(
    "EventSourcingTests.rewriting_stored_events.an_event_changed_between_the_read_and_the_write_is_skipped_not_overwritten",
)
async def test_an_event_that_changes_at_the_same_time(store: DocumentStore) -> None:
    stream_id = await append(store, *notes(2))
    with psycopg.connect(store._conninfo, autocommit=True) as connection:

        def interfere(event: Noted) -> Noted:
            if event.text == "note-0":
                connection.execute(
                    """update mt_events set data = '{"Text": "theirs"}' where data ->> 'Text' = 'note-0'"""
                )
            return bang(event)

        result = await store.rewrite_stored_events(transforms={Noted: interfere})
    assert (result.rewritten, result.skipped) == (1, 1)
    assert [event.data.text for event in await fetch(store, stream_id)] == ["theirs", "note-1!"]


@pytest.mark.baseline(
    "EventSourcingTests.rewriting_stored_events.it_refuses_to_run_without_naming_the_events",
    "EventSourcingTests.choosing_what_a_rewrite_touches.a_transform_that_returns_null_is_refused",
)
async def test_mistakes(store: DocumentStore) -> None:
    await append(store, *notes(1))
    with pytest.raises(ConfigurationError, match="name the types"):
        await store.rewrite_stored_events()
    with pytest.raises(ValueError, match="batch size"):
        await store.rewrite_stored_events(Noted, batch_size=0)
    with pytest.raises(ConfigurationError, match="must return an event"):
        await store.rewrite_stored_events(transforms={Noted: lambda _: None})  # type: ignore[dict-item, return-value]
