"""Projections have the same side effects on both sides."""

from dataclasses import replace
from typing import Any
from uuid import UUID

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import (
    ArchivedStreamError,
    AutoCreate,
    ConfigurationError,
    DaemonOptions,
    DocumentSession,
    DocumentStore,
    EventSlice,
    MessageBatch,
    MessageMetadata,
    MessageOutbox,
    MultiStreamProjection,
    ProjectionLifecycle,
    SingleStreamProjection,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
)
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetError, DotnetMarten
from tests.compat.conftest import new_stream_id
from tests.compat.test_archiving import _event, _for_dotnet
from tests.compat.test_inline_projections import OrderShipped
from tests.compat.test_views import OrderCancelled
from tests.database import MartenDatabases

type Step = tuple[str, str]
"""What to do, and the events for "append": A is `Archived`, X cancels the order, and other words are carriers."""

SCENARIOS: dict[str, list[Step]] = {
    "append to the same stream": [("append save", "a own"), ("daemon", ""), ("append save", "b"), ("daemon", "")],
    "append several": [("append save", "own other twice b"), ("daemon", "")],
    "append to another stream": [("append save", "other"), ("daemon", ""), ("append save", "other"), ("daemon", "")],
    "change the document": [("append save", "change"), ("daemon", ""), ("append save", "b"), ("daemon", "")],
    "store another document": [("append save", "store"), ("daemon", "")],
    "delete": [("append save", "a"), ("daemon", ""), ("append save", "X"), ("daemon", ""), ("append save", "X")],
    "delete and append": [("append save", "a"), ("daemon", ""), ("append save", "own X"), ("daemon", "")],
    "never stored": [("append save", "a X"), ("daemon", "")],
    "archive": [("append save", "a A"), ("daemon", "")],
    "archive and append": [("append save", "own A"), ("daemon", ""), ("append save", "b"), ("daemon", "")],
    "rebuild": [("append save", "a own"), ("daemon", ""), ("rebuild", "")],
}


class _Tracker(BaseModel):
    carriers: list[str] = []


class Tracker(_Tracker):
    id: UUID


class KeyedTracker(_Tracker):
    id: str


class Roundup(_Tracker):
    id: str


class Memo(BaseModel):
    id: str


class Seen(BaseModel):
    id: str
    carriers: str | None
    versions: list[int]


def effects(session: DocumentSession, changes: EventSlice[Any], other: StreamId) -> None:
    seen = ",".join(changes.snapshot.carriers) if changes.snapshot else None
    versions = [event.version for event in changes.events]
    changes.publish_message(Seen(id=str(changes.id), carriers=seen, versions=versions))
    for event in changes.events:
        match event.data:
            case OrderShipped(carrier="own"):
                changes.append_event(OrderShipped(carrier="raised"))
            case OrderShipped(carrier="twice"):
                changes.append_event(OrderShipped(carrier="raised 1"))
                changes.append_event(OrderShipped(carrier="raised 2"))
            case OrderShipped(carrier="other"):
                changes.append_event(OrderShipped(carrier="elsewhere"), stream_id=other)
            case OrderShipped(carrier="change") if changes.snapshot:
                changes.snapshot.carriers.append("changed")
            case OrderShipped(carrier="store"):
                session.store(Memo(id=str(changes.id)))


class _Tracking[T: _Tracker](SingleStreamProjection[T]):
    def __init__(self, other: StreamId) -> None:
        self._other = other

    @applies
    def on_shipped(self, event: OrderShipped, tracker: T) -> None:
        tracker.carriers.append(event.carrier)

    def should_delete(self, _: OrderCancelled) -> bool:
        return True

    async def raise_side_effects(self, session: DocumentSession, changes: EventSlice[T], /) -> None:
        effects(session, changes, self._other)


class Tracking(_Tracking[Tracker], SingleStreamProjection[Tracker]):
    pass


class KeyedTracking(_Tracking[KeyedTracker], SingleStreamProjection[KeyedTracker]):
    pass


class RoundupProjection(MultiStreamProjection[Roundup]):
    def __init__(self, other: StreamId) -> None:
        super().__init__()
        self._other = other
        self.identity(OrderShipped, lambda _: "all")

    @applies
    def on_shipped(self, event: OrderShipped, roundup: Roundup) -> None:
        roundup.carriers.append(event.carrier)

    async def raise_side_effects(self, session: DocumentSession, changes: EventSlice[Roundup], /) -> None:
        effects(session, changes, self._other)


class Outbox(MessageOutbox, MessageBatch):
    def __init__(self) -> None:
        self.log: list[list[Any]] = []

    async def create_batch(self, _: DocumentSession) -> MessageBatch:
        return self

    async def publish(self, message: object, metadata: MessageMetadata) -> None:
        assert isinstance(message, Seen)
        self.log.append([metadata.tenant_id, message.id, message.carriers, message.versions, metadata.correlation_id])


class Replay:
    """Does a scenario in a database of its own, and notes what happens in each step."""

    def __init__(
        self,
        dotnet: DotnetMarten,
        databases: MartenDatabases,
        options: StoreOptions,
        lifecycle: ProjectionLifecycle,
        model: type[_Tracker],
    ) -> None:
        self._dotnet, self._model, self._lifecycle = dotnet, model, lifecycle
        self._tenant = "acme" if options.tenancy is TenancyStyle.CONJOINED else None
        self._outbox = Outbox()
        self._options = replace(
            options, auto_create=AutoCreate.CREATE_ONLY, event_metadata=True, message_outbox=self._outbox
        )
        self._conninfo = databases.new(options, metadata=True)
        self._stream, self._other = new_stream_id(options), new_stream_id(options)

    async def run(self, steps: list[Step], side: str) -> list[Any]:
        trace: list[Any] = []
        projection: Any = {Tracker: Tracking, KeyedTracker: KeyedTracking, Roundup: RoundupProjection}[self._model]
        async with DocumentStore(self._conninfo, self._options) as store:
            store.projections.add(projection(self._other), self._lifecycle)
            store.events.register(OrderCancelled)
            for actions, words in steps:
                self._outbox.log.clear()
                try:
                    if side == "n" and actions != "corrupt":
                        messages = self._ask_dotnet(actions, words)
                    else:
                        await self._act(store, actions, words)
                        messages = self._outbox.log
                except ArchivedStreamError, ConfigurationError:
                    messages = [["", "refused", "", []]]
                except DotnetError as error:
                    if error.name not in {"ArchivedStreamException", "InvalidOperationException"}:
                        raise
                    messages = [["", "refused", "", []]]
                trace.append((actions, words, sorted(self._named(messages), key=repr), self._stored()))
        return trace

    def _ask_dotnet(self, actions: str, words: str) -> list[Any]:
        response = self._dotnet(
            "side_effects",
            self._conninfo,
            self._options,
            tenant=self._tenant,
            stream=self._stream,
            taken=self._other,
            events=[_for_dotnet(word) for word in words.split()],
            start=actions,
            setup=[self._model.__name__],
            inline=self._lifecycle is ProjectionLifecycle.INLINE,
            timeoutSeconds=20,
        )
        messages: list[Any] = response["messages"]
        return messages

    async def _act(self, store: DocumentStore, actions: str, words: str) -> None:
        async with store.lightweight_session(tenant=self._tenant) as session:
            session.metadata.correlation_id, session.metadata.causation_id = "correlation", "causation"
            for action in actions.split():
                match action:
                    case "append":
                        session.events.append(self._stream, *map(_event, words.split()))
                    case "save":
                        await session.save_changes()
                    case "daemon":
                        for _ in range(3):  # because it can append events itself
                            await store.projection_daemon(DaemonOptions()).catch_up()
                    case "rebuild_stream":
                        await store.rebuild_single_stream(self._model, self._stream, tenant=self._tenant)
                    case "corrupt":
                        self._corrupt()
                    case "rebuild":
                        await store.projection_daemon().rebuild(self._model)
                    case _:
                        raise ValueError(action)

    def _corrupt(self) -> None:
        with psycopg.connect(self._conninfo) as connection:
            query = sql.SQL("update {} set mt_version = 7, data = jsonb_set(data, '{{Carriers}}', '[\"wrong\"]')")
            connection.execute(query.format(sql.Identifier(f"mt_doc_{self._model.__name__.lower()}")))

    def _stored(self) -> list[Any]:
        events = """
            select row_number() over (order by seq_id), stream_id, version, type, data ->> 'Carrier', is_archived,
                correlation_id
        """
        with psycopg.connect(self._conninfo, autocommit=True) as connection:
            result: list[Any] = []
            values = {"ids": [str(self._stream), str(self._other)]}
            for query in (
                f"{events} from mt_events where type <> 'tombstone' order by seq_id",
                "select id, version, is_archived from mt_streams where id::text = any(%(ids)s) and version > 0",
                "select id, data ->> 'Carriers', mt_version from {table}",
                "select id from mt_doc_memo",
            ):
                table = sql.Identifier(f"mt_doc_{self._model.__name__.lower()}")
                try:
                    found = connection.execute(sql.SQL(query).format(table=table), values).fetchall()
                except psycopg.errors.UndefinedTable:
                    found = []
                result.append(sorted((self._named(row) for row in found), key=repr))
        return result

    def _named(self, value: Any) -> Any:  # noqa: ANN401
        if isinstance(value, list | tuple):
            return [self._named(each) for each in value]
        return {str(self._stream): "stream", str(self._other): "other"}.get(str(value), value)


def compare(ours: list[Any], theirs: list[Any]) -> None:
    for (actions, words, messages, stored), (*_, their_messages, their_stored) in zip(ours, theirs, strict=True):
        step = f"{actions} {words}"
        assert messages == their_messages, step
        for table, their_table in zip(stored, their_stored, strict=True):
            assert table == their_table, step


INLINE, ASYNC = ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC
GUIDS = StoreOptions()
TENANTS = StoreOptions(stream_identity=StreamIdentity.STRING, tenancy=TenancyStyle.CONJOINED)


@pytest.mark.parametrize("scenario", SCENARIOS)
@pytest.mark.parametrize(
    ("options", "lifecycle", "model"),
    [
        pytest.param(GUIDS, ASYNC, Tracker, id="async-guid"),
        pytest.param(TENANTS, ASYNC, KeyedTracker, id="async-tenants"),
        pytest.param(TENANTS, ASYNC, Roundup, id="async-many-streams"),
        pytest.param(GUIDS, INLINE, Tracker, id="inline-guid"),
        pytest.param(TENANTS, INLINE, Roundup, id="inline-many-streams"),
    ],
)
async def test_both_sides_do_the_same(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    options: StoreOptions,
    lifecycle: ProjectionLifecycle,
    model: type[_Tracker],
    scenario: str,
) -> None:
    ours, theirs = [
        await Replay(dotnet_marten, marten_databases, options, lifecycle, model).run(SCENARIOS[scenario], side)
        for side in "pn"
    ]
    if lifecycle is INLINE:
        # .NET does not know the versions of events while it runs inline projections, and has 0 instead.
        for *_, messages, _ in ours:
            for message in messages:
                message[3] = [0 for _ in message[3]]
    compare(ours, theirs)


@pytest.mark.parametrize(
    ("options", "lifecycle", "model"),
    [
        pytest.param(GUIDS, ASYNC, Tracker, id="async-guid"),
        pytest.param(TENANTS, ASYNC, KeyedTracker, id="async-tenants"),
        pytest.param(GUIDS, INLINE, Tracker, id="inline-guid"),
    ],
)
async def test_rebuilding_one_document(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    options: StoreOptions,
    lifecycle: ProjectionLifecycle,
    model: type[_Tracker],
) -> None:
    """Wrong documents become the same again, also if the projection is behind or never ran."""
    steps: list[Step] = [
        ("append save", "a b"),
        ("daemon", ""),
        ("corrupt", ""),
        ("rebuild_stream", ""),
        ("append save", "c"),
        ("daemon", ""),
        ("append save", "X"),
        ("daemon", ""),
        ("rebuild_stream", ""),
        ("append save", "d"),
        ("daemon", ""),
    ]
    traces = [
        await Replay(dotnet_marten, marten_databases, options, lifecycle, model).run(steps, side) for side in "pn"
    ]
    for trace in traces:
        trace[:] = [(actions, words, [], stored) for actions, words, _, stored in trace]  # those have their own test
    compare(*traces)
