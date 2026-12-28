"""Snapshots are documents: they can be queried in every kind of session, with their metadata."""

from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    Concurrency,
    ConfigurationError,
    DocumentStore,
    Metadata,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
    fields,
)
from tests.database import MartenDatabases

REGRESSIONS = "EventSourcingTests.aggregation_projection_regressions"
LONG_AGO = datetime(2001, 1, 1, tzinfo=UTC)


class Named(BaseModel):
    name: str


class Counted(BaseModel):
    pass


class Unrelated(BaseModel):
    pass


class Mapped(BaseModel):
    id: UUID
    name: str = ""
    tenant: Annotated[str, Metadata.TENANT_ID] = ""
    changed: Annotated[datetime, Metadata.LAST_MODIFIED] = LONG_AGO
    correlation: Annotated[str | None, Metadata.CORRELATION_ID] = None

    @applies
    def on_named(self, event: Named) -> None:
        self.name = event.name


class Special(Mapped):
    pass


class Counter(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def on_counted(self, _: Counted) -> None:
        self.count += 1

    @applies
    def on_unrelated(self, _: Unrelated) -> None:
        pass


class Contract(BaseModel):
    """Cannot exist without its first event, because it needs a code."""

    id: str
    code: str
    items: int = 0

    @classmethod
    @applies
    def create(cls, event: Named) -> Contract:
        return cls(id="", code=event.name)

    @applies
    def on_counted(self, _: Counted) -> None:
        self.items += 1


def new_store(
    databases: MartenDatabases,
    tenancy: TenancyStyle = TenancyStyle.SINGLE,
    stream_identity: StreamIdentity = StreamIdentity.GUID,
) -> DocumentStore:
    options = StoreOptions(
        schema=f"projected_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=tenancy,
        stream_identity=stream_identity,
    )
    return DocumentStore(databases.empty(), options)


async def check_all_sessions(store: DocumentStore, document_id: UUID, tenant: str) -> None:
    m = fields(Mapped)
    for open_session in (
        store.query_session,
        store.lightweight_session,
        store.identity_session,
        store.dirty_tracked_session,
    ):
        async with open_session(tenant=tenant) as session:
            [found] = await session.query(Mapped).where(m.name == "n").to_list()
            assert (found.id, found.tenant, found.correlation) == (document_id, tenant, "corr-a")
            assert found.changed > LONG_AGO
            assert await session.load(Mapped, document_id) == found


@pytest.mark.baseline(
    f"{REGRESSIONS}.can_query_an_ITenanted_projection_document",
    f"{REGRESSIONS}.can_query_a_MapTo_projection_document",
    f"{REGRESSIONS}.projection_target_with_mapped_last_modified_can_be_queried",
    f"{REGRESSIONS}.hierarchical_projection_target_with_mapped_tenant_id_can_be_queried",
)
@pytest.mark.parametrize("hierarchy", [False, True])
async def test_snapshots_with_metadata(marten_databases: MartenDatabases, *, hierarchy: bool) -> None:
    async with new_store(marten_databases, tenancy=TenancyStyle.CONJOINED) as store:
        store.projections.snapshot(Mapped, SnapshotLifecycle.INLINE)
        if hierarchy:
            store.documents.register(Mapped, subclasses=[Special])
        async with store.lightweight_session(tenant="tenant-a") as session:
            session.metadata.correlation_id = "corr-a"
            stream = session.events.start_stream(None, Named(name="n"))
            await session.save_changes()
        assert isinstance(stream, UUID)
        await check_all_sessions(store, stream, "tenant-a")


@pytest.mark.baseline(
    f"{REGRESSIONS}.control_tenant_mapped_but_not_a_projection_target",
    f"{REGRESSIONS}.non_projection_doc_with_numeric_revisions_and_mapped_tenant_id_can_be_queried",
    f"{REGRESSIONS}.non_projection_doc_with_optimistic_concurrency_and_mapped_tenant_id_can_be_queried",
    f"{REGRESSIONS}.non_projection_doc_with_numeric_revisions_and_mapped_correlation_id_can_be_queried",
)
@pytest.mark.parametrize("concurrency", Concurrency)
async def test_stored_documents_with_metadata(marten_databases: MartenDatabases, concurrency: Concurrency) -> None:
    async with new_store(marten_databases, tenancy=TenancyStyle.CONJOINED) as store:
        store.documents.register(Mapped, concurrency=concurrency)
        document = Mapped(id=uuid4(), name="n")
        async with store.lightweight_session(tenant="tenant-a") as session:
            session.metadata.correlation_id = "corr-a"
            session.store(document)
            await session.save_changes()
        await check_all_sessions(store, document.id, "tenant-a")


@pytest.mark.baseline(
    f"{REGRESSIONS}.projection_with_default_ctor_should_use_apply",
    f"{REGRESSIONS}.projection_with_create_and_ctor_should_use_default_ctor_on_no_event_match",
    f"{REGRESSIONS}.control_projection_target_but_not_tenant_mapped",
)
async def test_snapshots_that_begin_with_any_event(marten_databases: MartenDatabases) -> None:
    async with new_store(marten_databases, tenancy=TenancyStyle.CONJOINED) as store:
        store.projections.snapshot(Counter, SnapshotLifecycle.INLINE)
        async with store.lightweight_session(tenant="a") as session:
            first = session.events.start_stream(None, Counted(), Counted(), Counted())
            second = session.events.start_stream(None, Unrelated(), Counted(), Counted(), Counted())
            await session.save_changes()
            counters = await session.query(Counter).to_list()
            assert {counter.id: counter.count for counter in counters} == {first: 3, second: 3}


@pytest.mark.baseline(
    f"{REGRESSIONS}.projection_with_required_member_record_builds_and_runs",
    f"{REGRESSIONS}.generator_does_not_crash_and_snapshot_works",
)
async def test_snapshots_with_required_fields(marten_databases: MartenDatabases) -> None:
    async with new_store(marten_databases, stream_identity=StreamIdentity.STRING) as store:
        store.projections.snapshot(Contract, SnapshotLifecycle.INLINE)
        async with store.lightweight_session() as session:
            session.events.start_stream("c-1", Named(name="ABC123"), Counted())
            await session.save_changes()
            assert await session.load(Contract, "c-1") == Contract(id="c-1", code="ABC123", items=1)


@pytest.mark.baseline(
    f"{REGRESSIONS}.use_optimistic_concurrency_on_projected_document_throws_invalid_document_exception"
)
def test_snapshots_need_revisions(marten_databases: MartenDatabases) -> None:
    store = new_store(marten_databases)
    store.projections.snapshot(Counter, SnapshotLifecycle.INLINE)
    with pytest.raises(ConfigurationError, match=r"Counter is written by a projection.* cannot have Concurrency\.OPT"):
        store.documents.register(Counter, concurrency=Concurrency.OPTIMISTIC)
    store.documents.register(Counter, concurrency=Concurrency.REVISIONS)
