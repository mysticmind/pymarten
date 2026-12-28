"""Settings that hold for every document type that has none of its own."""

from collections.abc import AsyncIterator
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, override
from uuid import uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    BulkInsertMode,
    Concurrency,
    ConcurrencyError,
    ConfigurationError,
    DeadLetterEvent,
    DocumentDefaults,
    DocumentStore,
    Duplicate,
    EventRange,
    Index,
    Metadata,
    RangePartitions,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    applies,
    fields,
)
from pymarten.documents.mapping import DocumentRegistry
from tests.database import MartenDatabases

POLICIES = "DocumentDbTests.document_policies"


class Plain(BaseModel):
    id: int
    text: str = ""


class Special(BaseModel):
    id: int


class Timed(BaseModel):
    id: int
    changed: Annotated[datetime | None, Metadata.LAST_MODIFIED] = None


class Revised(BaseModel):
    id: int
    size: int


class Added(BaseModel):
    amount: int


class Total(BaseModel):
    id: str
    amount: int = 0

    @applies
    def add(self, event: Added) -> None:
        self.amount += event.amount


@pytest.mark.baseline(
    f"{POLICIES}.applies_to_all_document_types_that_are_not_otherwise_configured",
    f"{POLICIES}.can_be_overridden_by_explicits",
    f"{POLICIES}.fluent_interface_overrides_policies",
    "DocumentDbTests.document_policies_for_metadata.document_policy_for_metadata_all_enabled",
)
def test_registration_comes_first() -> None:
    defaults = DocumentDefaults(soft_deleted=True, concurrency=Concurrency.OPTIMISTIC, metadata=True)
    registry = DocumentRegistry(StoreOptions(document_defaults=defaults))
    registry.register(Special, soft_deleted=False, concurrency=Concurrency.NONE, metadata=False)
    plain, special = registry.mapping_for(Plain), registry.mapping_for(Special)
    assert (plain.soft_deleted, plain.concurrency, len(plain.metadata)) == (True, Concurrency.OPTIMISTIC, 5)
    assert (special.soft_deleted, special.concurrency, len(special.metadata)) == (False, Concurrency.NONE, 0)


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"defaults_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        document_defaults=DocumentDefaults(informational=False),
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        yield store


@pytest.mark.baseline(
    "DocumentDbTests.when_disabling_informational_schema_everywhere.typical_documents_do_not_have_metadata",
    "DocumentDbTests.when_disabling_informational_schema_everywhere.explicit_rules_on_specific_documents_win",
)
async def test_without_informational_columns(store: DocumentStore) -> None:
    p = fields(Plain)
    await store.bulk_insert([Plain(id=1), Plain(id=2)])
    await store.bulk_insert([Plain(id=2, text="b"), Plain(id=3)], mode=BulkInsertMode.OVERWRITE_EXISTING)
    async with store.lightweight_session() as session:
        session.store(Plain(id=1, text="a"))
        session.update(Plain(id=3, text="c"))
        await session.save_changes()
        session.patch(Plain, 1).set(p.text, "patched")
        await session.save_changes()
        assert await session.query(Plain).order_by(p.id).select(p.text).to_list() == ["patched", "b", "c"]
        metadata = await session.metadata_for(Plain(id=1))
        assert metadata is not None
        assert (metadata.last_modified, metadata.version) == (None, None)
        with pytest.raises(ConfigurationError, match="does not record when documents are changed"):
            session.query(Plain).modified_since(datetime.now(UTC))


async def test_what_is_needed_stays(store: DocumentStore) -> None:
    store.documents.register(Special, concurrency=Concurrency.OPTIMISTIC)
    store.documents.register(Plain, indexes=[Index(Metadata.LAST_MODIFIED)])
    async with store.lightweight_session() as session:
        session.store(Special(id=1), Timed(id=1), Plain(id=1))
        await session.save_changes()
        assert (await session.load(Timed, 1) or Timed(id=0)).changed is not None
        assert await session.query(Plain).modified_since(datetime(2020, 1, 1, tzinfo=UTC)).count() == 1
    async with store.lightweight_session() as session:
        session.store(Special(id=1))
        with pytest.raises(ConcurrencyError):
            await session.save_changes()
    with pytest.raises(ConfigurationError, match="must be `informational`"):
        store.documents.register(Revised, partition_by=RangePartitions("size", {"small": (0, 9)}))


class Parcel(BaseModel):
    id: int
    status: str | None = "new"
    weight: Decimal = Decimal(1)


@pytest.mark.baseline(
    "DocumentDbTests.duplicated_field.can_insert_document_with_duplicated_field_with_not_null_constraint",
    "DocumentDbTests.duplicated_field.can_insert_document_with_duplicated_field_with_null_constraint",
    "DocumentDbTests.duplicated_field.can_override_with_MartenRegistry",
)
async def test_columns_of_another_type(store: DocumentStore) -> None:
    status = Duplicate("status", type="varchar(5)", not_null=True)
    store.documents.register(Parcel, duplicated=[status, Duplicate("weight", type="numeric(6,2)")])
    p = fields(Parcel)
    async with store.lightweight_session() as session:
        session.store(Parcel(id=1), Parcel(id=2, status="sent", weight=Decimal("2.5")))
        await session.save_changes()
        assert await session.query(Parcel).where(p.status == "sent", p.weight > 2).select(p.id).to_list() == [2]
        for wrong, error in (
            (Parcel(id=3, status=None), psycopg.errors.NotNullViolation),
            (Parcel(id=3, status="too long"), psycopg.errors.StringDataRightTruncation),
        ):
            session.store(wrong)
            with pytest.raises(error):
                await session.save_changes()
            session.eject_all_pending_changes()
    with pytest.raises(ConfigurationError, match="not the type of a column"):
        Duplicate("status", type="text; drop table x")


class Failing(Subscription):
    name = "failing"
    event_types = (Added,)

    @override
    async def process_events(
        self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
    ) -> None:
        for event in page.events:
            controller.record_dead_letter_event(event, ValueError("no"))


async def test_snapshots_without_informational_columns(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"defaults_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        stream_identity=StreamIdentity.STRING,
        document_defaults=DocumentDefaults(informational=False, concurrency=Concurrency.OPTIMISTIC),
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.events.register(Added)
        store.projections.snapshot(Total, SnapshotLifecycle.INLINE)
        for _ in range(2):
            async with store.lightweight_session() as session:
                session.events.append("a", Added(amount=2))
                await session.save_changes()
        async with store.query_session() as session:
            assert await session.load(Total, "a") == Total(id="a", amount=4)


async def test_dead_letters_follow(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"defaults_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        document_defaults=DocumentDefaults(informational=False, soft_deleted=True, partition_by_deletion=True),
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.events.register(Added)
        store.projections.subscribe(Failing())
        async with store.lightweight_session() as session:
            session.events.append(uuid4(), Added(amount=2))
            await session.save_changes()
        async with store.projection_daemon() as daemon:
            await daemon.catch_up()
        async with store.query_session() as session:
            letters = await session.query(DeadLetterEvent).to_list()
            assert [letter.projection_name for letter in letters] == ["failing"]
        assert not await store.storage.create_migration()
