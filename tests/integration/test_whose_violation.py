"""Only a second event with one version in a stream means that somebody else was faster."""

from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamVersionError,
    TenancyStyle,
)
from pymarten.events.model import PendingStream
from pymarten.events.operations import _translate
from tests.database import MartenDatabases

INDEXES = "EventSourcingTests.event_schema_regressions"


class Counted(BaseModel):
    pass


class Person(BaseModel):
    id: UUID
    stream_id: UUID
    version: int


@pytest.fixture(params=["plain", "archived", "by tenant", "tenants, archived"])
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    by_tenant = request.param == "by tenant"
    options = StoreOptions(
        schema=f"violation_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED if "tenant" in request.param else TenancyStyle.SINGLE,
        partition_events_by_tenant=by_tenant,
        partition_archived_streams="archived" in request.param,
        unique_event_ids=True,
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        if by_tenant:
            await store.storage.add_tenants(["acme"])
        yield store


@pytest.mark.baseline(
    f"{INDEXES}.a_violation_of_the_version_guard_is_transformed",
    f"{INDEXES}.the_other_unique_index_on_mt_events_is_left_alone",
    f"{INDEXES}.unrelated_failures_are_left_alone",
)
@pytest.mark.parametrize("archived", [False, True])
async def test_errors_of_the_database(
    store: DocumentStore, marten_databases: MartenDatabases, *, archived: bool
) -> None:
    stream, tenant = uuid4(), "acme" if store.options.tenancy is TenancyStyle.CONJOINED else None
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.start_stream(stream, Counted(), Counted())
        session.store(Person(id=stream, stream_id=stream, version=1))
        await session.save_changes()
        if archived:
            session.events.archive_stream(stream)
            await session.save_changes()

    async def fail(statement: str) -> psycopg.DatabaseError:
        """Raises what PostgreSQL says about its own indexes, whatever names the partitions gave them."""
        query = sql.SQL(statement).format(s=sql.Identifier(store.options.schema))
        async with await psycopg.AsyncConnection.connect(marten_databases.empty()) as connection:
            with pytest.raises(psycopg.errors.IntegrityError) as caught:
                await connection.execute(query)
            await connection.rollback()
        return caught.value

    again = (
        "insert into {s}.mt_events (seq_id, id, stream_id, version, data, type, timestamp, tenant_id, mt_dotnet_type,"
        " is_archived) select seq_id + 100, %s, stream_id, %s, data, type, timestamp, tenant_id, mt_dotnet_type,"
        " is_archived from {s}.mt_events where version = 1"
    )
    pending = PendingStream(stream, expected_version=2)
    new = PendingStream(stream, is_new=True)
    name = tenant or "*DEFAULT*"

    taken = await fail(again % ("gen_random_uuid()", "2"))
    assert isinstance(taken, psycopg.errors.UniqueViolation)
    assert isinstance(_translate(taken, pending, name), StreamVersionError)
    assert isinstance(_translate(taken, new, name), StreamAlreadyExistsError)

    others = [
        again % ("id", "3"),
        "insert into {s}.mt_doc_person select * from {s}.mt_doc_person",
        "update {s}.mt_events set data = null",
    ]
    for statement in others:
        assert _translate(await fail(statement), pending, name) is None
