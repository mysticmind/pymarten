"""Stores for the ported suites, one for each kind of configuration they need."""

from collections.abc import AsyncIterator
from uuid import uuid4

import pytest

from pymarten import AutoCreate, DocumentStore, StoreOptions, StreamIdentity, TagStorage, TenancyStyle
from tests.compliance.tagging import TagStores
from tests.database import MartenDatabases


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(marten_databases.for_options(StoreOptions())) as store:
        yield store


@pytest.fixture
async def metadata_store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(marten_databases.for_options(StoreOptions(), metadata=True)) as store:
        yield store


@pytest.fixture
async def string_store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(stream_identity=StreamIdentity.STRING)
    async with DocumentStore(marten_databases.for_options(options), options) as store:
        yield store


@pytest.fixture
async def conjoined_store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(tenancy=TenancyStyle.CONJOINED)
    async with DocumentStore(marten_databases.for_options(options), options) as store:
        yield store


@pytest.fixture
async def documents(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    """A store with a schema of its own, which it creates itself."""
    options = StoreOptions(schema=f"documents_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.empty(), options) as store:
        yield store


@pytest.fixture(params=list(TagStorage), ids=lambda storage: storage.name.lower())
def tag_stores(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> TagStores:
    return TagStores(marten_databases.empty(), request.param)
