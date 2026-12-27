"""Every test here runs for each supported event store configuration."""

from uuid import uuid4

import pytest

from pymarten import StoreOptions, StreamIdentity, TenancyStyle
from pymarten.errors import StreamId
from tests.database import MartenDatabases

CONFIGURATIONS = [
    pytest.param(StoreOptions(stream_identity=identity, tenancy=tenancy), id=f"{identity.name}-{tenancy.name}".lower())
    for identity in StreamIdentity
    for tenancy in TenancyStyle
]


@pytest.fixture(params=CONFIGURATIONS)
def options(request: pytest.FixtureRequest) -> StoreOptions:
    options: StoreOptions = request.param
    return options


@pytest.fixture
def conninfo(marten_databases: MartenDatabases, options: StoreOptions) -> str:
    return marten_databases.for_options(options)


@pytest.fixture
def tenant(options: StoreOptions) -> str | None:
    return "acme" if options.tenancy is TenancyStyle.CONJOINED else None


@pytest.fixture
def stream_id(options: StoreOptions) -> StreamId:
    return new_stream_id(options)


def new_stream_id(options: StoreOptions) -> StreamId:
    return uuid4() if options.stream_identity is StreamIdentity.GUID else f"order-{uuid4().hex}"
