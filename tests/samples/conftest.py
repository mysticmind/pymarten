import pytest

from pymarten import AutoCreate, StoreOptions
from tests.database import MartenDatabases


@pytest.fixture
def dsn(marten_databases: MartenDatabases) -> str:
    """An empty database for one sample."""
    return marten_databases.new(None)


@pytest.fixture
def options() -> StoreOptions:
    return StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
