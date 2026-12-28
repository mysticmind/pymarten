"""Finding documents and events by what the session said about itself, from ``DocumentDbTests``."""

from collections.abc import AsyncIterator
from itertools import product
from typing import Annotated, Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    Metadata,
    StoreOptions,
    StreamIdentity,
)
from tests.database import MartenDatabases
from tests.loose import fields

DOCUMENTS = "DocumentDbTests.document_diagnostics_metadata_filter_tests"
EVENTS = "DocumentDbTests.event_diagnostics_metadata_filter_tests"
COMBINATIONS = list(product((None, "c0"), (None, "u0"), (None, "n0")))
MATRIX = list(product(("c0", "c1"), ("u0", "u1"), ("n0", "n1")))
COLUMNS = {
    "correlation_id": Metadata.CORRELATION_ID,
    "causation_id": Metadata.CAUSATION_ID,
    "user_name": Metadata.LAST_MODIFIED_BY,
}


class Measured(BaseModel):
    number: int


class Paper(BaseModel):
    id: UUID
    number: int
    correlation_id: Annotated[str | None, Metadata.CORRELATION_ID] = None
    causation_id: Annotated[str | None, Metadata.CAUSATION_ID] = None
    user_name: Annotated[str | None, Metadata.LAST_MODIFIED_BY] = None


e, p = fields(Event), fields(Paper)
STREAM = "matrix"


def expected(wanted: tuple[str | None, ...]) -> list[int]:
    matches = (all(want in (None, has) for want, has in zip(wanted, row, strict=True)) for row in MATRIX)
    return [number for number, match in enumerate(matches) if match]


def conditions(source: Any, wanted: tuple[str | None, ...]) -> list[Any]:  # noqa: ANN401
    return [getattr(source, name) == value for name, value in zip(COLUMNS, wanted, strict=True) if value is not None]


async def fill(store: DocumentStore) -> None:
    for number, (correlation, causation, user) in enumerate(MATRIX):
        async with store.lightweight_session() as session:
            session.metadata.correlation_id = correlation
            session.metadata.causation_id = causation
            session.metadata.last_modified_by = user
            session.store(Paper(id=uuid4(), number=number))
            session.events.append(STREAM, Measured(number=number))
            await session.save_changes()


def options(recorded: frozenset[Metadata]) -> StoreOptions:
    return StoreOptions(
        schema=f"matrix_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        stream_identity=StreamIdentity.STRING,
        event_metadata=recorded,
    )


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(marten_databases.empty(), options(frozenset(COLUMNS.values()))) as store:
        store.events.register(Measured)
        await fill(store)
        yield store


@pytest.mark.baseline(
    f"{DOCUMENTS}.every_filter_combo_returns_the_expected_subset",
    f"{DOCUMENTS}.IdEquals_and_metadata_filters_compose_with_AND",
    f"{DOCUMENTS}.filter_on_an_unmatched_value_returns_zero_rows",
)
async def test_documents(store: DocumentStore) -> None:
    async with store.query_session() as session:
        for wanted in COMBINATIONS:
            page = await session.query(Paper).where(*conditions(p, wanted)).order_by(p.number).to_page(1, 50)
            assert [paper.number for paper in page.items] == expected(wanted)
            assert page.total == len(expected(wanted))
        assert await session.query(Paper).where(p.correlation_id == "nobody").count() == 0
        first = await session.query(Paper).where(p.number == 0).one()
        itself = session.query(Paper).where(p.id == first.id)
        assert await itself.where(*conditions(p, ("c0", "u0", "n0"))).to_list() == [first]
        assert await itself.where(p.correlation_id == "c1").count() == 0


@pytest.mark.baseline(
    f"{EVENTS}.every_filter_combo_returns_the_expected_subset",
    f"{EVENTS}.existing_EventTypeName_and_StreamKey_filters_compose_with_AND_metadata_filters",
    f"{EVENTS}.filter_on_an_unmatched_value_returns_zero_events",
)
async def test_events(store: DocumentStore) -> None:
    async with store.query_session() as session:
        events = session.events.query_all_raw_events().order_by(e.sequence)
        for wanted in COMBINATIONS:
            page = await events.where(*conditions(e, wanted)).to_page(1, 50)
            assert [event.data.number for event in page.items] == expected(wanted)
            assert page.total == len(expected(wanted))
        assert await events.where(e.correlation_id == "nobody").count() == 0
        related = events.where(e.correlation_id == "c0")
        assert await related.where(e.type_name == "measured", e.stream_id == STREAM).count() == 4
        assert await related.where(e.type_name == "unheard_of").count() == 0
        assert await related.where(e.stream_id == "other").count() == 0


@pytest.mark.baseline(
    f"{EVENTS}.a_disabled_column_filter_alongside_enabled_ones_still_refuses_the_whole_query",
    f"{EVENTS}.filter_is_refused_by_name_when_causation_id_column_is_disabled",
    f"{EVENTS}.filter_is_refused_by_name_when_correlation_id_column_is_disabled",
    f"{EVENTS}.filter_is_refused_by_name_when_user_name_column_is_disabled",
)
@pytest.mark.parametrize("missing", COLUMNS)
async def test_events_without_a_column(marten_databases: MartenDatabases, missing: str) -> None:
    """Leaving out the condition would find too much."""
    recorded = frozenset(COLUMNS.values()) - {COLUMNS[missing]}
    async with DocumentStore(marten_databases.empty(), options(recorded)) as store:
        store.events.register(Measured)
        await fill(store)
        async with store.query_session() as session:
            events = session.events.query_all_raw_events()
            position = list(COLUMNS).index(missing)
            for wanted in COMBINATIONS:
                query = events.where(*conditions(e, wanted))
                if wanted[position] is None:
                    assert await query.count() == len(expected(wanted))
                else:
                    with pytest.raises(ConfigurationError, match=f"{missing} cannot be used here"):
                        await query.to_list()
