"""Conditions on value types, which are stored as the bare value that they hold. From ``LinqTests``."""

from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import AutoCreate, DocumentStore, StoreOptions
from tests.database import MartenDatabases
from tests.loose import fields

CUSTOM = "LinqTests.where_clause_custom_store_regressions"
PER_STORE = "LinqTests.Bug_6336_value_type_registration_is_per_store"
ONE_OF = "LinqTests.is_one_of_operator"


class Email(RootModel[str], frozen=True):
    pass


class Room(RootModel[int], frozen=True):
    pass


class Key(RootModel[UUID], frozen=True):
    pass


class Guest(BaseModel):
    id: int
    email: Email
    previous: Email | None = None
    room: Room
    key: Key
    plain: UUID


class Roster(BaseModel):
    id: int
    guests: list[Guest] = []
    emails: list[Email] = []


ALICE = Guest(
    id=1, email=Email("alice@a.com"), previous=Email("alice@old.com"), room=Room(265), key=Key(uuid4()), plain=uuid4()
)
BOB = Guest(id=2, email=Email("bob@b.com"), room=Room(101), key=Key(uuid4()), plain=uuid4())
CARL = Guest(id=3, email=Email("carl@c.com"), room=Room(20), key=Key(uuid4()), plain=uuid4())
ROSTERS = [
    Roster(id=1, guests=[ALICE, BOB], emails=[ALICE.email, BOB.email]),
    Roster(id=2, guests=[CARL], emails=[CARL.email]),
    Roster(id=3),
]
g, r = fields(Guest), fields(Roster)


@pytest.fixture(params=[False, True], ids=["json", "columns"])
async def store(request: pytest.FixtureRequest, marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(marten_databases.new(None), StoreOptions(auto_create=AutoCreate.ALL)) as store:
        names = ["email", "previous", "room", "key", "plain"]
        store.documents.register(Guest, duplicated=names if request.param else [])
        async with store.lightweight_session() as session:
            session.store(ALICE, BOB, CARL, *ROSTERS)
            await session.save_changes()
        yield store


def _case(name: str, condition: Any, expected: list[int], *tests: str) -> Any:  # noqa: ANN401
    marks = [pytest.mark.baseline(*tests)] if tests else []
    return pytest.param(condition, expected, id=name, marks=marks)


@pytest.mark.parametrize(
    ("condition", "expected"),
    [
        _case(
            "equal",
            g.email == Email("alice@a.com"),
            [1],
            f"{CUSTOM}.equality_on_a_value_its_converter_writes_bare",
            f"{CUSTOM}.equality_on_a_value_without_a_converter",
            f"{CUSTOM}.a_registered_value_type_still_queries_as_its_value",
        ),
        _case("of another", g.email == BOB.email, [2], f"{CUSTOM}.equality_on_a_member_of_another_object"),
        _case(
            "different",
            g.email != ALICE.email,
            [2, 3],
            f"{CUSTOM}.inequality_on_a_value_its_converter_writes_bare",
        ),
        _case("number", g.room == Room(265), [1], f"{CUSTOM}.equality_on_a_number_its_converter_writes_bare"),
        _case("maybe", g.previous == Email("alice@old.com"), [1], f"{CUSTOM}.equality_and_null_on_a_nullable_value"),
        _case("none", g.previous.is_(None), [2, 3]),
        _case("bare value", g.email == "bob@b.com", [2]),
        _case("order of numbers", g.room > Room(99), [1, 2]),
        _case("order of texts", g.email > Email("b"), [2, 3]),
        _case("one of", g.email.in_([ALICE.email, CARL.email]), [1, 3]),
        _case("not one of", g.email.not_in([ALICE.email, CARL.email]), [2]),
        _case("one of keys", g.key.in_([ALICE.key, BOB.key]), [1, 2]),
        _case("key", g.key == CARL.key, [3]),
        _case("uuids", g.plain.in_([ALICE.plain, BOB.plain]), [1, 2], f"{ONE_OF}.can_query_against_guids"),
        _case(
            "other uuids",
            ~g.plain.in_((ALICE.plain, BOB.plain)),
            [3],
            f"{ONE_OF}.can_query_against_guids_with_not_operator",
        ),
        _case("part", g.email.contains("@b"), [2]),
    ],
)
async def test_values(store: DocumentStore, condition: Any, expected: list[int]) -> None:  # noqa: ANN401
    async with store.query_session() as session:
        assert await session.query(Guest).where(condition).order_by(g.id).select(g.id).to_list() == expected


@pytest.mark.parametrize(
    ("condition", "expected"),
    [
        _case(
            "equal",
            r.guests.any(lambda guest: guest.email == BOB.email),
            [1],
            f"{CUSTOM}.equality_inside_a_child_collection",
        ),
        _case("order", r.guests.any(lambda guest: guest.room < Room(50)), [2]),
        _case("one of", r.guests.any(lambda guest: guest.room.in_([Room(20), Room(101)])), [1, 2]),
        _case("key", r.guests.any(lambda guest: guest.key == CARL.key), [2]),
        _case("none", r.guests.any(lambda guest: guest.previous.is_(None)), [1, 2]),
        _case("holds", r.emails.contains(CARL.email), [2]),
        _case("holds all", r.emails.contains_all([ALICE.email, BOB.email]), [1]),
        _case("is", r.emails.any(lambda email: email == ALICE.email), [1]),
        _case("within", r.emails.is_subset_of([CARL.email]), [2, 3]),
    ],
)
async def test_values_in_lists(store: DocumentStore, condition: Any, expected: list[int]) -> None:  # noqa: ANN401
    async with store.query_session() as session:
        assert await session.query(Roster).where(condition).order_by(r.id).select(r.id).to_list() == expected


@pytest.mark.baseline(f"{PER_STORE}.a_registered_value_type_still_orders_as_its_value_in_its_own_store")
async def test_order_and_selection(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Guest).order_by(g.room)
        assert await query.select(g.room).to_list() == [Room(20), Room(101), Room(265)]
        assert await query.select(g.email, g.previous).first() == (CARL.email, None)
        assert await session.query(Guest).max(g.room) == Room(265)
        assert await session.query(Guest).select(g.email).distinct().count() == 3
