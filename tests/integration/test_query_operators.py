"""Text conditions, sums and orders, compared with what Python makes of the same documents. From ``LinqTests``."""

from collections.abc import AsyncIterator, Callable
from decimal import Decimal
from enum import Enum
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel
from sqlalchemy import func

from pymarten import AutoCreate, DocumentStore, EnumStorage, JsonOptions, QuerySession, StoreOptions
from tests.database import MartenDatabases
from tests.loose import fields

STRINGS = "LinqTests.string_filtering"
SUMS = "LinqTests.aggregate_functions"
NAMES = "LinqTests.using_dynamic_props"


class Color(Enum):
    RED = 0
    BLUE = 1


class User(BaseModel):
    id: UUID
    first_name: str
    last_name: str = ""
    nickname: str | None = None
    number: int = 0
    maybe: int | None = None
    price: Decimal = Decimal(0)
    color: Color | None = None


u = fields(User)
USERS = [
    User(id=uuid4(), first_name="Beeblebrox", nickname="", number=3, price=Decimal("1.1"), color=Color.BLUE),
    User(id=uuid4(), first_name="Bee", nickname="   ", number=-5, maybe=2, price=Decimal("2.2")),
    User(id=uuid4(), first_name="Zaphod", nickname="Zaph", number=42, maybe=8, color=Color.RED),
    User(id=uuid4(), first_name="Zap", nickname=None, last_name="DOMAIN\\TEST_USER", price=Decimal("3.3")),
    User(id=uuid4(), first_name="z%p", last_name="domain_test_user"),
]


@pytest.fixture(params=EnumStorage)
async def session(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[QuerySession]:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, json=JsonOptions(enums=request.param))
    async with DocumentStore(marten_databases.new(None), options) as store:
        await store.bulk_insert(USERS)
        async with store.query_session() as session:
            yield session


def folded(user: User) -> str:
    return user.first_name.casefold()


@pytest.mark.baseline(
    *(
        f"{STRINGS}.{name}"
        for name in (
            "CanQueryByEquals",
            "CanQueryByNotEquals",
            "CanQueryByContains",
            "CanQueryByNotContains",
            "CanQueryByStartsWith",
            "CanQueryByNotStartsWith",
            "CanQueryByEndsWith",
            "CanQueryByNotEndsWith",
            "CanMixContainsAndNotContains",
            "CanMixNotEndsWithWithNotIsNullOrEmpty",
            "CanMixStartsWithAndIsNullOrWhiteSpace",
            "can_search_case_insensitive_with_StringComparison",
            "can_search_string_with_back_slash_case_insensitive_with_StringComparison",
        )
    ),
    "LinqTests.string_matching_regressions.ignore_case_with_percentage_wildcard_should_not_impact_results",
    "LinqTests.string_matching_regressions.ignore_case_with_underscore_wildcard_should_not_impact_results",
    "LinqTests.string_matching_regressions.wildcard_in_the_value_does_not_match_other_strings",
    "LinqTests.string_matching_regressions.value_with_special_characters_matches_itself",
    "LinqTests.string_matching_regressions.whitespace_only_value_is_null_or_white_space",
)
async def test_text(session: QuerySession) -> None:
    cases: list[tuple[Any, Callable[[User], bool]]] = []
    for text in ("zap", "Zap", "hod", "HOD", "z%p", "%", "_", ""):
        low = text.casefold()

        def add(condition: Any, test: Callable[[User, str, str], bool], text: str = text, low: str = low) -> None:  # noqa: ANN401
            cases.append((condition, lambda user: test(user, text, low)))
            cases.append((~condition, lambda user: not test(user, text, low)))

        add(u.first_name == text, lambda user, text, _: user.first_name == text)
        add(func.lower(u.first_name) == low, lambda user, _, low: folded(user) == low)
        add(u.first_name.contains(text, autoescape=True), lambda user, text, _: text in user.first_name)
        add(u.first_name.icontains(text, autoescape=True), lambda user, _, low: low in folded(user))
        add(u.first_name.startswith(text, autoescape=True), lambda user, text, _: user.first_name.startswith(text))
        add(u.first_name.istartswith(text, autoescape=True), lambda user, _, low: folded(user).startswith(low))
        add(u.first_name.endswith(text, autoescape=True), lambda user, text, _: user.first_name.endswith(text))
        add(u.first_name.iendswith(text, autoescape=True), lambda user, _, low: folded(user).endswith(low))
        blank = func.trim(func.coalesce(u.nickname, "")) == ""
        add(
            blank & u.first_name.istartswith(text, autoescape=True),
            lambda user, _, low: not (user.nickname or "").strip() and folded(user).startswith(low),
        )
        add(
            func.coalesce(u.nickname, "") != "",
            lambda user, *_: bool(user.nickname),
        )
    name = "domain\\test_user"
    cases.append((func.lower(u.last_name) == name, lambda user: user.last_name.casefold() == name))
    for number, (condition, test) in enumerate(cases):
        found = {user.first_name for user in await session.query(User).where(condition).to_list()}
        assert found == {user.first_name for user in USERS if test(user)}, (number, str(condition))


@pytest.mark.baseline(
    *(
        f"{SUMS}.{name}"
        for name in (
            "get_max",
            "get_max_async",
            "get_min",
            "get_min_async",
            "get_average",
            "get_average_async",
            "sum_without_any_where",
            "sum_without_any_where_async",
            "sum_with_nullable",
            "sum_with_nullable_async",
            "get_sum_of_integers",
            "get_sum_of_decimals",
            "get_sum_of_empty_table",
            "get_sum_of_integers_with_where",
            "get_sum_of_integers_with_where_async",
            "get_sum_of_integers_with_where_with_nullable_enum",
        )
    )
)
async def test_sums(session: QuerySession) -> None:
    query = session.query(User)
    numbers = [user.number for user in USERS]
    assert (await query.max(u.number), await query.min(u.number)) == (max(numbers), min(numbers))
    assert await query.average(u.number) == sum(numbers) / len(numbers)
    assert await query.sum(u.number) == sum(numbers)
    assert await query.sum(u.maybe) == 10  # Those without a number do not count,
    assert await query.average(u.maybe) == 5  # and are not zero either.
    assert await query.sum(u.price) == Decimal("6.6")
    assert await query.where(u.number < 4).sum(u.number) == -2
    assert await query.where(u.color.is_not(None)).sum(u.number) == 45
    assert await query.where(u.color == Color.RED).sum(u.number) == 42
    assert await query.where(u.number > 100).sum(u.number) == 0
    assert await query.where(u.number > 100).max(u.number) is None


@pytest.mark.baseline(
    *(
        f"{NAMES}.{name}"
        for name in (
            "batch_order_by",
            "batch_order_by_descending",
            "order_by_multiple_props",
            "batch_order_by_multiple_props",
            "order_by_then_by",
            "batch_order_by_then_by",
            "order_by_descending_then_by",
            "batch_order_by_descending_then_by",
        )
    ),
    "LinqTests.ordering_regressions.order_by_several_property_names_keeps_them_in_order",
)
async def test_orders_by_names(session: QuerySession) -> None:
    """Such as from the parameters of a web request."""

    def in_order(*names: str) -> Any:  # noqa: ANN401
        keys = [getattr(u, name.removeprefix("-")) for name in names]
        return session.query(User).order_by(
            *(key.desc() if name.startswith("-") else key for name, key in zip(names, keys, strict=True))
        )

    queries = in_order("price", "number"), in_order("-price", "number"), in_order("-number", "price")
    expected = (
        sorted(USERS, key=lambda user: (user.price, user.number)),
        sorted(USERS, key=lambda user: (-user.price, user.number)),
        sorted(USERS, key=lambda user: (-user.number, user.price)),
    )
    for query, users in zip(queries, expected, strict=True):
        assert await query.to_list() == users
    assert await session.batch(*(query.to_list() for query in queries)) == expected
    with pytest.raises(AttributeError, match="nope"):
        in_order("nope")
