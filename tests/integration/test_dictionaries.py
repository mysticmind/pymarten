"""Queries about the keys and values of dictionaries."""

from enum import IntEnum
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import AutoCreate, ConfigurationError, DocumentStore, StoreOptions, each, fields
from tests.database import MartenDatabases

USAGE = "LinqTests.dictionary_usage"


class Size(IntEnum):
    SMALL = 1
    LARGE = 2


class Offer(BaseModel):
    name: str
    price: int


class Shop(BaseModel):
    id: int
    prices: dict[str, int] = {}
    groups: dict[UUID, set[UUID]] = {}
    offers: dict[int, Offer] = {}
    stock: dict[Size, int] = {}


@pytest.mark.baseline(
    f"{USAGE}.playing",
    f"{USAGE}.dict_guid_can_query_using_containskey",
    f"{USAGE}.query_against_values",
    f"{USAGE}.select_many_against_the_Keys",
    f"{USAGE}.select_many_against_the_values",
    f"{USAGE}.select_many_with_wheres_and_order_by_on_values",
    f"{USAGE}.selecting_into_a_dictionary",
)
async def test_keys_and_values(marten_databases: MartenDatabases) -> None:
    group, member = uuid4(), uuid4()
    first = Shop(
        id=1,
        prices={"b": 5, "a": 7, "it's": 5},
        groups={group: {member, uuid4()}},
        offers={7: Offer(name="cheap", price=1), 12: Offer(name="dear", price=90)},
        stock={Size.LARGE: 3},
    )
    second = Shop(id=2, prices={"a": 1}, offers={7: Offer(name="none", price=2)})
    s = fields(Shop)
    options = StoreOptions(schema=f"dictionaries_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        async with store.lightweight_session() as session:
            session.store(first, second, Shop(id=3))
            await session.save_changes()
            with pytest.raises(ConfigurationError, match="not its keys or values"):
                session.patch(Shop, 1).set(s.prices.values(), [1])
            session.eject_all_pending_changes()
        async with store.query_session() as session:
            for condition, expected in [
                (s.groups.has_key(group), [1]),
                (s.groups.keys().contains(group), [1]),
                (s.groups.keys().any(lambda key: key == group), [1]),
                (s.groups.values().any(lambda members: members.contains(member)), [1]),
                (s.offers.keys().contains(12), [1]),
                (s.offers.keys().max() > 7, [1]),
                (s.offers.values().any(lambda offer: offer.price < 3), [1, 2]),
                (s.offers.values().sum(lambda offer: offer.price) > 50, [1]),
                (s.stock.has_key(Size.LARGE), [1]),
                (s.stock.values().sum() == 3, [1]),
                (s.prices.any(), [1, 2]),
                (~s.prices.any(), [3]),
            ]:
                found = await session.query(Shop).where(condition).order_by(s.id).select(s.id).to_list()
                assert found == expected

            key, price = each(s.prices.keys()), each(s.prices.values())
            keys = session.query(Shop).join(key).order_by(key, s.id).select(key, s.id)
            assert await keys.to_list() == [("a", 1), ("a", 2), ("b", 1), ("it's", 1)]
            prices = session.query(Shop).join(price).where(price == 5).select(price)
            assert await prices.to_list() == [5, 5]
            offer = each(s.offers.values())
            names = session.query(Shop).join(offer).where(offer.price > 1).order_by(offer.name).select(offer.name)
            assert await names.to_list() == ["dear", "none"]
            entries = session.query(Shop).order_by(s.id).select(s.id, s.prices.values(), s.offers.keys())
            assert [(n, sorted(values), sorted(numbers)) for n, values, numbers in await entries.to_list()] == [
                (1, [5, 5, 7], [7, 12]),
                (2, [1], [7]),
                (3, [], []),
            ]

    with pytest.raises(ConfigurationError, match="an enum"):
        s.stock.keys()
    with pytest.raises(ConfigurationError, match="no positions"):
        s.prices.values()[0]
