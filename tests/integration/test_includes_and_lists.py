"""Documents that come along with others, and lists of values as columns and in conditions."""

from abc import ABC
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field, computed_field

from pymarten import AutoCreate, Casing, DocumentStore, Duplicate, JsonOptions, StoreOptions, TenancyStyle
from tests.database import MartenDatabases
from tests.loose import fields

PROJECT = "DocumentDbTests"


def marks(group: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"{PROJECT}.{group}.{name}" for name in names))


class Item(BaseModel, ABC):
    id: UUID = Field(default_factory=uuid4)


class Product(Item):
    name: str = ""


class Subscription(Item):
    months: int = 0


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""


class Order(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    item_id: UUID
    user_id: UUID


class UserState(BaseModel):
    id: UUID
    state: str


class CardRole(BaseModel):
    role_id: UUID


class RateCard(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    roles: list[CardRole] = []

    @computed_field
    def role_ids(self) -> list[UUID]:
        return [role.role_id for role in self.roles]


class Tagged(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    tags: list[str] = []
    numbers: list[int] = []
    guids: list[UUID] = []
    ratio: float = 0


@pytest.fixture(params=Casing)
def options(request: pytest.FixtureRequest) -> StoreOptions:
    json = JsonOptions(casing=request.param)
    return StoreOptions(schema=f"included_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, json=json)


@marks("include_regressions", "can_make_the_query", "can_issue_query_on_doc_hierarchy_with_include")
async def test_classes_of_a_hierarchy(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Item, subclasses=[Product, Subscription])
        user, product, subscription = User(name="a"), Product(name="b"), Subscription(months=3)
        orders = [Order(item_id=item.id, user_id=user.id) for item in (product, subscription)]
        async with store.lightweight_session() as session:
            session.store(user, product, subscription, *orders)
            await session.save_changes()
            o, products, items = fields(Order), list[Product](), list[Item]()
            users: list[User] = []
            query = session.query(Order).include(Product, products, on=o.item_id).include(User, users, on=o.user_id)
            assert await query.where(o.id == orders[0].id).one_or_none() == orders[0]
            assert (products, users) == ([product], [user])
            products.clear()
            found = await session.query(Order).include(Product, products, on=o.item_id).to_list()
            assert (len(found), products) == (2, [product])
            await session.query(Order).include(Item, items, on=o.item_id).to_list()
            assert sorted(items, key=lambda item: type(item).__name__) == [product, subscription]


@marks("include_regressions", "multi_tenant_query_with_include_should_work")
async def test_documents_of_one_tenant(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    async with DocumentStore(marten_databases.empty(), options) as store:
        for model in (User, UserState):
            store.documents.register(model, tenancy=TenancyStyle.CONJOINED)
        user = User(name="Alex")
        for tenant in ("one", "two"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(user, UserState(id=user.id, state=tenant))
                await session.save_changes()
        async with store.query_session(tenant="one") as query:
            states: dict[UUID, UserState] = {}
            u = fields(User)
            page = await query.query(User).include(UserState, states, on=u.id).order_by(u.id).to_page(1, 10)
            assert list(page.items) == [user]
            assert states == {user.id: UserState(id=user.id, state="one")}


@marks("include_regressions", "includes_should_work")
async def test_a_list_of_ids_that_is_computed(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    async with DocumentStore(marten_databases.empty(), options) as store:
        roles = [User(name=name) for name in ("Admin", "Super", "Auditor", "Other")]
        card = RateCard(roles=[CardRole(role_id=role.id) for role in roles[:3]])
        async with store.lightweight_session() as session:
            session.store(*roles, card)
            await session.save_changes()
            found: dict[UUID, User] = {}
            on = fields(RateCard).role_ids
            assert await session.query(RateCard).include(User, found, on=on).to_list() == [card]
            assert found == {role.id: role for role in roles[:3]}


@marks(
    "duplicated_field_shared_store_regressions",
    "let_it_work",
    "can_create_for_array",
    "can_create_for_list",
    "can_insert_new_docs",
)
@marks(
    "querying_shared_store_regressions",
    "query_collection_property_before_querying_against_collection_of_values",
    "query_collection_of_values_before_querying_against_collection_property",
    "query_collection_of_values_works_on_its_own",
    "query_collection_property_works_on_its_own",
)
async def test_lists(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Tagged, duplicated=[Duplicate("tags", type="varchar[]"), "numbers", "ratio"])
        user, t = User(name="a"), fields(Tagged)
        full = Tagged(tags=["a", "b"], numbers=[1, 3, 5], guids=[user.id, UUID(int=0)], ratio=123.45)
        async with store.lightweight_session() as session:
            session.store(user, User(name="b"), full, Tagged())
            await session.save_changes()
            assert await session.load(Tagged, full.id) == full
            columns = await session.query_rows(
                (list[str], list[int], float), t"select tags, numbers, ratio from {Tagged} where id = {full.id}"
            )
            assert columns == [(["a", "b"], [1, 3, 5], 123.45)]
            for condition in (t.guids.contains(user.id), t.tags.contains("a"), t.numbers.contains(3), t.ratio > 100):
                assert await session.query(Tagged).where(condition).to_list() == [full]
                assert await session.query(User).where(fields(User).id.in_(full.guids)).to_list() == [user]
