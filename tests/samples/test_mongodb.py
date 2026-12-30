"""Samples for the page about coming from MongoDB."""

from uuid import UUID, uuid7

import sqlalchemy
from pydantic import BaseModel, Field
from sqlalchemy import func

from pymarten import DocumentStore, GinIndex, Index, StoreOptions, col, desc, fields, not_


# region sample_mongodb_models
class Address(BaseModel):
    city: str


class Line(BaseModel):
    product: str
    quantity: int


class Customer(BaseModel):
    id: UUID = Field(default_factory=uuid7)  # Instead of an ObjectId. These sort by time as well.
    name: str
    age: int
    nickname: str | None = None
    address: Address | None = None
    tags: list[str] = []
    lines: list[Line] = []


# endregion

ALICE = Customer(
    name="Alice", age=41, address=Address(city="Berlin"), tags=["vip", "new"], lines=[Line(product="tea", quantity=5)]
)
BOB = Customer(name="Bob", age=17, nickname="Bobby", lines=[Line(product="tea", quantity=1)])
CAROL = Customer(name="Carol", age=30, nickname="Caz", address=Address(city="Paris"), tags=["new"])


async def test_coming_from_mongodb(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_mongodb_indexes
    # create_index("age"), create_index("name", unique=True), create_index("tags")
    store.documents.register(Customer, indexes=[Index("age"), Index("name", unique=True), GinIndex("tags")])
    # endregion
    async with store:
        # region sample_mongodb_store
        async with store.lightweight_session() as session:
            session.store(ALICE, BOB, CAROL)  # replace_one(..., upsert=True). For insert_many, use session.insert.
            await session.save_changes()  # All of them, or none.
        # endregion

        async with store.query_session() as reader:
            c = fields(Customer)

            async def names(*conditions: sqlalchemy.ColumnElement[bool] | bool) -> list[str]:
                return await reader.query(Customer).where(*conditions).order_by(c.name).select(c.name).to_list()

            # region sample_mongodb_find
            # find({"age": {"$gte": 18}, "tags": "vip"}).sort("name", -1).skip(0).limit(10)
            found = (
                await reader.query(Customer)
                .where(c.age >= 18, col(c.tags).contains("vip"))
                .order_by(desc(c.name))
                .offset(0)
                .limit(10)
                .to_list()
            )
            # endregion
            assert found == [ALICE]

            # Every line of the table on the page.
            assert await names(c.name == "Bob") == ["Bob"]
            assert await names(c.age > 20, c.age < 40) == ["Carol"]
            assert await names(col(c.name).in_(["Alice", "Bob"])) == ["Alice", "Bob"]
            assert await names((c.age < 18) | (c.name == "Alice")) == ["Alice", "Bob"]
            assert await names(not_(c.age < 18)) == ["Alice", "Carol"]
            assert await names(col(c.address).city == "Paris") == ["Carol"]
            assert await names(col(c.tags).contains_all(["vip", "new"])) == ["Alice"]
            assert await names(col(c.tags).length() == 1) == ["Carol"]
            assert await names(c.name.startswith("A")) == ["Alice"]

            # region sample_mongodb_elem_match
            # find({"lines": {"$elemMatch": {"product": "tea", "quantity": {"$gt": 2}}}})
            line_matches = col(c.lines).any(lambda line: (line.product == "tea") & (line.quantity > 2))
            tea = await reader.query(Customer).where(line_matches).to_list()
            # endregion
            assert tea == [ALICE]

            # region sample_mongodb_not_equal
            # In MongoDB, {"nickname": {"$ne": "Bobby"}} also finds those without a nickname. In SQL, it does not:
            others = await names(c.nickname != "Bobby")
            assert others == ["Carol"]
            # Say so, if you want them:
            others = await names((col(c.nickname) != "Bobby") | col(c.nickname).is_(None))
            assert others == ["Alice", "Carol"]
            # endregion

            # region sample_mongodb_aggregate
            # aggregate([{"$match": {"age": {"$gte": 18}}},
            #            {"$group": {"_id": "$address.city", "n": {"$sum": 1}, "oldest": {"$max": "$age"}}}])
            city = col(c.address).city
            groups = (
                await reader.query(Customer)
                .where(c.age >= 18)
                .group_by(city)
                .order_by(city)
                .select(city, func.count(), func.max(c.age))
                .to_list()
            )
            assert groups == [("Berlin", 1, 41), ("Paris", 1, 30)]
            # endregion

        async with store.lightweight_session() as session:
            # region sample_mongodb_update
            # update_one({"_id": id}, {"$set": {"name": "Alice K."}, "$inc": {"age": 1}, "$push": {"tags": "regular"}})
            session.patch(Customer, ALICE.id).set(c.name, "Alice K.").increment(c.age).append(c.tags, "regular")
            # update_many({"age": {"$lt": 18}}, {"$addToSet": {"tags": "young"}})
            session.patch_where(Customer, c.age < 18).append_if_not_exists(c.tags, "young")
            # delete_many({"tags": "old"})
            session.delete_where(Customer, col(c.tags).contains("old"))
            await session.save_changes()  # One transaction, also across types of documents.
            # endregion
            alice, bob = await session.load(Customer, ALICE.id), await session.load(Customer, BOB.id)
            assert alice is not None
            assert bob is not None
            assert (alice.name, alice.age, alice.tags) == ("Alice K.", 42, ["vip", "new", "regular"])
            assert bob.tags == ["young"]
