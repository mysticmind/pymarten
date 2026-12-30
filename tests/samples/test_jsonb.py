"""Samples for the page about JSONB."""

from uuid import UUID, uuid7

import psycopg
from pydantic import BaseModel, Field

from pymarten import DocumentStore, GinIndex, Index, StoreOptions, col, fields


# region sample_jsonb_model
class Customer(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    name: str
    city: str
    visits: int = 0
    tags: list[str] = []


# endregion


async def test_jsonb(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_jsonb_indexes
    store.documents.register(Customer, indexes=[Index("city"), GinIndex("tags")])
    # endregion
    alice = Customer(name="Alice", city="Berlin", tags=["vip"])
    async with store:
        async with store.lightweight_session() as session:
            session.store(alice, Customer(name="Bob", city="London", visits=5))
            await session.save_changes()
        async with store.query_session() as session:
            # region sample_jsonb_query
            c = fields(Customer)
            regulars = await session.query(Customer).where(c.city == "Berlin", col(c.tags).contains("vip")).to_list()
            # endregion
            assert regulars == [alice]
            command = await session.query(Customer).where(c.city == "Berlin", col(c.tags).contains("vip")).to_command()
            assert "(d.data ->> 'City') = " in str(command.sql)
            assert "d.data @> " in str(command.sql)
            assert '{"Tags":["vip"]}' in command.parameters.values()
            command = await session.query(Customer).where(c.visits > 3).to_command()
            assert "CAST(d.data ->> 'Visits' as integer) > " in str(command.sql)
    async with await psycopg.AsyncConnection.connect(dsn) as connection:
        rows = await (
            await connection.execute("select data from mt_doc_customer where data ->> 'Name' = 'Alice'")
        ).fetchall()
        assert rows == [({"Id": str(alice.id), "City": "Berlin", "Name": "Alice", "Tags": ["vip"], "Visits": 0},)]
        cursor = await connection.execute("select data ->> 'City' as city, count(*) from mt_doc_customer group by 1")
        assert sorted(await cursor.fetchall()) == [("Berlin", 1), ("London", 1)]
        cursor = await connection.execute("select indexdef from pg_indexes where tablename = 'mt_doc_customer'")
        definitions = " ".join(definition for (definition,) in await cursor.fetchall())
        assert "btree (((data ->> 'City'::text)))" in definitions
        assert "gin (((data -> 'Tags'::text)) jsonb_path_ops)" in definitions
