import asyncio
import os
from uuid import UUID, uuid7

from pydantic import BaseModel, Field

from pymarten import AutoCreate, DocumentStore, StoreOptions, desc, fields


class Customer(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    name: str
    city: str
    visits: int = 0


async def main() -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(os.environ["DATABASE_URL"], options) as store:
        alice = Customer(name="Alice", city="Berlin", visits=3)

        # Nothing is written until save_changes, which writes everything in one transaction.
        async with store.lightweight_session() as session:
            session.store(alice, Customer(name="Bob", city="London"))
            await session.save_changes()

        c = fields(Customer)
        async with store.query_session() as session:
            print(await session.load(Customer, alice.id))
            print(await session.query(Customer).where(c.city == "Berlin").order_by(desc(c.visits)).to_list())


if __name__ == "__main__":
    asyncio.run(main())
