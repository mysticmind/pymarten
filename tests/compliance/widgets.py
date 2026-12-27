"""The documents most compliance suites use."""

from uuid import UUID, uuid4

from pydantic import BaseModel, Field

from pymarten import DocumentStore


class Widget(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""
    color: str = ""
    weight: int = 0


class Gadget(BaseModel):
    id: str
    kind: str = ""
    weight: int = 0


async def persist(store: DocumentStore, *documents: BaseModel, tenant: str | None = None) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.store(*documents)
        await session.save_changes()


async def load(store: DocumentStore, document_id: UUID) -> Widget | None:
    async with store.query_session() as session:
        return await session.load(Widget, document_id)


async def persist_five(store: DocumentStore) -> None:
    await persist(
        store,
        Widget(name="alpha", color="red", weight=1),
        Widget(name="bravo", color="red", weight=2),
        Widget(name="charlie", color="blue", weight=3),
        Widget(name="delta", color="blue", weight=4),
        Widget(name="echo", color="green", weight=5),
    )
