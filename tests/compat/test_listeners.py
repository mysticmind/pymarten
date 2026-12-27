"""Listeners are told the same on both sides."""

from dataclasses import replace
from typing import Any, override
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ChangeListener,
    ChangeSet,
    DocumentSession,
    DocumentStore,
    ProjectionLifecycle,
    SessionListener,
    StoreOptions,
    fields,
)
from tests.compat.bridge import DotnetMarten
from tests.compat.test_archiving import _event, _for_dotnet
from tests.compat.test_side_effects import Tracker, Tracking
from tests.database import MartenDatabases

SCRIPTS = [
    "store:n1:a insert:n2:b update:n1:c save save",
    "store:n1:a store:l1:x save delete:n1 delete:l1 save",
    "store:n1:a store:n2:b save delete_document:n1 delete_where:b save",
    "store:l1:x save delete:l1 save undo_delete_where:x save hard_delete:l1 save",
    "store:n1:a delete:n1 save",
    "append save append store:n9:z save daemon append save daemon daemon",
    "append save daemon archive save daemon",
]


class Jotting(BaseModel):
    id: str
    text: str = ""


class Letter(Jotting):
    pass


class Log(SessionListener, ChangeListener):
    """Both kinds have an `after_commit`."""

    def __init__(self, name: str, log: list[Any]) -> None:
        self.name, self.log = name, log

    @override
    async def before_save_changes(self, session: DocumentSession) -> None:
        self.log.append([f"{self.name} before save"])

    @override
    async def before_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
        self._record("before commit", changes)

    @override
    async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
        self._record("after commit", changes)

    def _record(self, hook: str, changes: ChangeSet) -> None:
        self.log.append(
            [
                f"{self.name} {hook}",
                [_describe(document) for document in changes.inserted],
                [_describe(document) for document in changes.updated],
                [f"{deleted.model.__name__} {deleted.id or ''}" for deleted in changes.deleted],
                [f"order_shipped {event.version} {event.sequence}" for event in changes.events],
            ]
        )


def _describe(document: BaseModel) -> str:
    match document:
        case Jotting():
            return f"{type(document).__name__} {document.id} {document.text}"
        case Tracker():
            return f"Tracker {','.join(document.carriers)}"
    raise AssertionError(document)


async def _run(conninfo: str, options: StoreOptions, script: str, stream: UUID, *, inline: bool) -> list[Any]:
    log: list[Any] = []
    listeners = (Log("first", log), Log("second", log))
    options = replace(options, listeners=listeners, async_listeners=(Log("daemon", log),))
    async with DocumentStore(conninfo, options) as store, store.lightweight_session() as session:
        store.documents.register(Letter, soft_deleted=True)
        store.projections.add(Tracking(uuid4()), ProjectionLifecycle.INLINE if inline else ProjectionLifecycle.ASYNC)
        for action in script.split():
            match action.split(":"):
                case ["save"]:
                    await session.save_changes()
                case ["daemon"]:
                    await store.projection_daemon().catch_up()
                case ["append"]:
                    session.events.append(stream, _event("a"), _event("b"))
                case ["archive"]:
                    session.events.archive_stream(stream)
                case ["delete_document", name]:
                    session.delete(Jotting(id=name))
                case [("delete" | "hard_delete") as method, name]:
                    getattr(session, method)(Letter if name.startswith("l") else Jotting, name)
                case ["undo_delete_where", text]:
                    session.undo_delete_where(Letter, fields(Letter).text == text)
                case ["delete_where", text]:
                    session.delete_where(Jotting, fields(Jotting).text == text)
                case [method, name, text]:
                    getattr(session, method)((Letter if name.startswith("l") else Jotting)(id=name, text=text))
                case other:
                    raise AssertionError(other)
    return log


@pytest.mark.parametrize("inline", [True, False], ids=["inline", "async"])
async def test_both_sides_say_the_same(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, *, inline: bool
) -> None:
    options = replace(StoreOptions(), auto_create=AutoCreate.CREATE_ONLY)
    for script in SCRIPTS:
        dotnet = dotnet_marten(
            "listen",
            marten_databases.new(options),
            options,
            stream=uuid4(),
            taken=uuid4(),
            events=[_for_dotnet("a"), _for_dotnet("b")],
            inline=inline,
            start=script,
            timeoutSeconds=20,
        )["log"]
        assert dotnet
        assert await _run(marten_databases.new(options), options, script, uuid4(), inline=inline) == dotnet, script
