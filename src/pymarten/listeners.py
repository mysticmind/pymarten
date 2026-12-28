"""Code of the application that learns what sessions and the async daemon save."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel

from pymarten.documents.changes import Change, DeleteDocument, DeleteWhere, Deletion, PatchWhere, Write, WriteDocument
from pymarten.documents.storage import DocumentId
from pymarten.events.model import Event
from pymarten.telemetry import SessionSpan

if TYPE_CHECKING:
    from pymarten.session import DocumentSession


@dataclass(frozen=True, slots=True)
class DeletedDocument:
    model: type[BaseModel]
    id: DocumentId | None
    """`None` if documents were deleted by a condition, because it is not known which."""


@dataclass(frozen=True, slots=True, kw_only=True)
class ChangeSet:
    """What one transaction writes, including the documents of projections that are part of it."""

    inserted: Sequence[BaseModel]
    """The documents of `insert`."""
    updated: Sequence[BaseModel]
    """The documents of `store` and `update`, and those of projections. They can be new."""
    deleted: Sequence[DeletedDocument]
    events: Sequence[Event[Any]]


class SessionListener:
    """Learns what sessions do. Override what you need, and add it to a store or a session::

    StoreOptions(listeners=(Audit(),))
    store.lightweight_session(listeners=[Audit()])
    """

    async def before_save_changes(self, session: DocumentSession) -> None:
        """Called when a session with changes is about to be saved. Changes that this makes are saved with the others.

        An error keeps the session from being saved.
        """

    async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
        """Called once the changes are saved, for each time that they are.

        This is not repeated if the process stops at the wrong moment. An error reaches the caller of `save_changes`,
        but undoes nothing.
        """

    def document_loaded(self, document: BaseModel) -> None:
        """Called for each document that a session or a query returns."""

    def document_added(self, document: BaseModel) -> None:
        """Called when a document is to be stored, inserted or updated. A numeric id may not be known yet."""


class ChangeListener:
    """Learns what the async daemon saves, except when it rebuilds a projection. Override what you need.

    Add it to `StoreOptions.async_listeners` for all projections and subscriptions, or return it from a subscription for
    one range of events.
    """

    async def before_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
        """Called once the events are processed. The session can still take changes.

        An error undoes the work, and the same events come again. So this happens at least once for all changes.
        """

    async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
        """Called after the changes and the progress were saved. The session can only be read from.

        This happens at most once: it is not repeated after an error, which is logged, or if the process stops at the
        wrong moment.
        """


@dataclass(slots=True)
class ChangeLog:
    """Collects what a transaction writes."""

    inserted: list[BaseModel] = field(default_factory=list)
    updated: list[BaseModel] = field(default_factory=list)
    deleted: list[DeletedDocument] = field(default_factory=list)
    events: list[Event[Any]] = field(default_factory=list)
    last: dict[tuple[str, type[BaseModel], DocumentId | None], BaseModel | None] = field(default_factory=dict)
    """Each document as it was left, or `None` if it was deleted."""
    operations: list[tuple[str, type[BaseModel]]] = field(default_factory=list)
    """What was done to documents of which type, in the words of .NET."""
    altered: set[type[BaseModel]] = field(default_factory=set)
    """The types of which any number of documents were changed at once."""

    def record(
        self, changes: Sequence[Change], identify: Callable[[BaseModel], DocumentId | None], *, pending: bool = False
    ) -> None:
        """Add changes that were just written, or are `pending`."""
        # As in .NET, what is stored and then deleted counts as deleted only.
        gone: set[tuple[str, type[BaseModel], DocumentId | None]] = set()
        written: list[WriteDocument] = []
        for change in reversed(changes):
            match change:
                case DeleteDocument():
                    gone.add((change.tenant, change.model, change.id))
                case WriteDocument() if (
                    change.tenant,
                    type(change.document),
                    identify(change.document),
                ) not in gone:
                    written.append(change)
                case _:
                    pass
        self.operations += [described for change in changes if (described := _describe(change)) is not None]
        for change in changes:
            match change:
                case DeleteDocument():
                    self.deleted.append(DeletedDocument(change.model, change.id))
                    self.last[change.tenant, change.model, change.id] = None
                case WriteDocument(document):
                    self.last[change.tenant, type(document), identify(document)] = document
                case DeleteWhere() if change.deletion is not Deletion.UNDO_DELETE:
                    self.deleted.append(DeletedDocument(change.model, None))
                    self.altered.add(change.model)
                case DeleteWhere() | PatchWhere():
                    self.altered.add(change.model)
                case _:
                    pass
        for write in reversed(written):
            if pending or not (write.ignore_conflict and write.saved is None):
                (self.inserted if write.write is Write.INSERT else self.updated).append(write.document)

    @classmethod
    def of_pending(cls, changes: Sequence[Change], identify: Callable[[BaseModel], DocumentId | None]) -> ChangeLog:
        """What changes will do, as far as that is known before they are written."""
        log = cls()
        log.record(changes, identify, pending=True)
        return log

    def change_set(self) -> ChangeSet:
        return ChangeSet(
            inserted=tuple(self.inserted),
            updated=tuple(self.updated),
            deleted=tuple(self.deleted),
            events=tuple(self.events),
        )


def describe_saved(span: SessionSpan, log: ChangeLog) -> None:
    """Add what was saved to a trace, if it is to have that much detail."""
    if span.wants_details:
        for event in log.events:
            span.add("marten.append.event", Type=event.type_name)
        for operation, model in log.operations:
            span.add(f"marten.{operation}", Type=model.__name__)


_OPERATIONS = {Write.INSERT: "insert", Write.UPDATE: "update", Write.REPLACE: "update"}


def _describe(change: Change) -> tuple[str, type[BaseModel]] | None:
    match change:
        case WriteDocument():
            return _OPERATIONS.get(change.write, "upsert"), type(change.document)
        case DeleteDocument() | DeleteWhere():
            return "deletion", change.model
        case PatchWhere():
            return "patch", change.model
        case _:
            return None
