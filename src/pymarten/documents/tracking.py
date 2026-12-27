"""Sessions that remember their documents."""

from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from enum import Enum, auto
from typing import Any

from pydantic import BaseModel

from pymarten.documents.mapping import DocumentMapping, DocumentRegistry
from pymarten.documents.storage import DocumentId, DocumentStorage
from pymarten.errors import ConfigurationError


class Tracking(Enum):
    NONE = auto()
    IDENTITY = auto()
    """Each document is one object, no matter how often it is loaded."""
    CHANGES = auto()
    """The same, and documents that were changed are saved without `store`."""


type _Key = tuple[type[BaseModel], DocumentId]
type _Content = tuple[str, object]


@dataclass(slots=True)
class _Tracked:
    document: BaseModel
    content: _Content | None = None
    """What is in the database, if changes are to be found."""


class Tracker:
    """The documents that one session knows, for one tenant."""

    def __init__(self, storage: DocumentStorage, tracking: Tracking) -> None:
        self.tracking = tracking
        self._storage = storage
        self._also: set[type[BaseModel]] = set()
        self._tracked: dict[_Key, _Tracked] = {}

    def include(self, model: type[BaseModel]) -> None:
        """Keep the identity of these documents, even if that of others is not kept."""
        self._also.add(self._registry.mapping_for(model).root)

    @property
    def _registry(self) -> DocumentRegistry:
        return self._storage.registry

    def _covers(self, mapping: DocumentMapping[Any]) -> bool:
        return self.tracking is not Tracking.NONE or mapping.root in self._also

    def _key(self, document: BaseModel) -> _Key:
        mapping = self._registry.mapping_for(type(document))
        return mapping.root, mapping.id_of(document)

    def _content(self, document: BaseModel) -> _Content | None:
        if self.tracking is not Tracking.CHANGES:
            return None
        binary = self._registry.mapping_for(type(document)).binary_field
        text = self._storage.serializer.dump_document(document, binary)
        return text, getattr(document, binary) if binary else None

    def find[T: BaseModel](
        self, mapping: DocumentMapping[T], ids: Sequence[DocumentId]
    ) -> tuple[list[T], Sequence[DocumentId]]:
        """The documents that are known already, and the ids of the others."""
        found: dict[DocumentId, T] = {}
        for document_id in ids:
            tracked = self._tracked.get((mapping.root, document_id))
            if tracked and isinstance(tracked.document, mapping.model):
                found[document_id] = tracked.document
        return [*found.values()], [document_id for document_id in ids if document_id not in found]

    def loaded[T: BaseModel](self, document: T, notify: Callable[[BaseModel], None]) -> T:
        """The object to use for a document that was just read."""
        if self._covers(self._registry.mapping_for(type(document))):
            key = self._key(document)
            if (tracked := self._tracked.get(key)) and isinstance(tracked.document, type(document)):
                return tracked.document
            notify(document)
            self._tracked[key] = _Tracked(document, self._content(document))
        else:
            notify(document)
        return document

    def added(self, documents: Iterable[BaseModel]) -> None:
        """Keep documents that the user wants to save."""
        new: dict[_Key, BaseModel] = {}
        for document in documents:
            mapping = self._registry.mapping_for(type(document))
            key = self._key(document)
            # Numeric ids may only be known later.
            if not self._covers(mapping) or not key[1]:
                continue
            known = new.get(key) or ((tracked := self._tracked.get(key)) and tracked.document)
            # A changed copy is the only way to change a frozen document.
            if known and known is not document and not document.model_config.get("frozen"):
                raise ConfigurationError(
                    f"the session already has another object for {type(document).__name__} {key[1]}; "
                    "change that one, or eject() it"
                )
            new[key] = document
        for key, document in new.items():
            tracked = self._tracked.get(key)
            if tracked is None or tracked.document is not document:
                self._tracked[key] = _Tracked(document, self._content(document))

    def changed(self) -> list[BaseModel]:
        """The documents that are no longer as they are in the database, as far as this session knows."""
        return [
            tracked.document
            for tracked in self._tracked.values()
            if tracked.content is not None and self._content(tracked.document) != tracked.content
        ]

    def saved(self, model: type[BaseModel], document_id: DocumentId | None, document: BaseModel | None) -> None:
        """Take note of a document that was written, or deleted if there is none."""
        key = self._registry.mapping_for(model).root, document_id
        if document_id is None or (tracked := self._tracked.get((key[0], document_id))) is None:
            return
        if tracked.document is document:
            tracked.content = self._content(document)
        else:
            # Such as by a projection.
            del self._tracked[key[0], document_id]

    def eject(self, document: BaseModel) -> None:
        self.forget(type(document), self._key(document)[1])

    def forget(self, model: type[BaseModel], document_id: DocumentId) -> None:
        self._tracked.pop((self._registry.mapping_for(model).root, document_id), None)

    def forget_type(self, model: type[BaseModel]) -> None:
        self._tracked = {key: item for key, item in self._tracked.items() if not isinstance(item.document, model)}

    def ignore_changes(self) -> None:
        """Do not look for changes to the documents that are known by now."""
        for tracked in self._tracked.values():
            tracked.content = None
