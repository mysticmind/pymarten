"""Events that are stored in a binary format instead of JSON."""

from typing import Any, Protocol

from pydantic import BaseModel

_BINARY = "__pymarten_binary__"


class EventBinarySerializer(Protocol):
    """Reads and writes events in a format of your choice. To share them, .NET must use the same one::

    class MessagePackEvents:
        def serialize(self, data: BaseModel) -> bytes:
            return msgpack.packb(data.model_dump(mode="json"))

        def deserialize[E: BaseModel](self, event_type: type[E], data: bytes) -> E:
            return event_type.model_validate(msgpack.unpackb(data))
    """

    def serialize(self, data: BaseModel, /) -> bytes: ...

    def deserialize(self, event_type: type[Any], data: bytes, /) -> BaseModel: ...


def binary_event[E: type[BaseModel]](event_type: E) -> E:
    """Store events of this class with ``store.events.default_binary_serializer``."""
    setattr(event_type, _BINARY, True)
    return event_type


def is_binary(event_type: type[BaseModel]) -> bool:
    return getattr(event_type, _BINARY, False)
