"""Tags: ids that events carry, so that events of many streams can be found and guarded together::

    class StudentId(RootModel[UUID]): ...
    class CourseId(RootModel[UUID]): ...

    store.events.register_tag(StudentId, "student")
    store.events.register_tag(CourseId, "course")

    session.events.append(stream_id, NewEvent(StudentEnrolled(name="Ann"), tags=[student_id, course_id]))
    ...
    query = TagQuery(student_id) | TagQuery(course_id, types=[CourseClosed])
    boundary = await session.events.fetch_for_writing_by_tags(Enrollment, query)
    if not boundary.aggregate.is_full:
        boundary.append(StudentEnrolled(...))
    await session.save_changes()  # fails if anybody has appended events that the query finds

This is known as a Dynamic Consistency Boundary.
"""

import re
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, replace
from datetime import date
from functools import cache
from typing import Any
from uuid import UUID

from pydantic import BaseModel, RootModel, TypeAdapter

from pymarten.documents.mapping import is_value_type, markers, plain, unwrap, value_type_of
from pymarten.errors import ConfigurationError
from pymarten.events.model import NewEvent
from pymarten.naming import type_alias
from pymarten.options import StreamIdentity

type Tag = RootModel[Any]
"""A `RootModel` of a `UUID`, `str`, `int`, `Int64` or `date`."""

type TagClass = type[RootModel[Any]]

type TagRule = Callable[[Any], Tag | Iterable[Tag] | None]

_SUFFIX = re.compile(r"[a-z_][a-z0-9_]*")
_COLUMN_TYPES: dict[Any, str] = {UUID: "uuid", str: "text", int: "integer", date: "date"}
_PARSERS: dict[Any, Callable[[str], object]] = {UUID: UUID, str: str, int: int, date: date.fromisoformat}


@dataclass(frozen=True, slots=True)
class EventTag:
    """Marks a field of an event that is also a tag of it: ``student: Annotated[StudentId, EventTag()]``.

    An event for which the field is `None` does not get the tag.
    """


@dataclass(frozen=True, slots=True)
class TagType:
    """A type of tags that a store knows."""

    python_type: TagClass
    suffix: str
    """The table is ``mt_event_tag_{suffix}``."""
    aggregate: type[BaseModel] | None = None
    stream_identity: bool = False
    """Whether its value is also the id of a stream."""
    primary: bool = False
    """Whether it decides about the stream if an event has several that could."""
    discovered: bool = False
    """Whether nobody asked for this, so that the store also works if the database lacks it."""

    @property
    def base(self) -> Any:  # noqa: ANN401
        return unwrap(self.python_type)[0]

    @property
    def column_type(self) -> str:
        base, big = unwrap(self.python_type)
        return "bigint" if big else _COLUMN_TYPES[base]

    @property
    def table(self) -> str:
        return f"mt_event_tag_{self.suffix}"

    @property
    def parameter(self) -> str:
        """That of the append function."""
        return f"tag_{self.suffix}_values"

    def wrap(self, text: str) -> Tag:
        """The tag from its text form."""
        return self.python_type(_PARSERS[self.base](text))

    def names_stream(self, identity: StreamIdentity) -> bool:
        """Whether a value of this type can be the id of a stream."""
        return bool(self.base is (UUID if identity is StreamIdentity.GUID else str))


def text_of(tag: Tag) -> str:
    """The form in which .NET compares tags, whatever their type."""
    value = plain(tag)
    return value.isoformat() if isinstance(value, date) else str(value)


type VersionKey = tuple[str, str]
"""The suffix of a tag type, possibly with a type of events, and the tag as text."""


@dataclass(frozen=True, slots=True)
class TagCondition:
    tag: Tag
    event_type: type[BaseModel] | None = None


class TagQuery:
    """Finds the events that have any of these tags, optionally only events of some types::

    TagQuery(student_id, course_id)
    TagQuery(student_id) | TagQuery(course_id, types=[CourseClosed, CourseOpened])
    """

    __slots__ = ("conditions",)

    def __init__(self, *tags: Tag, types: Sequence[type[BaseModel]] = ()) -> None:
        if not tags:
            raise ValueError("a query for tags needs at least one")
        self.conditions = tuple(TagCondition(tag, kind) for tag in tags for kind in types or (None,))

    def __or__(self, other: TagQuery) -> TagQuery:
        combined = TagQuery.__new__(TagQuery)
        combined.conditions = self.conditions + other.conditions
        return combined

    def __repr__(self) -> str:
        return " or ".join(
            repr(condition.tag) + (f" on {condition.event_type.__name__}" if condition.event_type else "")
            for condition in self.conditions
        )


@cache
def tag_fields(event_type: type[BaseModel]) -> dict[str, type[Tag]]:
    """The fields that are marked with `EventTag`."""
    found: dict[str, type[Tag]] = {}
    for name, info in event_type.model_fields.items():
        if any(isinstance(marker, EventTag) for marker in markers(info.annotation, info.metadata)):
            tag_type = value_type_of(info.annotation)
            if tag_type is None:
                raise ConfigurationError(f"{event_type.__name__}.{name} is no tag: its type must be a RootModel")
            found[name] = tag_type
    return found


@dataclass(frozen=True, slots=True)
class NamedTag:
    """A tag as text."""

    name: str
    value: str


class TagTypes:
    """The tag types that a store has at one moment."""

    def __init__(self, types: Iterable[TagType] = ()) -> None:
        self._types = {tag_type.python_type: tag_type for tag_type in types}

    def __iter__(self) -> Iterator[TagType]:
        return iter(self._types.values())

    def __bool__(self) -> bool:
        return bool(self._types)

    def __contains__(self, tag_type: object) -> bool:
        return tag_type in self._types

    def require(self, tag_type: TagClass) -> None:
        """Do not do without this one if the database lacks it."""
        self._types[tag_type] = replace(self._types[tag_type], discovered=False)

    def of(self, tag: object) -> TagType:
        return self.find(type(tag))

    def parse(self, tag: NamedTag) -> Tag:
        """The tag that is meant by the name of its type and the text of its value."""
        name = tag.name.casefold()
        found = [kind for kind in self if name in (kind.suffix.casefold(), kind.python_type.__name__.casefold())]
        if not found:
            known = ", ".join(kind.python_type.__name__ for kind in self) or "none"
            raise ConfigurationError(f"{tag.name!r} is not a registered tag type; there are: {known}")
        parsed: Tag = TypeAdapter(found[0].python_type).validate_python(tag.value)
        return parsed

    def find(self, python_type: type) -> TagType:
        try:
            return next(kind for kind in self if kind.python_type is python_type)
        except StopIteration:
            name = python_type.__name__
            raise ConfigurationError(
                f"{name} is not a registered tag type; call store.events.register_tag({name}) first"
            ) from None


class TagRegistry:
    """What a store was told about tags."""

    def __init__(self) -> None:
        self._types: dict[type[Tag], TagType] = {}
        self._rules: list[tuple[type, TagRule]] = []

    def register(
        self,
        tag_type: type[Tag],
        suffix: str | None = None,
        *,
        aggregate: type[BaseModel] | None = None,
        stream_identity: bool = False,
        primary: bool = False,
    ) -> None:
        if tag_type in self._types:
            raise ConfigurationError(f"{tag_type.__name__} is already registered as a tag type")
        if (problem := _problem(tag_type)) is not None:
            raise ConfigurationError(problem)
        found = TagType(
            tag_type, type_alias(tag_type.__name__) if suffix is None else suffix, aggregate, stream_identity, primary
        )
        if not _SUFFIX.fullmatch(found.suffix):
            raise ConfigurationError(f"{found.suffix!r} cannot be a part of the name of a table")
        if any(other.suffix == found.suffix for other in self._types.values()):
            raise ConfigurationError(f"there already is a tag type with the suffix {found.suffix!r}")
        if primary and not stream_identity:
            raise ConfigurationError("only a tag type that is a stream identity can be the primary one")
        if stream_identity and found.base not in (UUID, str):
            raise ConfigurationError(f"{tag_type.__name__} cannot identify streams: their ids are UUIDs or strings")
        self._types[tag_type] = found

    @property
    def size(self) -> int:
        return len(self._types)

    def add_rule(self, event_type: type, rule: TagRule) -> None:
        self._rules.append((event_type, rule))

    def all(self, discovered: Iterable[tuple[type[Tag], type[BaseModel] | None]]) -> TagTypes:
        """The registered types, and those of these that can be tags and do not get in their way."""
        types = dict(self._types)
        for tag_type, aggregate in discovered:
            suffix = type_alias(tag_type.__name__)
            taken = any(other.suffix == suffix for other in types.values())
            if tag_type not in types and _problem(tag_type) is None and _SUFFIX.fullmatch(suffix) and not taken:
                types[tag_type] = TagType(tag_type, suffix, aggregate, discovered=True)
        return TagTypes(types.values())

    def complete[E: BaseModel](self, event: NewEvent[E], known: TagTypes) -> NewEvent[E]:
        """The event with the tags that its fields and the rules give it.

        None of these adds a tag of a type that the event has already.
        """
        tags = list(event.tags)
        taken = {type(tag) for tag in tags}
        members = [getattr(event.data, name) for name in tag_fields(type(event.data))]
        tags += [tag for tag in members if tag is not None and type(tag) not in taken]
        for event_type, rule in self._rules:
            if isinstance(event.data, event_type):
                for tag in _several(rule(event.data)):
                    if type(tag) not in {type(other) for other in tags}:
                        tags.append(tag)
        for tag in tags:
            known.of(tag)
        return replace(event, tags=tuple(tags)) if tags else event


def _several(result: Tag | Iterable[Tag] | None) -> Iterable[Tag]:
    if result is None:
        return ()
    # Models can be iterated too.
    return (result,) if isinstance(result, BaseModel) else result


def _problem(tag_type: type) -> str | None:
    if not is_value_type(tag_type):
        return f"{tag_type.__name__} is no tag type: it must be a RootModel"
    base, _ = unwrap(tag_type)
    if base not in _COLUMN_TYPES:
        name = getattr(base, "__name__", base)
        return f"{tag_type.__name__} cannot be a tag type: it holds a {name}, not a UUID, str, int or date"
    return None


def inferred_tags(data: BaseModel, known: TagTypes) -> tuple[Tag, ...]:
    """The values of all fields whose type is a tag type."""
    values = (getattr(data, name) for name in type(data).model_fields)
    return tuple(value for value in values if type(value) in known)
