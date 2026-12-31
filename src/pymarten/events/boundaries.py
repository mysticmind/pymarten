"""Decisions that depend on the events with some tags, and not on one stream."""

from collections.abc import Callable, Sequence
from dataclasses import replace
from typing import Any

from pydantic import BaseModel

from pymarten.documents.mapping import plain
from pymarten.errors import AmbiguousTagError, ConfigurationError, StreamId
from pymarten.events.model import Event, NewEvent
from pymarten.events.tags import Tag, TagQuery, TagTypes, inferred_tags
from pymarten.options import StreamIdentity


class EventBoundary[T: BaseModel]:
    """The events that a `TagQuery` found, and what they result in. Get it from `fetch_for_writing_by_tags`."""

    def __init__(
        self,
        query: TagQuery,
        aggregate: T | None,
        events: Sequence[Event[Any]] | None,
        append: Callable[[BaseModel | NewEvent[Any]], None],
        *,
        last_sequence: int,
    ) -> None:
        self.query = query
        self.aggregate = aggregate
        """The aggregate as it was when fetched, or `None` if there are no events for it."""
        self.last_sequence = last_sequence
        """The sequence number of the last event, or 0."""
        self._events = None if events is None else tuple(events)
        self._append = append

    @property
    def events(self) -> tuple[Event[Any], ...]:
        """The events that the aggregate was built from. With `cache_by_tags`, `ConfigurationError`."""
        if self._events is None:
            raise ConfigurationError(
                "the events are not loaded each time, because cache_by_tags remembers what they result in; use"
                " query_by_tags"
            )
        return self._events

    def append(self, *events: BaseModel | NewEvent[Any]) -> None:
        """Append events, each to the stream that its tags name.

        This is the stream of the tag whose type is registered with `stream_identity`, or else the first one that
        has an `aggregate` and fits. Without such a tag, each event starts a stream.

        An event without tags gets those of all its fields that have a tag type. Saving fails with
        `TagConcurrencyError` if the query would now find other events.
        """
        for event in events:
            self._append(event)


def with_inferred_tags(event: NewEvent[Any], known: TagTypes) -> NewEvent[Any]:
    if event.tags:
        return event
    if not (tags := inferred_tags(event.data, known)):
        raise ConfigurationError(
            f"{type(event.data).__name__} has no tags, so there is no telling what it belongs to; use"
            " NewEvent(..., tags=[...])"
        )
    return replace(event, tags=tags)


def route(event: NewEvent[Any], known: TagTypes, identity: StreamIdentity) -> tuple[StreamId, str | None] | None:
    """The stream that the tags of an event name, and the class of its aggregate. The result is `None` for a new one."""
    types = [(tag, known.of(tag)) for tag in event.tags]
    owners: list[Tag] = []
    for tag, tag_type in types:
        if tag_type.stream_identity and plain(tag) not in map(plain, owners):
            owners.append(tag)
    if len(owners) > 1:
        primary = [tag for tag in owners if known.of(tag).primary]
        if len(primary) != 1:
            raise AmbiguousTagError(type(event.data), owners)
        owners = primary
    if owners:
        return plain(owners[0]), None
    for tag, tag_type in types:
        if tag_type.aggregate is not None and tag_type.names_stream(identity):
            return plain(tag), tag_type.aggregate.__name__
    return None
