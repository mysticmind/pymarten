"""Reads and writes the tags of events, and the versions that guard them.

Whatever changes which events a tag has also gives the tag a new version, in the table `mt_dcb_tag_version`. There is
one for each tag, and one for each tag together with a type of events. A boundary remembers the versions of what it has
read, and a save of new events fails if one of them is no longer the same.
"""

from collections.abc import Iterable, Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass, replace
from typing import Any, LiteralString

from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.errors import InvalidTextRepresentation
from psycopg.rows import dict_row
from psycopg.types.string import TextLoader
from pydantic import BaseModel

from pymarten.documents.mapping import plain
from pymarten.errors import ConfigurationError, StreamId
from pymarten.events.boundary_cache import BoundaryKey
from pymarten.events.context import EventStoreContext
from pymarten.events.model import Event
from pymarten.events.tags import Tag, TagCondition, TagQuery, TagType, VersionKey, text_of
from pymarten.options import DEFAULT_TENANT, TagStorage

_REFUSED = "marten: DCB boundary moved"
"""As in .NET, for whoever reads the log of the database."""
# PostgreSQL can only be made to fail by something that fails, such as a text that is not a number. The text has to
# depend on the result, or it would already do so when it plans the statement.
_REFUSING: tuple[LiteralString, LiteralString] = (
    "with checked as (",
    ") select case when count(*) > 0 then max(version)"
    " else ('marten: DCB boundary moved, found ' || count(*))::int end from checked",
)


@dataclass(frozen=True, slots=True)
class TagUsage:
    """A tag, and the events that have it."""

    tag: Tag
    event_count: int
    first_sequence: int
    last_sequence: int


@dataclass(frozen=True, slots=True)
class TagPage:
    """Some of the tags of one type."""

    tags: list[TagUsage]
    next_after: Tag | None
    """The next page begins after this tag. It is `None` if there is no other page."""


type Values = dict[str, object]

NEVER = -1
"""Stands for a version that was seen to change, so that no save can match it."""


def hstore_text(tags: Mapping[str, str]) -> str:
    def quote(text: str) -> str:
        return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'

    return ", ".join(f"{quote(key)}=>{quote(value)}" for key, value in tags.items())


@dataclass(frozen=True, slots=True)
class BoundaryRead:
    """What a boundary has read without finding a version for all of its tags. A save counts these events again."""

    query: TagQuery
    event_types: tuple[str, ...]
    last_sequence: int
    count: int


@dataclass(frozen=True, slots=True)
class Captured:
    """The version that a tag had when a boundary read it, or 0 if it had none."""

    version: int
    query: TagQuery
    last_sequence: int


type Shape = tuple[tuple[TagType, bool], ...]
"""What the text of a condition for tags depends on: the type of each, and whether it is only for some events."""


@dataclass(frozen=True, slots=True)
class Selection:
    """All that the text of a query for events depends on. It has no values, so equal ones have the same text."""

    shape: Shape
    by_event_type: bool
    has_end: bool
    archived: bool
    among: bool
    by_stream_type: bool
    unless: bool


_MOST_KEPT = 200
"""How many texts of queries a store keeps. Usually it has a few."""
_LONGEST_KEPT = 10
"""With more conditions than this, the text of a query is not kept."""


class TagStore:
    """Works with the tags of one tenant."""

    def __init__(self, context: EventStoreContext, tenant_id: str) -> None:
        self._context = context
        # Events without tenants are the same ones for every session, whichever tenant its documents belong to. So their
        # tags have one version, which Marten 10.8 keeps in the same place (GH-6485).
        self._tenant = tenant_id if context.conjoined else DEFAULT_TENANT
        self._hstore = context.options.tag_storage is TagStorage.HSTORE
        self._versions = context.table("mt_dcb_tag_version")
        sequence = f"{context.options.schema_of_events}.mt_dcb_tag_version_sequence"
        self._next = sql.SQL("nextval({})").format(sql.Literal(sequence))

    def _own(self, alias: str) -> sql.Composable:
        return sql.SQL(f" and {alias}.tenant_id = %(tenant)s" if self._context.conjoined else "")

    def _joined(self, first: str, second: str) -> sql.Composable:
        """Tenants can have events with the same sequence number."""
        return sql.SQL(f" and {first}.tenant_id = {second}.tenant_id" if self._context.conjoined else "")

    def _event_types(self, condition: TagCondition) -> list[str]:
        if condition.event_type is None:
            return []
        registry = self._context.registry
        if issubclass(condition.event_type, BaseModel) and registry.sharing(condition.event_type):
            raise ConfigurationError(
                f"tags cannot be combined with {condition.event_type.__name__}, because other events have the same name"
            )
        return registry.aliases_of((condition.event_type,)) or [registry.alias_for(condition.event_type)]

    # Reading

    def _shape_of(self, query: TagQuery, values: Values) -> Shape:
        """What `_matching` needs to know of the query. Adds the parameters of its text to `values`."""
        shape = []
        for i, condition in enumerate(query.conditions):
            names = self._event_types(condition)
            values |= {f"tag{i}": plain(condition.tag), f"types{i}": names, f"text{i}": text_of(condition.tag)}
            shape.append((self._context.tag_types.of(condition.tag), bool(names)))
        return tuple(shape)

    def _matching(self, shape: Shape, *, only_first: bool = False) -> sql.Composable:
        """The condition that finds the events of a query in ``mt_events as e``.

        With `only_first`, PostgreSQL need not find them all before it returns one.
        """
        found = []
        for i, (tag_type, by_type) in enumerate(shape):
            if self._hstore:
                clause = sql.SQL("(e.tags @> hstore({}, {}){})").format(
                    sql.Literal(tag_type.suffix),
                    sql.Placeholder(f"text{i}"),
                    sql.SQL(f" and e.type = any(%(types{i})s)" if by_type else ""),
                )
            else:
                # As in .NET, each condition uses the index of its table. PostgreSQL reads all events for an `or`.
                join = sql.SQL(" join {} x on x.seq_id = t.seq_id{} and x.type = any({})").format(
                    self._context.table("mt_events"), self._joined("x", "t"), sql.Placeholder(f"types{i}")
                )
                clause = sql.SQL("select t.seq_id from {table} t{join} where t.value = {value}::{kind}{own}").format(
                    table=self._context.table(tag_type.table),
                    join=join if by_type else sql.SQL(""),
                    value=sql.Placeholder(f"tag{i}"),
                    kind=sql.SQL(tag_type.column_type),
                    own=self._own("t"),
                )
            found.append(clause)
        if self._hstore:
            return sql.SQL("({})").format(sql.SQL(" or ").join(found))
        # An array is made first, and then looked up by the key of the events. With `in`, PostgreSQL may read all events
        # and look for each of them, which it does as long as it has no statistics about the tables.
        found_by: LiteralString = "e.seq_id in ({})" if only_first else "e.seq_id = any(array({}))"
        return sql.SQL(found_by).format(sql.SQL(" union all ").join(found))

    def _where(
        self, shape: Shape, *, by_event_type: bool = False, archived: bool = False, only_first: bool = False
    ) -> sql.Composable:
        """Needs the parameters `tenant`, and `only` if it is `by_event_type`."""
        return sql.SQL("{}{}{} and not coalesce(e.is_skipped, false){}").format(
            self._matching(shape, only_first=only_first),
            self._own("e"),
            sql.SQL("" if archived else " and not e.is_archived"),
            sql.SQL(" and e.type = any(%(only)s)" if by_event_type else ""),
        )

    async def fetch(
        self,
        cursor: AsyncCursor[Any],
        query: TagQuery,
        event_types: Sequence[str] = (),
        *,
        up_to: int | None = None,
        archived: bool = False,
        stream_type: type[BaseModel] | None = None,
    ) -> list[Any]:
        """The rows of all events that the query finds, in order."""
        await cursor.execute(*self._selecting(query, event_types, up_to, archived=archived, stream_type=stream_type))
        return await cursor.fetchall()

    def _selecting(
        self,
        query: TagQuery,
        event_types: Sequence[str],
        up_to: int | None = None,
        *,
        archived: bool = False,
        stream_type: type[BaseModel] | None = None,
        unless: Mapping[VersionKey, int] | None = None,
        among: Sequence[int] = (),
    ) -> tuple[bytes, Values]:
        """The query for the events in order: none if all tags have the versions `unless`, or only some `among` them."""
        values: Values = {"tenant": self._tenant, "only": list(event_types), "up_to": up_to, "among": list(among)}
        selection = Selection(
            shape=self._shape_of(query, values),
            by_event_type=bool(event_types),
            has_end=up_to is not None,
            archived=archived,
            among=bool(among),
            by_stream_type=stream_type is not None,
            unless=unless is not None,
        )
        if stream_type is not None:
            values |= self._context.only_streams_of(stream_type)[1]
        if unless is not None:
            keys = list(unless)
            known = self._key_values(keys)
            values |= {"known_tables": known["tables"], "known_values": known["values"]}
            values |= {"known_versions": list(unless.values()), "known_count": len(keys)}
        return self._text_of(selection, stream_type), values

    def _text_of(self, selection: Selection, stream_type: type[BaseModel] | None) -> bytes:
        kept = self._context.tag_selections
        if (text := kept.get(selection)) is None:
            text = self._compose(selection, stream_type).as_bytes()
            if len(selection.shape) <= _LONGEST_KEPT and len(kept) < _MOST_KEPT:
                kept[selection] = text
        return text

    def _compose(self, selection: Selection, stream_type: type[BaseModel] | None) -> sql.Composed:
        """The stream type only decides whether there is a condition for it. Its name is a parameter."""
        # PostgreSQL finds out once whether a tag has another version, before it looks for any event.
        changed = sql.SQL(
            " and (select count(*) from {} where tenant_id = %(tenant)s and (tag_table, tag_value, version) in"
            " (select * from unnest(%(known_tables)s::text[], %(known_values)s::text[], %(known_versions)s::bigint[])))"
            " < %(known_count)s"
        ).format(self._versions)
        return sql.SQL("select e.*, e.data::text as json from {} e where {}{}{}{}{} order by e.seq_id").format(
            self._context.table("mt_events"),
            self._where(selection.shape, by_event_type=selection.by_event_type, archived=selection.archived),
            sql.SQL(" and e.seq_id <= %(up_to)s" if selection.has_end else ""),
            sql.SQL(" and e.seq_id = any(%(among)s)" if selection.among else ""),
            self._context.only_streams_of(stream_type)[0],
            changed if selection.unless else sql.SQL(""),
        )

    async def exists(self, cursor: AsyncCursor[Any], query: TagQuery) -> bool:
        values: Values = {"tenant": self._tenant}
        select = sql.SQL("select 1 from {} e where {} limit 1").format(
            self._context.table("mt_events"), self._where(self._shape_of(query, values), only_first=True)
        )
        await cursor.execute(select, values)
        return await cursor.fetchone() is not None

    async def read_tags(self, cursor: AsyncCursor[Any], events: Sequence[Event[Any]]) -> list[Event[Any]]:
        """The events with all tags that are stored for them."""
        if not events:
            return []
        types = {tag_type.suffix: tag_type for tag_type in self._context.tag_types}
        found: dict[tuple[str | None, int], list[Tag]] = {}
        conjoined = self._context.conjoined
        # A daemon reads the events of all tenants at once.
        tenant = "tenant_id" if conjoined else "null::text"
        own = "(seq_id, tenant_id) in (select number, tenant" if conjoined else "seq_id in (select number"
        own += " from unnest(%(sequences)s::bigint[], %(tenants)s::text[]) as own (number, tenant))"
        if types:
            parts = [
                sql.SQL("select {}, seq_id, {}, {} from {} where {}").format(
                    sql.SQL(tenant),
                    sql.Literal(tag_type.suffix),
                    text_in_sql("value", tag_type),
                    self._context.table(tag_type.table),
                    sql.SQL(own),
                )
                for tag_type in types.values()
            ]
            if self._hstore:
                hstore = sql.SQL("select {}, seq_id, t.key, t.value from {} e, each(e.tags) t where {}")
                parts = [hstore.format(sql.SQL(tenant), self._context.table("mt_events"), sql.SQL(own))]
            select = sql.SQL("select * from ({}) as t (tenant, seq_id, suffix, value) order by 1, 2, 3, 4")
            await cursor.execute(
                select.format(sql.SQL(" union all ").join(parts)),
                {"sequences": [each.sequence for each in events], "tenants": [each.tenant_id for each in events]},
            )
            for row in await cursor.fetchall():
                owner, sequence, suffix, text = row.values() if isinstance(row, dict) else row
                if suffix in types:
                    found.setdefault((owner, sequence), []).append(types[suffix].wrap(text))
        return [
            replace(event, tags=tuple(found.get((event.tenant_id if conjoined else None, event.sequence), ())))
            for event in events
        ]

    async def list_values(
        self,
        cursor: AsyncCursor[Any],
        tag_type: TagType,
        *,
        prefix: str,
        after: Tag | None,
        limit: int,
        all_tenants: bool,
    ) -> list[TagUsage]:
        """The tags of one type that events have, in order."""
        events = self._context.table("mt_events")
        name = sql.Literal(tag_type.suffix)
        column, kind = sql.SQL("t.value"), sql.SQL(tag_type.column_type)
        source = sql.SQL("{} t join {} e on e.seq_id = t.seq_id{}").format(
            self._context.table(tag_type.table), events, self._joined("e", "t")
        )
        text = text_in_sql("t.value", tag_type)
        if self._hstore:
            source = sql.SQL("{} e cross join lateral (select e.tags -> {} as value) t").format(events, name)
            text, kind = sql.SQL("t.value"), sql.SQL("text")
        query = sql.SQL(
            "select {text}, count(*), min(e.seq_id), max(e.seq_id) from {source} where not e.is_archived{own}"
            " and {column} is not null{after} and starts_with(lower({text}), lower(%(prefix)s))"
            " group by {column} order by {column} limit %(limit)s"
        ).format(
            text=text,
            source=source,
            column=column,
            own=sql.SQL("") if all_tenants else self._own("e"),
            after=sql.SQL("" if after is None else " and t.value > %(after)s::{}").format(kind)
            if after is not None
            else sql.SQL(""),
        )
        values = {
            "tenant": self._tenant,
            "prefix": prefix,
            "after": text_of(after) if after is not None else None,
            "limit": limit,
        }
        await cursor.execute(query, values)
        return [TagUsage(tag_type.wrap(value), *rest) for value, *rest in await cursor.fetchall()]

    # Boundaries

    def boundary_key(self, aggregate_type: type[BaseModel], query: TagQuery) -> BoundaryKey:
        tag_types = self._context.tag_types
        conditions = frozenset((tag_types.of(c.tag).suffix, text_of(c.tag), c.event_type) for c in query.conditions)
        return BoundaryKey(aggregate_type, self._context.name, self._tenant, conditions)

    def keys(self, query: TagQuery) -> list[VersionKey]:
        """The versions that a boundary with this query depends on."""
        found: dict[VersionKey, None] = {}
        for condition in query.conditions:
            suffix, text = self._context.tag_types.of(condition.tag).suffix, text_of(condition.tag)
            for name in self._event_types(condition):
                found[f"{suffix}:{name}", text] = None
            if condition.event_type is None:
                found[suffix, text] = None
        return list(found)

    async def read_boundary(
        self,
        connection: AsyncConnection[Any],
        query: TagQuery,
        event_types: Sequence[str],
        *,
        at_once: bool,
        known: Mapping[VersionKey, int] | None = None,
        added: Sequence[int] = (),
    ) -> tuple[dict[VersionKey, int], list[Any]]:
        """The current versions of the tags, and then the rows of the events that the query finds.

        The versions come first: if events arrive in between, the save is refused rather than based on old events. That
        order is the same `at_once`, which only does not wait for the versions before it asks for the events.

        If the versions are those that are `known`, the rows are only those of the events that were `added`.
        """
        keys = self.keys(query)
        async with (
            connection.cursor() as versions,
            connection.cursor(row_factory=dict_row) as events,
            connection.cursor(row_factory=dict_row) as others,
        ):
            for cursor in (events, others):
                cursor.adapters.register_loader("jsonb", TextLoader)  # The data is read from its text.
            async with connection.pipeline() if at_once else nullcontext():
                await versions.execute(*self._selecting_versions(keys))
                await events.execute(*self._selecting(query, event_types, unless=known))
                if added:
                    await others.execute(*self._selecting(query, event_types, among=added))
            found = {(table, value): version for table, value, version in await versions.fetchall()}
            current = {key: found.get(key, 0) for key in keys}
            # A version never comes back. So if it has changed here, it has also done so for the events, which were read
            # later. If it has only changed for those, they do not count: the save will be refused.
            if current != known:
                return current, await events.fetchall()
            return current, await others.fetchall() if added else []

    def _selecting_versions(self, keys: Sequence[VersionKey]) -> tuple[bytes, Values]:
        query = self._once(
            "select tag_table, tag_value, version from {versions} where tenant_id = %(tenant)s"
            " and (tag_table, tag_value) in (select * from unnest(%(tables)s::text[], %(values)s::text[]))"
        )
        return query, self._key_values(keys)

    async def check_and_move(
        self, cursor: AsyncCursor[Any], captured: Mapping[VersionKey, Captured], moves: Iterable[VersionKey]
    ) -> dict[VersionKey, int | None]:
        """Give tags new versions, and return what `checked` does.

        This locks everything that a save concerns, in the same order as .NET, so that two saves never wait for
        each other. What is only checked keeps its version, but stays locked until the save is done.
        """
        keys, statements = self.checks(captured, moves)
        answers = [cursor.connection.cursor() for _ in statements]
        async with cursor.connection.pipeline() if len(statements) > 1 else nullcontext():
            for answer, statement in zip(answers, statements, strict=True):
                await answer.execute(*statement)
        return await self.checked(keys, answers)

    def checks(
        self, captured: Mapping[VersionKey, Captured], moves: Iterable[VersionKey], *, refuse: bool = False
    ) -> tuple[list[VersionKey], list[tuple[bytes, Values]]]:
        """The statements of `check_and_move`, in their order, and which version each of them is about.

        If there is nothing to check, a single statement gives all tags new versions. With `refuse`, a statement that
        finds another version makes the transaction fail. See `is_refusal`.
        """
        moved = set(moves)
        if not captured:
            return [], [self._moving(sorted(moved))] if moved else []
        keys = sorted(captured.keys() | moved)
        return keys, [self._checking(key, captured.get(key), moves=key in moved, refuse=refuse) for key in keys]

    async def checked(
        self, keys: Sequence[VersionKey], answers: Sequence[AsyncCursor[Any]]
    ) -> dict[VersionKey, int | None]:
        """The versions as they are now, by the answers to `checks`, or `None` if one is not as it was captured."""
        if not keys:
            return {}
        rows = {key: await answer.fetchone() for key, answer in zip(keys, answers, strict=True)}
        return {key: None if row is None else row[0] for key, row in rows.items()}

    async def find_lost(self, cursor: AsyncCursor[Any], captured: Mapping[VersionKey, Captured]) -> list[VersionKey]:
        """Those whose version is no longer as it was captured, without locking or changing them."""
        query = self._once(
            "select tag_table, tag_value, version from {versions} where tenant_id = %(tenant)s"
            " and (tag_table, tag_value) in (select * from unnest(%(tables)s::text[], %(values)s::text[]))"
        )
        await cursor.execute(query, self._key_values(sorted(captured)))
        found = {(table, value): version for table, value, version in await cursor.fetchall()}
        return [key for key in sorted(captured) if found.get(key, 0) != captured[key].version]

    def _checking(self, key: VersionKey, known: Captured | None, *, moves: bool, refuse: bool) -> tuple[bytes, Values]:
        # Without a captured version, there is nothing to refuse.
        head, tail = _REFUSING if refuse and known is not None else ("", "")
        values: Values = {"table": key[0], "value": key[1], "tenant": self._tenant}
        if known is not None and known.version != 0:
            update: LiteralString = "update {versions} set version = "
            update += "{next}" if moves else "version"
            update += " where tag_table = %(table)s and tag_value = %(value)s and tenant_id = %(tenant)s"
            update += " and version = %(version)s returning version"
            return self._once(head + update + tail), {**values, "version": known.version}
        # Only a save that saw no row may create one. If it carries no such event, the version is 0, which is what
        # other boundaries that saw none expect.
        insert: LiteralString = (
            "insert into {versions} as v (tag_table, tag_value, tenant_id, version)"
            " values (%(table)s, %(value)s, %(tenant)s, "
        )
        insert += "{next})" if moves else "0)"
        insert += " on conflict (tag_table, tag_value, tenant_id) do update set version = "
        insert += "excluded.version" if moves else "v.version"
        insert += " where v.version = 0" if known is not None else ""
        return self._once(head + insert + " returning version" + tail), values

    def _once(self, query: LiteralString) -> bytes:
        """A statement in which only the names of this store are filled in. They never change, so this is kept."""
        if (known := self._context.tag_queries.get(query)) is None:
            composed = sql.SQL(query).format(versions=self._versions, next=self._next)
            known = self._context.tag_queries[query] = composed.as_bytes()
        return known

    async def move(self, cursor: AsyncCursor[Any], keys: Iterable[VersionKey]) -> None:
        """Give tags new versions, also those that have none yet."""
        if not (ordered := sorted(set(keys))):
            return
        await cursor.execute(*self._moving(ordered))

    def _moving(self, ordered: Sequence[VersionKey]) -> tuple[bytes, Values]:
        query = self._once(
            "insert into {versions} (tag_table, tag_value, tenant_id, version)"
            " select tag_table, tag_value, %(tenant)s, {next}"
            " from unnest(%(tables)s::text[], %(values)s::text[]) with ordinality as k (tag_table, tag_value, position)"
            " order by position on conflict (tag_table, tag_value, tenant_id) do update set version = excluded.version"
        )
        return query, self._key_values(ordered)

    async def has_lost_events(
        self, cursor: AsyncCursor[Any], read: BoundaryRead, own: Sequence[int], archived: Sequence[StreamId]
    ) -> bool:
        """Whether there are fewer events than a boundary has read, apart from what the save itself has done.

        This is adding events, and archiving streams.
        """
        values: Values = {
            "own": list(own),
            "archived": list(archived),
            "tenant": self._tenant,
            "only": list(read.event_types),
        }
        select = sql.SQL("select count(*) from {} e where {}{} and e.seq_id <> all(%(own)s)").format(
            self._context.table("mt_events"),
            self._where(self._shape_of(read.query, values), by_event_type=bool(read.event_types), archived=True),
            sql.SQL(
                " and (not e.is_archived or e.stream_id = any(%(archived)s))" if archived else " and not e.is_archived"
            ),
        )
        await cursor.execute(select, values)
        [[count]] = await cursor.fetchall()
        return bool(count < read.count)

    async def find_conflict(
        self, cursor: AsyncCursor[Any], known: Captured, lost: Sequence[VersionKey], own: Sequence[int]
    ) -> tuple[list[Tag], int | None, str | None]:
        """What made a save fail: the tags that have changed, and the first event that did this."""
        moved = [
            condition
            for condition in known.query.conditions
            if any(key in lost for key in self.keys(_query_of([condition])))
        ]
        if not moved:
            return [], None, None
        values: Values = {"own": list(own), "last": known.last_sequence, "tenant": self._tenant}
        matching = self._matching(self._shape_of(_query_of(moved), values))
        select = sql.SQL(
            "select e.seq_id, e.type from {} e where {}{} and not e.is_archived and e.seq_id > %(last)s"
            " and e.seq_id <> all(%(own)s) order by e.seq_id limit 1"
        ).format(self._context.table("mt_events"), matching, self._own("e"))
        await cursor.execute(select, values)
        sequence, event_type = await cursor.fetchone() or (None, None)
        tags: list[Tag] = []
        for condition in moved:
            if condition.tag not in tags:
                tags.append(condition.tag)
        return tags, sequence, event_type

    # Writing

    def moves_for(self, events: Iterable[tuple[str, Iterable[Tag]]]) -> set[VersionKey]:
        """The versions that change because events with these names and tags are appended."""
        return {
            (f"{suffix}:{name}" if by_type else suffix, text_of(tag))
            for name, tags in events
            for tag in tags
            for suffix in [self._context.tag_types.of(tag).suffix]
            for by_type in (False, True)
        }

    def has_surplus(self, tags: Sequence[Tag]) -> bool:
        """Whether an event has more tags than the append function has places for: it takes one of each type."""
        return not self._hstore and len({type(tag) for tag in tags}) < len(tags)

    async def add_surplus(self, cursor: AsyncCursor[Any], events: Iterable[Event[Any]]) -> None:
        """Write the tags that the append function has no place for: it takes one of each type."""
        if self._hstore:
            return
        for event in events:
            seen = set[type]()
            for tag in event.tags or ():
                if type(tag) in seen:
                    await self._add(cursor, tag, event.sequence)
                seen.add(type(tag))

    async def add_all(self, cursor: AsyncCursor[Any], events: Iterable[Event[Any]]) -> None:
        """Write the tags of events that did not go through the append function."""
        if self._hstore:
            return
        found: dict[TagType, tuple[list[str], list[int]]] = {}
        for event in events:
            for tag in event.tags or ():
                texts, sequences = found.setdefault(self._context.tag_types.of(tag), ([], []))
                texts.append(text_of(tag))
                sequences.append(event.sequence)
        columns, values = self._other_columns("t.seq_id")
        for tag_type, (texts, sequences) in found.items():
            query = sql.SQL(
                "insert into {} (value{}, seq_id) select t.value::{}{}, t.seq_id"
                " from unnest(%(values)s::text[], %(sequences)s::bigint[]) as t (value, seq_id) on conflict do nothing"
            ).format(self._context.table(tag_type.table), columns, sql.SQL(tag_type.column_type), values)
            await cursor.execute(query, {"values": texts, "sequences": sequences, "tenant": self._tenant})

    async def _add(self, cursor: AsyncCursor[Any], tag: Tag, sequence: int) -> None:
        columns, values = self._other_columns("%(sequence)s")
        insert = sql.SQL("insert into {} (value{}, seq_id) values (%(tag)s{}, %(sequence)s) on conflict do nothing")
        await cursor.execute(
            insert.format(self._context.table(self._context.tag_types.of(tag).table), columns, values),
            {"tag": plain(tag), "tenant": self._tenant, "sequence": sequence},
        )

    def _other_columns(self, sequence: LiteralString) -> tuple[sql.Composable, sql.Composable]:
        """The rest of what a table of tags needs, for the event with this sequence number."""
        columns, values = "", sql.SQL("").format()
        if self._context.conjoined:
            columns, values = ", tenant_id", sql.SQL(", %(tenant)s").format()
        if self._context.schema.partitioned:
            columns += ", is_archived"
            flag = sql.SQL(f", (select e.is_archived from {{}} e where e.seq_id = {sequence})")  # noqa: S608
            values += flag.format(self._context.table("mt_events"))
        return sql.SQL(columns), values

    async def assign(self, cursor: AsyncCursor[Any], tag: Tag, events: sql.Composable, values: Values) -> None:
        """Add a tag to events, given by a query for their sequence numbers and types."""
        tag_type = self._context.tag_types.of(tag)
        values = values | {"tag": plain(tag), "text": text_of(tag), "tenant": self._tenant}
        if self._hstore:
            change = sql.SQL(
                "update {} e set tags = coalesce(e.tags, '') || hstore({}, %(text)s) from found"
                " where e.seq_id = found.seq_id{}"
            ).format(self._context.table("mt_events"), sql.Literal(tag_type.suffix), self._own("e"))
        else:
            columns, others = self._other_columns("found.seq_id")
            change = sql.SQL(
                "insert into {} (value{}, seq_id) select %(tag)s::{}{}, seq_id from found on conflict do nothing"
            ).format(self._context.table(tag_type.table), columns, sql.SQL(tag_type.column_type), others)
        query = sql.SQL("with found (seq_id, type) as ({}), tagged as ({}) select distinct type from found")
        await cursor.execute(query.format(events, change), values)
        if names := [name for (name,) in await cursor.fetchall()]:
            suffix, text = tag_type.suffix, text_of(tag)
            await self.move(cursor, [(suffix, text), *((f"{suffix}:{name}", text) for name in names)])

    # Streams

    async def _stream_keys(self, cursor: AsyncCursor[Any], stream_id: StreamId) -> list[tuple[str, str, str, str]]:
        """Each tag that the events of a stream have, with their types: suffix, tag as text, event type."""
        if self._hstore:
            select = sql.SQL(
                "select distinct t.key, t.value, e.type from {} e, each(e.tags) t where e.stream_id = %(stream)s{}"
            ).format(self._context.table("mt_events"), self._own("e"))
        else:
            select = sql.SQL(" union ").join(
                sql.SQL(
                    "select {}, {}, e.type from {} t join {} e on e.seq_id = t.seq_id{}"
                    " where e.stream_id = %(stream)s{}"
                ).format(
                    sql.Literal(tag_type.suffix),
                    text_in_sql("t.value", tag_type),
                    self._context.table(tag_type.table),
                    self._context.table("mt_events"),
                    self._joined("e", "t"),
                    self._own("e"),
                )
                for tag_type in self._context.tag_types
            )
        await cursor.execute(select, {"stream": stream_id, "tenant": self._tenant})
        return [(suffix, text, name, f"{suffix}:{name}") for suffix, text, name in await cursor.fetchall()]

    async def move_stream(self, cursor: AsyncCursor[Any], stream_id: StreamId) -> None:
        """Give all tags of a stream new versions, because it was archived or made active again."""
        if self._context.tag_types:
            keys = await self._stream_keys(cursor, stream_id)
            await self.move(cursor, {(key, text) for suffix, text, _, typed in keys for key in (suffix, typed)})

    async def forget_stream(self, cursor: AsyncCursor[Any], stream_id: StreamId) -> None:
        """Delete the tags of a stream whose events are about to be deleted.

        A tag can be personal, so nothing keeps the ones that no other stream has. The others get new versions.
        """
        if not self._context.tag_types:
            return
        values: Values = {"stream": stream_id, "tenant": self._tenant}
        # This keeps out appends to the stream. They also take this lock before they change a version.
        lock = sql.SQL("select 1 from {} s where s.id = %(stream)s{} for update")
        await cursor.execute(lock.format(self._context.table("mt_streams"), self._own("s")), values)
        found = await self._stream_keys(cursor, stream_id)
        keys = sorted({(key, text) for suffix, text, _, typed in found for key in (suffix, typed)})
        change = sql.SQL(
            "with locked as (select r.ctid as place from {versions} r where (r.tag_table, r.tag_value) in"
            " (select * from unnest(%(tables)s::text[], %(values)s::text[])){own}"
            ' order by r.tag_table collate "C", r.tag_value collate "C" for update)'
            " update {versions} r set version = {next} from locked where r.ctid = locked.place"
        ).format(versions=self._versions, own=self._own("r"), next=self._next)
        await cursor.execute(change, self._key_values(keys))
        # Only now, because whoever had one of these locks may have used the tag for another stream.
        for tag_type in self._context.tag_types:
            own = [(text, name, typed) for suffix, text, name, typed in found if suffix == tag_type.suffix]
            erased = [*{(text, None, tag_type.suffix) for text, _, _ in own}, *own]
            if erased:
                await self._erase(cursor, tag_type, erased, values)
        if not self._hstore:
            await self.delete_rows(
                cursor,
                sql.SQL("select e.seq_id from {} e where e.stream_id = %(stream)s{}").format(
                    self._context.table("mt_events"), self._own("e")
                ),
                values,
            )

    async def _erase(
        self,
        cursor: AsyncCursor[Any],
        tag_type: TagType,
        tags: Sequence[tuple[str, str | None, str]],
        values: Values,
    ) -> None:
        """Delete the versions of tags that no other stream has."""
        if self._hstore:
            carried = sql.SQL("{} o where o.tags @> hstore({}, k.text)").format(
                self._context.table("mt_events"), sql.Literal(tag_type.suffix)
            )
        else:
            carried = sql.SQL("{} t join {} o on o.seq_id = t.seq_id{} where t.value = k.text::{}").format(
                self._context.table(tag_type.table),
                self._context.table("mt_events"),
                self._joined("o", "t"),
                sql.SQL(tag_type.column_type),
            )
        query = sql.SQL(
            "delete from {} r using unnest(%(texts)s::text[], %(names)s::text[], %(tables)s::text[])"
            " as k (text, name, tag_table) where r.tag_table = k.tag_table and r.tag_value = k.text{}"
            " and not exists (select 1 from {} and o.stream_id <> %(stream)s and (k.name is null or o.type = k.name){})"
        ).format(self._versions, self._own("r"), carried, self._own("o"))
        texts, names, tables = (list(column) for column in zip(*tags, strict=True))
        await cursor.execute(query, values | {"texts": texts, "names": names, "tables": tables})

    async def delete_rows(self, cursor: AsyncCursor[Any], events: sql.Composable, values: Values) -> None:
        """Delete the tags of events, given by a query for their sequence numbers. Events with tags cannot go."""
        if self._hstore:
            return
        for tag_type in self._context.tag_types:
            query = sql.SQL("delete from {} t where t.seq_id in ({}){}").format(
                self._context.table(tag_type.table), events, self._own("t")
            )
            await cursor.execute(query, values | {"tenant": self._tenant})

    def _key_values(self, keys: Sequence[VersionKey]) -> Values:
        return {
            "tenant": self._tenant,
            "tables": [table for table, _ in keys],
            "values": [value for _, value in keys],
        }


def is_refusal(error: BaseException) -> bool:
    """Whether a check of `TagStore.checks` has made the transaction fail, because of another version."""
    return isinstance(error, InvalidTextRepresentation) and _REFUSED in str(error)


def text_in_sql(column: str, tag_type: TagType) -> sql.SQL:
    """The value of a tag in the form of `text_of`, whatever date format the connection has."""
    return sql.SQL(f"to_char({column}, 'YYYY-MM-DD')" if tag_type.column_type == "date" else f"{column}::text")


def _query_of(conditions: Iterable[TagCondition]) -> TagQuery:
    first, *others = (
        TagQuery(condition.tag, types=[condition.event_type] if condition.event_type else [])
        for condition in conditions
    )
    for other in others:
        first |= other
    return first
