"""Remembers in the database how each projection was defined, and notices when that changes."""

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from importlib.metadata import PackageNotFoundError, packages_distributions, version
from typing import Any

import psycopg
from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from pymarten.errors import ConfigurationError, ProjectionDefinitionChangedError
from pymarten.events.context import EventStoreContext
from pymarten.events.definitions import (
    ChangeNeeds,
    DefinitionChange,
    Finding,
    ProjectionDefinition,
    StoredDefinition,
    as_dict,
    compare,
    define,
    definition_from,
    follow,
    settle,
)
from pymarten.events.projections import AggregateSource, ProjectionLifecycle, Runnable, members_of
from pymarten.options import DefinitionTracking

logger = logging.getLogger(__name__)

TABLE = "mt_projection_definitions"
_LONGEST_SEARCH = timedelta(seconds=5)


@dataclass(frozen=True, slots=True)
class ProjectionDefinitionState:
    """What a database remembers about one version of a projection."""

    stored: StoredDefinition
    registered_by: str | None
    """The package that has the projection, and its version."""
    created_at: datetime
    changed_at: datetime
    """When another definition ran for the first time."""
    clean_at: datetime
    """When all documents were last built with one definition, or somebody said so."""
    database: str | None = None

    @property
    def name(self) -> str:
        return self.stored.current.name

    @property
    def version(self) -> int:
        return self.stored.current.version

    @property
    def is_mixed(self) -> bool:
        """Whether some documents were built with one definition, and some with another."""
        return self.stored.is_mixed

    @property
    def change(self) -> DefinitionChange | None:
        """What is different since all documents were built with one definition."""
        return compare(self.stored.clean, self.stored.current) if self.is_mixed else None


@dataclass(slots=True)
class DefinitionTracker:
    """Does this for one database. Each method works in the transaction of the connection it gets."""

    context: EventStoreContext
    _known: dict[tuple[str, int], ProjectionDefinition] = field(default_factory=dict)
    _checked_inline: bool = False
    _warned: bool = False
    _refused: set[str] = field(default_factory=set)

    @property
    def mode(self) -> DefinitionTracking | None:
        return self.context.options.track_definitions

    async def check(self, connection: AsyncConnection[Any], projection: Runnable, *, quiet: bool = False) -> str | None:
        """Compare a projection with what the database remembers, and note what is new.

        Returns why the projection must not run. Commit the transaction even then. If it is about to be rebuilt, be
        `quiet` about changes.
        """
        if self.mode is None or not await self._has_table(connection):
            return None
        running = self._define(projection)
        if (state := await self._remember(connection, projection, running)) is None:
            logger.info("The definition of %s is now recorded", _label(running))
            return None
        if not state.stored.current.is_from_python:
            # .NET describes the same projection in other words. If that was clean, this is where to go on from.
            stored = StoredDefinition(running if not state.is_mixed else state.stored.clean, running)
            await self._write(connection, projection, state, stored)
            logger.info("%s last ran in .NET, so there is nothing to compare. It is now recorded", _label(running))
            return None
        finding, stored = follow(state.stored, running)
        note = ""
        match finding:
            case Finding.SAME:
                return None
            case Finding.REPLACED:
                self._log(
                    f"{_label(running)} runs with a definition that another process has already replaced by a later"
                    f" one, so two definitions write its documents.\n{compare(stored.current, running)}"
                )
                return None
            case Finding.STILL_MIXED:
                change = settle(compare(stored.clean, running), has_events=True)
                what = f"was changed on {state.changed_at:%Y-%m-%d}, and neither rebuilt nor accepted since"
            case _:
                change, note = await self._settle(connection, projection, compare(stored.clean, running))
                if change.needs is ChangeNeeds.NOTHING:
                    await self._write(connection, projection, state, stored.accept())
                    logger.info("The definition of %s has changed, but needs nothing.\n%s", _label(running), change)
                    return None
                await self._write(connection, projection, state, stored)
                what = "has changed, but not its version"
        reason = (
            f"The definition of {_label(running)} {what}, so its documents are a mix of two definitions."
            f"\n{change}{note}\n"
            f"Rebuild it, raise its version, or accept the change with: pymarten projections fingerprint --accept"
            f" {running.name}"
        )
        if self.mode is DefinitionTracking.REFUSE:
            return reason
        if not quiet:
            self._log(reason)
        return None

    async def check_inline(self, connection: AsyncConnection[Any]) -> None:
        """Do that once for all inline projections, before the first events are saved."""
        if self.mode is None or self._checked_inline:
            return
        for projection in self.context.projections.inline:
            if reason := await self.check(connection, projection):
                raise ProjectionDefinitionChangedError(projection.name, reason)
        self._checked_inline = True

    async def note_rebuilt(
        self, connection: AsyncConnection[Any], projection: Runnable, since: datetime | None = None
    ) -> None:
        """All documents are now as this process builds them, if it has done so since then."""
        if self.mode is None or not await self._has_table(connection):
            return
        running = self._define(projection)
        if (state := await self._remember(connection, projection, running)) is None:
            return
        finding, stored = follow(state.stored, running)
        if finding is Finding.REPLACED:
            logger.warning(
                "%s was rebuilt with a definition that another process has already replaced by a later one, so what the"
                " database remembers stays as it is",
                _label(running),
            )
        elif since is not None and (finding is Finding.CHANGED or state.changed_at > since):
            logger.warning(
                "The definition of %s has changed since its rebuild began, so its documents are still a mix of two"
                " definitions. Rebuild it from the start",
                _label(running),
            )
            await self._write(connection, projection, state, stored)
        elif stored.accept() != state.stored:
            await self._write(connection, projection, state, stored.accept())
            logger.info("All documents of %s are built with one definition again", _label(running))

    async def accept(self, connection: AsyncConnection[Any], projection: Runnable) -> bool:
        """Say that the documents are right as they are. Returns whether there was a change to accept."""
        if self.mode is None:
            raise ConfigurationError("this store has no StoreOptions.track_definitions, so there is nothing to accept")
        if not await self._has_table(connection):
            return False
        running = self._define(projection)
        if (state := await self._remember(connection, projection, running)) is None:
            return False
        _, stored = follow(state.stored, running)
        if stored.accept() == state.stored:
            return False
        await self._write(connection, projection, state, stored.accept())
        logger.info("The definition of %s was accepted as it is", _label(running))
        return True

    async def states(self, connection: AsyncConnection[Any]) -> list[ProjectionDefinitionState]:
        """What the database remembers about all projections."""
        if self.mode is None or not await self._has_table(connection):
            return []
        return await self._read(connection, sql.SQL("order by name, version"), {})

    def refuse(self, name: str, reason: str) -> bool:
        """Whether this is the first time that this is the reason."""
        is_new = f"{name} {reason}" not in self._refused
        self._refused.add(f"{name} {reason}")
        return is_new

    def _log(self, text: str) -> None:
        logger.log(logging.INFO if self.mode is DefinitionTracking.RECORD else logging.WARNING, "%s", text)

    def _define(self, projection: Runnable) -> ProjectionDefinition:
        key = projection.name, projection.version
        if key not in self._known:
            inline = projection in self.context.projections.inline
            self._known[key] = define(projection, ProjectionLifecycle.INLINE if inline else ProjectionLifecycle.ASYNC)
        return self._known[key]

    async def _has_table(self, connection: AsyncConnection[Any]) -> bool:
        if await self.context.has_table(connection, TABLE):
            return True
        if not self._warned:
            self._warned = True
            logger.warning(
                "The schema has no table %s, so changes of projections go unnoticed. Update the schema to create it",
                TABLE,
            )
        return False

    # The table

    async def _remember(
        self, connection: AsyncConnection[Any], projection: Runnable, running: ProjectionDefinition
    ) -> ProjectionDefinitionState | None:
        """What is stored, locked until the end of the transaction, or nothing if this is the first definition."""
        data = Jsonb(as_dict(running))
        insert = sql.SQL(
            "insert into {} (name, version, scheme, clean, current, history, registered_by)"
            " values (%s, %s, %s, %s, %s, '[]', %s) on conflict (name, version) do nothing"
        ).format(self.context.table(TABLE))
        values = (running.name, running.version, running.scheme, data, data, _package_of(projection))
        if (await connection.execute(insert, values)).rowcount:
            return None
        key = {"name": running.name, "version": running.version}
        [state] = await self._read(
            connection, sql.SQL("where name = %(name)s and version = %(version)s for update"), key
        )
        return state

    async def _read(
        self, connection: AsyncConnection[Any], rest: sql.SQL, parameters: dict[str, Any]
    ) -> list[ProjectionDefinitionState]:
        query = sql.SQL("select * from {} {}").format(self.context.table(TABLE), rest)
        async with connection.cursor(row_factory=dict_row) as cursor:
            rows = await (await cursor.execute(query, parameters)).fetchall()
        return [
            ProjectionDefinitionState(
                StoredDefinition(
                    definition_from(_json(row["clean"])),
                    definition_from(_json(row["current"])),
                    tuple(map(definition_from, _json(row["history"]))),
                ),
                row["registered_by"],
                row["created_at"],
                row["changed_at"],
                row["clean_at"],
                self.context.database,
            )
            for row in rows
        ]

    async def _write(
        self,
        connection: AsyncConnection[Any],
        projection: Runnable,
        before: ProjectionDefinitionState,
        stored: StoredDefinition,
    ) -> None:
        query = sql.SQL(
            "update {} set scheme = %(scheme)s, clean = %(clean)s, current = %(current)s, history = %(history)s,"
            " registered_by = case when %(changed)s then %(package)s else registered_by end, revision = revision + 1,"
            " changed_at = case when %(changed)s then transaction_timestamp() else changed_at end,"
            " clean_at = case when %(cleaned)s then transaction_timestamp() else clean_at end"
            " where name = %(name)s and version = %(version)s"
        ).format(self.context.table(TABLE))
        values = {
            "scheme": stored.current.scheme,
            "clean": Jsonb(as_dict(stored.clean)),
            "current": Jsonb(as_dict(stored.current)),
            "history": Jsonb([as_dict(each) for each in stored.history]),
            "changed": stored.current != before.stored.current,
            "cleaned": stored.clean != before.stored.clean,
            "package": _package_of(projection),
            "name": stored.current.name,
            "version": stored.current.version,
        }
        await connection.execute(query, values)

    async def _settle(
        self, connection: AsyncConnection[Any], projection: Runnable, change: DefinitionChange
    ) -> tuple[DefinitionChange, str]:
        """Find out whether there are events of types that are new to the projection."""
        if not change.depends_on_events:
            return change, ""
        new = set(change.new_events)
        registry = self.context.registry
        kinds = [kind for kind in projection.event_types if _event_name(kind) in new]
        names = registry.aliases_of(tuple(kinds))
        if len({_event_name(kind) for kind in kinds}) < len(new) or not names:
            return settle(change, has_events=True), "\n  Note: it was not checked whether there are such events"
        query = sql.SQL("select exists (select from {} where type = any(%s))").format(self.context.table("mt_events"))
        try:
            async with connection.transaction():
                limit = f"{int(_LONGEST_SEARCH.total_seconds() * 1000)}"
                await connection.execute("select set_config('statement_timeout', %s, true)", (limit,))
                row = await (await connection.execute(query, (list(names),))).fetchone()
                await connection.execute("set local statement_timeout to default")
        except psycopg.errors.QueryCanceled:
            return settle(change, has_events=True), "\n  Note: to look for such events took too long"
        return settle(change, has_events=bool(row and row[0])), ""


def _event_name(kind: type) -> str:
    return f"{kind.__module__}.{kind.__qualname__}"


def _json(value: Any) -> Any:  # noqa: ANN401
    return json.loads(value) if isinstance(value, str | bytes) else value


def _label(definition: ProjectionDefinition) -> str:
    return f"{definition.name} (version {definition.version})"


def _package_of(projection: Runnable) -> str:
    """Such as ``shop 2.3.1``, for people to read."""
    member = members_of(projection)[0]
    owner = member.projection_type or member.aggregate_type if isinstance(member, AggregateSource) else type(member)
    package = owner.__module__.partition(".")[0]
    try:
        [distribution, *_] = packages_distributions().get(package, [package])
        return f"{distribution} {version(distribution)}"
    except PackageNotFoundError:
        return package
