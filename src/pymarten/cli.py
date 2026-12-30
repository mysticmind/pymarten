"""The command line::

    pymarten --store shop.database:store db-apply
    pymarten --store shop.database:store projections rebuild --projection Order

The store is a `DocumentStore` or `MultiDatabaseStore` in a module, or a function that returns one. It can also be named
by the environment variable `PYMARTEN_STORE`. Everything must be registered with it, and it must not be open. An
application with arguments of its own can call `run(store, arguments)`.

The commands are those of .NET, and event-query, stream-query and projection-run write the same JSON.
"""

import asyncio
import importlib
import inspect
import json
import os
import re
import signal
import sys
import time
from argparse import ArgumentParser, ArgumentTypeError, BooleanOptionalAction, Namespace, RawDescriptionHelpFormatter
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any
from uuid import UUID

import psycopg
from pydantic import BaseModel

from pymarten.databases import MultiDatabaseStore
from pymarten.documents.expressions import Predicate
from pymarten.documents.mapping import plain
from pymarten.errors import MartenError, SchemaMismatchError
from pymarten.events.daemon import DaemonOptions, ProjectionDaemon
from pymarten.events.definitions import (
    ChangeNeeds,
    DefinitionChange,
    ProjectionDefinition,
    compare,
    define,
    read_lock,
    write_lock,
)
from pymarten.events.expressions import RECORDS, has_tag
from pymarten.events.model import Event, StreamState
from pymarten.events.parking import ParkedIdentity, ParkedOutcome
from pymarten.events.projections import AggregateSource
from pymarten.events.stepping import AggregateStep
from pymarten.events.subscriptions import Subscription
from pymarten.health import partitions_of
from pymarten.naming import aggregate_alias, type_alias
from pymarten.options import DEFAULT_TENANT, StreamIdentity, TenancyStyle
from pymarten.schema.storage import MartenStorage
from pymarten.serialization import JsonSerializer
from pymarten.session import QuerySession
from pymarten.store import DocumentStore
from pymarten.tenancy import SingleServer, TenantDatabase

type Store = DocumentStore | MultiDatabaseStore
type _Conditions = list[tuple[object, Callable[[], Predicate]]]
"""Each with the option that it is for."""
type Command = Callable[[Store, Namespace], Awaitable[bool]]

VARIABLE = "PYMARTEN_STORE"
_SUBJECT = "marten://main/"
_LOOK_AGAIN = 0.25
"""Seconds between looks at what another process does."""
_E, _S = RECORDS[Event], RECORDS[StreamState]


class CommandError(MartenError):
    """A command that cannot be carried out as it was given."""


def main(arguments: Sequence[str] | None = None) -> int:
    """Run a command for the store that is named in the arguments. Returns the exit code."""
    parser = _parser(finds_store=True)
    options = parser.parse_args(arguments)
    name = options.store or os.environ.get(VARIABLE)
    if not name:
        parser.error(f"name the store with --store module:attribute, or with {VARIABLE}")
    # As with `python -m`, modules of the project need not be installed.
    sys.path.insert(0, str(Path.cwd()))
    try:
        store = _find_store(name)
    except CommandError as error:
        parser.error(str(error))
    return _run(store, options)


def run(store: Store, arguments: Sequence[str] | None = None) -> int:
    """Run a command for a store, and return the exit code::

    if __name__ == "__main__":
        raise SystemExit(run(store))
    """
    return _run(store, _parser(finds_store=False).parse_args(arguments))


def _run(store: Store, options: Namespace) -> int:
    command: Command = options.command
    try:
        return 0 if asyncio.run(command(store, options)) else 1
    except KeyboardInterrupt:
        return 130
    except (MartenError, psycopg.Error, OSError) as error:
        print(f"{type(error).__name__}: {error}", file=sys.stderr)
        return 1


def _find_store(name: str) -> Store:
    module_name, _, attribute = name.partition(":")
    if not attribute:
        raise CommandError(f"{name!r} must be like module:attribute")
    try:
        found: Any = importlib.import_module(module_name)
        for part in attribute.split("."):
            found = getattr(found, part)
    except ModuleNotFoundError as error:
        if error.name is None or not f"{module_name}.".startswith(f"{error.name}."):
            raise
        raise CommandError(f"there is no module {error.name!r}") from error
    except AttributeError as error:
        raise CommandError(str(error)) from error
    if inspect.isfunction(found):
        found = found()
    if not isinstance(found, DocumentStore | MultiDatabaseStore):
        raise CommandError(f"{name} is not a DocumentStore or MultiDatabaseStore, and does not return one")
    return found


# Which database


async def _storages(store: Store, options: Namespace, *, create: bool = False) -> list[tuple[str, MartenStorage]]:
    """What can change the schemas of the chosen databases, which may not fit the store yet.

    Only `create` makes databases that are missing. Otherwise, this fails if one of the chosen ones is.
    """
    if isinstance(store, DocumentStore):
        _require_same(options.database)
        return [("Main", store.storage)]
    missing = await _missing(store, options.database)
    if missing and not create:
        raise CommandError(f"{_describe_missing(missing)}. Only db-apply and sessions create databases")
    for each in missing:
        await store.tenancy.provide(min(each.tenants))
    stores = await store.unopened(create=False)
    return [(each.database or "", each.storage) for each in stores if options.database in (None, each.database)] or (
        _no_database(options.database, [each.database or "" for each in stores])
    )


async def _missing(store: MultiDatabaseStore, name: str | None) -> list[TenantDatabase]:
    return [each for each in await store.tenancy.planned() if not each.exists and name in (None, each.identifier)]


def _describe_missing(databases: Sequence[TenantDatabase]) -> str:
    return "\n".join(
        f"database {each.identifier!r} for tenants {', '.join(map(repr, sorted(each.tenants)))} does not exist"
        for each in databases
    )


def _no_database(name: str | None, known: Sequence[str]) -> Any:  # noqa: ANN401
    if name is None:
        raise CommandError("the store has no databases")
    raise CommandError(f"there is no database {name!r}, only {', '.join(known)}")


def _require_same(database: str | None) -> None:
    if database not in (None, "Main"):
        _no_database(database, ["Main"])


@asynccontextmanager
async def _open(store: Store, options: Namespace) -> AsyncGenerator[list[tuple[str, DocumentStore]]]:
    """The chosen databases: the one that is named, that of the tenant, or all."""
    if isinstance(store, DocumentStore):
        _require_same(options.database)
        async with store:
            yield [("Main", store)]
        return
    async with store:
        if options.tenant:
            found = [await _of_tenant(store, options.tenant)]
        elif missing := await _missing(store, options.database):
            raise CommandError(_describe_missing(missing))
        else:
            found = await store.databases(create=False)
        chosen = [(each.database or "", each) for each in found if options.database in (None, each.database)]
        yield chosen or _no_database(options.database, [each.database or "" for each in found])


async def _of_tenant(store: MultiDatabaseStore, tenant: str) -> DocumentStore:
    """A name with a typo must not create a database, or take a place in a pool."""
    if (found := await store.find_for_tenant(tenant)) is not None:
        return found
    if isinstance(store.tenancy, SingleServer) and await store.tenancy.has_database(tenant):
        # The store need not know a tenant that came later.
        return await store.for_tenant(tenant)
    raise CommandError(f"there is no database for tenant {tenant!r}")


# The schema


async def _apply(store: Store, options: Namespace) -> bool:
    for name, storage in await _storages(store, options, create=True):
        migration = await storage.apply_all_configured_changes_to_database()
        changes = len(migration.updates) + len(migration.indexes)
        print(f"{name}: {f'made {changes} changes' if changes else 'nothing to change'}")
    return True


async def _assert(store: Store, options: Namespace) -> bool:
    matches = True
    for name, storage in await _storages(store, options):
        try:
            await storage.assert_database_matches_configuration()
        except SchemaMismatchError as error:
            matches = False
            print(f"{name}: {error}", file=sys.stderr)
        else:
            print(f"{name}: no differences")
    return matches


async def _the_storage(store: Store, options: Namespace) -> MartenStorage:
    storages = await _storages(store, options)
    if len(storages) > 1:
        raise CommandError(f"choose one with --database: {', '.join(name for name, _ in storages)}")
    return storages[0][1]


async def _dump(store: Store, options: Namespace) -> bool:
    script = await (await _the_storage(store, options)).to_database_script()
    if options.path is None:
        print(script)
    else:
        await asyncio.to_thread(options.path.write_text, script, encoding="utf-8")
        print(f"wrote {options.path}")
    return True


async def _patch(store: Store, options: Namespace) -> bool:
    storage = await _the_storage(store, options)
    if await storage.create_migration():
        await storage.write_migration_file(options.path)
        print(f"wrote {options.path} and the script that undoes it")
    else:
        print("no differences, so there is nothing to write")
    return True


async def _list_databases(store: Store, _: Namespace) -> bool:
    stores = [store] if isinstance(store, DocumentStore) else await store.unopened(create=False)
    _table(["Database", "Uri"], [[each.database or "Main", each.uri] for each in stores])
    if isinstance(store, MultiDatabaseStore) and (missing := await _missing(store, None)):
        print(_describe_missing(missing))
    return True


async def _describe(store: Store, _: Namespace) -> bool:
    options, serializer = store.options, JsonSerializer(store.options.json)
    own = f" with events in {options.event_schema}" if options.event_schema else ""
    print(f"Schema {options.schema}{own}, {options.stream_identity.name} streams, tenancy {options.tenancy.name}\n")
    mappings = [
        store.documents.mapping_for(model) for model in sorted(store.documents.models, key=lambda model: model.__name__)
    ]
    _table(
        ["Document", "Table", "Id", "Tenancy", "Concurrency", "Soft deletes"],
        [
            [
                mapping.model.__name__,
                mapping.table if mapping.schema == options.schema else ".".join(mapping.location),
                mapping.id_type,
                "CONJOINED" if mapping.conjoined else "SINGLE",
                mapping.concurrency.name,
                "yes" if mapping.soft_deleted else "",
            ]
            for mapping in mappings
        ],
    )
    print()
    events = [
        [
            store.events.alias_for(each),
            each.__name__,
            ", ".join(serializer.name_of(each, field) for field in each.model_fields),
        ]
        for each in store.events.types
    ]
    _table(["Event", "Class", "Fields"], events)
    print()
    return await _list_projections(store, _)


# Projections


async def _list_projections(store: Store, _: Namespace) -> bool:
    projections = store.projections
    rows = [
        [each.name, each.version, _kind(each), lifecycle]
        for lifecycle, group in (("Inline", projections.inline), ("Async", projections.asynchronous))
        for each in group
    ]
    _table(["Name", "Version", "Type", "Lifecycle"], rows)
    return True


def _kind(projection: object) -> str:
    if isinstance(projection, AggregateSource):
        kind = "multi-stream" if projection.grouping is not None else "single-stream"
        return f"{kind} for {projection.aggregate_type.__name__}"
    return "subscription" if isinstance(projection, Subscription) else type(projection).__name__


async def _partitions(store: DocumentStore, options: Namespace) -> list[str | None]:
    """The chosen tenants, if each has its own sequence of events. Otherwise only `None`, for the whole store."""
    if store.options.partition_events_by_tenant and options.tenant:
        return [options.tenant]
    return await partitions_of(store)


async def _advance(stores: Sequence[tuple[str, DocumentStore]], options: Namespace) -> None:
    for name, store in stores:
        for tenant in await _partitions(store, options):
            result = await store.advance_high_water_mark_to_latest(tenant=tenant)
            whose = "" if tenant is None else f" of tenant {tenant}"
            print(f"{name}: the high water mark{whose} went from {result.previous} to {result.mark}")


async def _run_projections(store: Store, options: Namespace) -> bool:
    if options.projection:
        store.projections.find_async(options.projection)  # so that it is not ignored if there is none
    settings = DaemonOptions(only=frozenset({options.projection}) if options.projection else None)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for number in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(number, stop.set)
    try:
        if isinstance(store, MultiDatabaseStore) and not options.tenant and not options.database:
            # This also finds databases that are added later.
            async with store:
                if options.advance:
                    await _advance([(each.database or "", each) for each in await store.databases()], options)
                async with store.projection_daemon(settings):
                    print("Running. Press CTRL + C to stop.", flush=True)
                    await stop.wait()
            return True
        async with _open(store, options) as stores:
            if options.advance:
                await _advance(stores, options)
            daemons = [each.projection_daemon(settings) for _, each in stores]
            try:
                for daemon in daemons:
                    await daemon.start()
                print("Running. Press CTRL + C to stop.", flush=True)
                await stop.wait()
            finally:
                await asyncio.gather(*(daemon.stop() for daemon in daemons if daemon.is_started))
    finally:
        for number in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(number)
    return True


async def _rebuild(store: Store, options: Namespace) -> bool:
    projections = store.projections
    names = [each.name for _, each in projections.stored]
    if options.projection:
        names = [projections.find(options.projection).name]
    elif options.resume or options.abandon:
        raise CommandError("--resume and --abandon need --projection")
    succeeded = True
    async with _open(store, options) as stores:
        if options.advance:
            await _advance(stores, options)
        for database, each in stores:
            daemon, limit = each.projection_daemon(), asyncio.Semaphore(options.max_concurrent)
            tenant = options.tenant if each.options.partition_events_by_tenant else None
            action, done = daemon.rebuild, "rebuilt"
            if options.resume:
                action, done = daemon.resume_rebuild, "finished the rebuild of"
            elif options.abandon:
                action, done = daemon.abandon_rebuild, "abandoned the rebuild of"
            rebuilds = (
                _rebuild_one(partial(action, name, tenant=tenant), done, database, name, limit, options.shard_timeout)
                for name in names
            )
            succeeded &= all(await asyncio.gather(*rebuilds))
    return succeeded


async def _rebuild_one(
    action: Callable[[], Awaitable[None]],
    done: str,
    database: str,
    name: str,
    limit: asyncio.Semaphore,
    longest: timedelta,
) -> bool:
    async with limit:
        start = time.perf_counter()
        try:
            async with asyncio.timeout(longest.total_seconds()):
                await action()
        except TimeoutError:
            print(f"{database}: {name} took longer than {longest}", file=sys.stderr)
        except Exception as error:
            # The others can still succeed.
            print(f"{database}: {name} failed: {type(error).__name__}: {error}", file=sys.stderr)
        else:
            print(f"{database}: {done} {name} in {time.perf_counter() - start:.1f} s")
            return True
        return False


async def _fingerprint(store: Store, options: Namespace) -> bool:
    """Show how projections are defined, or compare that with a file. Only `--accept` needs a database."""
    if options.accept:
        return await _accept_definition(store, options)
    subject = options.name or store.options.schema
    current = [define(projection, lifecycle) for lifecycle, projection in store.projections.stored]
    text = write_lock({subject: current})
    if options.write:
        await asyncio.to_thread(options.write.write_text, text, encoding="utf-8")
        print(f"wrote {options.write}")
        return True
    if not options.check:
        print(text, end="")
        return True
    try:
        text = await asyncio.to_thread(options.check.read_text, encoding="utf-8")
        known = read_lock(text).get(subject, [])
    except (OSError, ValueError, KeyError) as error:
        raise CommandError(f"cannot read {options.check}: {error}") from error
    changes = _changes_of(known, current)
    for change in changes:
        print(change)
    if any(change.needs >= ChangeNeeds[options.fail_on.upper()] for change in changes):
        advice = f"raise the version of what needs it, and then run: projections fingerprint --write {options.check}"
        print(advice, file=sys.stderr)
        return False
    print(f"nothing here needs that much: {options.fail_on}" if changes else f"{options.check} is up to date")
    return True


def _changes_of(
    known: Sequence[ProjectionDefinition], current: Sequence[ProjectionDefinition]
) -> list[DefinitionChange]:
    before = {(each.name, each.version): each for each in known}
    after = {(each.name, each.version): each for each in current}
    keys = sorted(before.keys() | after.keys())
    return [compare(before.get(key), after.get(key)) for key in keys if before.get(key) != after.get(key)]


async def _accept_definition(store: Store, options: Namespace) -> bool:
    name = store.projections.find(options.accept).name
    if store.options.track_definitions is None:
        raise CommandError("this store has no track_definitions, so there is nothing to accept")
    if not await _confirmed(f"accept the documents of {name} as they are", options):
        return False
    async with _open(store, options) as stores:
        for database, each in stores:
            accepted = await each.accept_projection_definition(name)
            print(f"{database}: {'accepted' if accepted else 'nothing to accept for'} {name}")
    return True


async def _floor(store: Store, options: Namespace) -> bool:
    changes = options.pin_current or options.set is not None or options.clear
    if changes and not options.projection:
        raise CommandError("a change needs --projection")
    names = [each.name for each in store.projections.asynchronous]
    if options.projection:
        names = [store.projections.find_async(options.projection).name]
    async with _open(store, options) as stores:
        if changes:
            action = "clear" if options.clear else "pin" if options.pin_current else f"set to {options.set}"
            where = ", ".join(name for name, _ in stores)
            if not await _confirmed(f"{action} the floor of {names[0]} in {where}", options):
                return False
            for _, each in stores:
                for tenant in await _partitions(each, options):
                    floor = None if options.clear else options.set
                    if options.pin_current and tenant is None:
                        floor = (await each.fetch_event_store_statistics()).event_sequence_number
                    elif options.pin_current:
                        floor = (await each.preview_high_water_advance(tenant=tenant)).ceiling
                    await each.set_projection_floor(names[0], floor, tenant=tenant)
        rows: list[list[object]] = []
        for database, each in stores:
            for tenant in await _partitions(each, options):
                for name in names:
                    floor = await each.fetch_projection_floor(name, tenant=tenant)
                    whose = name if tenant is None else f"{name} of {tenant}"
                    rows.append([database, whose, "none" if floor is None else floor])
    _table(["Database", "Projection", "Start floor"], rows)
    return True


async def _parked(store: Store, options: Namespace) -> bool:
    name = store.projections.find(options.projection).name if options.projection else None
    changes = options.replay or options.discard
    chosen = [options.identity is not None, options.all, options.oldest is not None]
    if changes and (name is None or sum(chosen) != 1):
        raise CommandError("a change needs --projection, and one of --identity, --all and --oldest")
    if any(chosen) and not changes:
        raise CommandError("say what to do with them: --replay or --discard")
    if options.discard and options.identity is None:
        raise CommandError("--discard needs --identity")
    tenant = options.tenant if store.options.tenancy is TenancyStyle.CONJOINED else None
    succeeded = True
    async with _open(store, options) as stores:
        found = [
            (database, each, await each.projection_daemon().parked_identities(name, tenant=tenant))
            for database, each in stores
        ]
        if options.identity is not None:
            found = [
                (database, each, [p for p in rows if str(plain(p.identity)) == options.identity])
                for database, each, rows in found
            ]
        if options.oldest is not None:
            found = [(database, each, rows[: options.oldest]) for database, each, rows in found]
        rows = [_parked_row(database, parked) for database, _, group in found for parked in group]
        if not rows:
            print("Nothing is parked." if options.identity is None else "This is not parked.")
            return not changes
        _table(["Database", "Projection", "Tenant", "Identity", "Natural key", "Event", "Since", "Reason"], rows)
        if not changes:
            return True
        if not await _confirmed(f"{'replay' if options.replay else 'discard'} {len(rows)} parked documents", options):
            return False
        for _, each, group in found:
            daemon = each.projection_daemon()
            settle = daemon.replay_parked_identity if options.replay else daemon.discard_parked_identity
            for parked in group:
                result = await settle(parked.projection_name, parked.identity, tenant=parked.tenant_id)
                outcome, reason = result.outcome, str(result.error or "")
                if outcome is ParkedOutcome.REQUESTED and options.wait is not None:
                    done = ParkedOutcome.REPLAYED if options.replay else ParkedOutcome.DISCARDED
                    outcome, reason = await _answer(daemon, parked, done, options.wait)
                    succeeded &= outcome is done
                succeeded &= outcome not in (ParkedOutcome.FAILED_AGAIN, ParkedOutcome.NOT_PARKED)
                text = outcome.name.lower().replace("_", " ")
                print(f"{plain(parked.identity)}: {text}{f': {reason}' if reason else ''}")
    return succeeded


async def _answer(
    daemon: ProjectionDaemon, asked: ParkedIdentity, done: ParkedOutcome, patience: timedelta
) -> tuple[ParkedOutcome, str]:
    """Wait until the process that runs a projection has done what it was asked to do with a parked document."""
    with suppress(TimeoutError):
        async with asyncio.timeout(patience.total_seconds()):
            while True:
                rows = await daemon.parked_identities(asked.projection_name, tenant=asked.tenant_id)
                row = next((each for each in rows if each.identity == asked.identity), None)
                if row is None:
                    return done, ""
                if row.requested_action is None and row.replay_attempts > asked.replay_attempts:
                    return ParkedOutcome.FAILED_AGAIN, row.last_attempt_error or ""
                await asyncio.sleep(_LOOK_AGAIN)
    return ParkedOutcome.REQUESTED, f"not done after {patience.total_seconds():g} seconds"


def _parked_row(database: str, parked: ParkedIdentity) -> list[object]:
    return [
        database,
        parked.projection_name,
        parked.tenant_id,
        plain(parked.identity),
        parked.natural_key or "",
        parked.first_failing_sequence,
        _moment(parked.parked_at),
        f"{parked.exception_type or parked.failure_category}: {parked.exception_message or ''}".rstrip(": "),
    ]


async def _confirmed(action: str, options: Namespace) -> bool:
    if options.yes:
        return True
    if not sys.stdin.isatty():
        raise CommandError(f"nobody can confirm this, so nothing was changed; use --yes to {action}")
    return (await asyncio.to_thread(input, f"Really {action}? [y/N] ")).strip().lower() in ("y", "yes")


# Everything


async def _marten(store: Store, options: Namespace) -> bool:
    if not (options.advance or options.reset):
        raise CommandError("say what to do: --advance or --reset")
    async with _open(store, options) as stores:
        if options.reset:
            if not await _confirmed(f"delete all data in {', '.join(name for name, _ in stores)}", options):
                return False
            for name, each in stores:
                await each.reset_all_data()
                print(f"{name}: deleted all data, and stored the initial data")
        if options.advance:
            await _advance(stores, options)
    return True


# Queries


@asynccontextmanager
async def _reading(store: Store, options: Namespace) -> AsyncGenerator[tuple[DocumentStore, QuerySession]]:
    """A session for the tenant that was named, or for all."""
    async with _open(store, options) as stores:
        if len(stores) > 1:
            raise CommandError(f"choose one with --database: {', '.join(name for name, _ in stores)}")
        [(_, found)] = stores
        if options.tenant and found.options.tenancy is TenancyStyle.CONJOINED:
            async with found.query_session(tenant=options.tenant) as session:
                yield found, session
        else:
            async with found.scoped_session(None) as session:
                yield found, session


def _stream_id(store: DocumentStore, text: str) -> UUID | str:
    if store.options.stream_identity is StreamIdentity.STRING:
        return text
    try:
        return UUID(text)
    except ValueError as error:
        raise CommandError(f"the ids of streams are UUIDs, which {text!r} is not") from error


async def _query_events(store: Store, options: Namespace) -> bool:
    query = _given(
        eventTypeNames=options.event_type,
        streamId=options.stream,
        correlationId=options.correlation_id,
        causationId=options.causation_id,
        userName=options.user_name,
        timestampFrom=options.timestamp_from,
        timestampTo=options.timestamp_to,
        sequenceFloor=options.sequence_floor,
        sequenceCeiling=options.sequence_ceiling,
        tagValues=options.tags,
        tenantId=options.tenant,
        pageNumber=options.page,
        pageSize=options.page_size,
    )

    async def find() -> tuple[list[dict[str, Any]], int]:
        async with _reading(store, options) as (found, session):
            search = session.events.query_all_raw_events()
            conditions: _Conditions = [
                (options.stream, lambda: _E.stream_id == _stream_id(found, options.stream)),
                (options.event_type, lambda: _E.type_name.in_(options.event_type)),
                (options.correlation_id, lambda: _E.correlation_id == options.correlation_id),
                (options.causation_id, lambda: _E.causation_id == options.causation_id),
                (options.user_name, lambda: _E.user_name == options.user_name),
                (options.timestamp_from, lambda: _E.timestamp >= options.timestamp_from),
                (options.timestamp_to, lambda: _E.timestamp <= options.timestamp_to),
                (options.sequence_floor, lambda: _E.sequence >= options.sequence_floor),
                (options.sequence_ceiling, lambda: _E.sequence <= options.sequence_ceiling),
            ]
            for value, condition in conditions:
                if value is not None:
                    search = search.where(condition())
            for tag, value in (options.tags or {}).items():
                search = search.where(has_tag(tag, str(value)))
            page = await search.order_by(_E.sequence).to_page(options.page, options.page_size)
            serializer = JsonSerializer(found.options.json)
            return [_event(event, serializer, payload=options.payloads) for event in page.items], page.total

    return await _report("events", query, find, options, _EVENT_COLUMNS)


_EVENT_COLUMNS = {
    "Seq": "sequence",
    "Stream": "streamId",
    "Ver": "version",
    "Event": "eventType",
    "Timestamp": "timestamp",
    "Data": "data",
}
_STREAM_COLUMNS = {
    "Stream": "streamId",
    "Type": "aggregateType",
    "Version": "version",
    "Compacted": "compactedVersion",
    "Growth": "versionsSinceCompaction",
    "Created": "created",
    "Last append": "lastTimestamp",
    "Archived": "isArchived",
}


def _event(event: Event[Any], serializer: JsonSerializer, *, payload: bool) -> dict[str, Any]:
    return _given(
        sequence=event.sequence,
        streamId=str(event.stream_id),
        version=event.version,
        eventType=event.type_name,
        timestamp=event.timestamp,
        tenantId=event.tenant_id,
        correlationId=event.correlation_id,
        causationId=event.causation_id,
        userName=event.user_name,
        data=_json(event.data, serializer) if payload else None,
    )


def _json(document: BaseModel | None, serializer: JsonSerializer) -> Any:  # noqa: ANN401
    return None if document is None else json.loads(serializer.dumps(document))


def _given(**values: object) -> dict[str, Any]:
    """Without those that are not known."""
    return {
        name: value.isoformat() if isinstance(value, datetime) else value
        for name, value in values.items()
        if value is not None
    }


_ORDER = {
    name.replace("_", ""): getattr(_S, name)
    for name in ("id", "version", "compacted_version", "is_archived", "created", "last_timestamp", "aggregate_type")
}


def _stream_order(text: str) -> Any:  # noqa: ANN401
    name, _, direction = text.strip().partition(" ")
    field = _ORDER.get(name.lower().replace("_", ""))
    if field is None or direction.strip().lower() not in ("", "asc", "desc"):
        raise ArgumentTypeError(f"{text!r} is not like 'version desc', with one of {', '.join(_ORDER)}")
    return field.desc() if direction.strip().lower() == "desc" else field


async def _query_streams(store: Store, options: Namespace) -> bool:
    query = _given(
        aggregateType=options.aggregate_type,
        minVersion=options.min_version,
        versionAboveCompacted=options.version_above_compacted,
        isArchived=options.archived,
        createdFrom=options.created_from,
        createdTo=options.created_to,
        updatedFrom=options.updated_from,
        updatedTo=options.updated_to,
        tenantId=options.tenant,
    )

    async def find() -> tuple[list[dict[str, Any]], int]:
        async with _reading(store, options) as (found, session):
            names = {aggregate_alias(model): model.__name__ for model in found.documents.models}
            aliases = {name: alias for alias, name in names.items()}
            wanted = aliases.get(options.aggregate_type) or type_alias(options.aggregate_type or "")
            search = session.events.query_stream_states()
            conditions: _Conditions = [
                (options.aggregate_type, lambda: _S.aggregate_type == wanted),
                (options.min_version, lambda: _S.version >= options.min_version),
                (
                    options.version_above_compacted,
                    lambda: _S.version - _S.compacted_version > options.version_above_compacted,
                ),
                (options.archived, lambda: _S.is_archived == options.archived),
                (options.created_from, lambda: _S.created >= options.created_from),
                (options.created_to, lambda: _S.created <= options.created_to),
                (options.updated_from, lambda: _S.last_timestamp >= options.updated_from),
                (options.updated_to, lambda: _S.last_timestamp <= options.updated_to),
            ]
            for value, condition in conditions:
                if value is not None:
                    search = search.where(condition())
            order = [options.order_by] if options.order_by is not None else [_S.created]
            page = await search.order_by(*order, _S.id).to_page(options.page, options.page_size)
            return [_stream(stream, names, tenants=options.tenant is None) for stream in page.items], page.total

    return await _report("streams", query, find, options, _STREAM_COLUMNS)


def _stream(stream: StreamState, names: Mapping[str, str], *, tenants: bool) -> dict[str, Any]:
    return _given(
        streamId=str(stream.id),
        version=stream.version,
        compactedVersion=stream.compacted_version,
        versionsSinceCompaction=stream.version - stream.compacted_version,
        aggregateType=names.get(stream.aggregate_type or "", stream.aggregate_type),
        created=stream.created,
        lastTimestamp=stream.last_timestamp,
        isArchived=stream.is_archived,
        tenantId=stream.tenant_id if tenants and stream.tenant_id != DEFAULT_TENANT else None,
    )


async def _report(
    kind: str,
    query: dict[str, Any],
    find: Callable[[], Awaitable[tuple[list[dict[str, Any]], int]]],
    options: Namespace,
    columns: dict[str, str],
) -> bool:
    """Write what was found. An error is part of the JSON, so that scripts need not look elsewhere."""
    items: list[dict[str, Any]] = []
    total, problem = 0, None
    try:
        items, total = await find()
    except (MartenError, psycopg.Error, OSError) as error:
        if options.format == "Text":
            raise
        problem = f"{type(error).__name__}: {error}"
    if options.format == "Text":
        print(f"{total} matching {kind}, page {options.page} ({len(items)} shown)")
        _table(columns, [[_cell(item.get(field)) for field in columns.values()] for item in items])
        return True
    page = {
        "query": query,
        "store": _SUBJECT,
        kind: items,
        "totalCount": total,
        "pageNumber": options.page,
        "pageSize": options.page_size,
        "hasMore": options.page * options.page_size < total,
    }
    print(json.dumps(page if problem is None else page | {"error": problem}, indent=2, ensure_ascii=False))
    return problem is None


async def _run_projection(store: Store, options: Namespace) -> bool:
    if bool(options.stream) == bool(options.tag):
        raise CommandError("choose the events with either --stream or --tag")
    if (options.first is None) != (options.last is None) or (options.tag and options.first is not None):
        raise CommandError("--from and --to belong together, and need --stream")
    async with _reading(store, options) as (found, session):
        source = found.projections.find_member(options.projection)
        if not isinstance(source, AggregateSource):
            raise CommandError(f"{source.name} builds no documents from groups of events, so there is no state to show")
        search = session.events.query_all_raw_events().include_archived()
        if options.stream:
            search = search.where(_E.stream_id == _stream_id(found, options.stream))
        if options.first is not None:
            search = search.where(_E.version >= options.first, _E.version <= options.last)
        for name, value in options.tag or ():
            search = search.where(has_tag(name, value))
        events = await search.order_by(_E.sequence).limit(options.max_events + 1).to_list()
        truncated, events = len(events) > options.max_events, events[: options.max_events]
        steps = await _steps(found, source, events)
        serializer = JsonSerializer(found.options.json)
    failed = any(step.error for group in steps.values() for step in group)
    if options.json:
        print(
            json.dumps(
                _run_report(source.name, options, events, steps, serializer, truncated=truncated),
                indent=2,
                ensure_ascii=False,
            )
        )
        return not failed
    print(f"{source.name}: {len(events)} events{', and there are more' if truncated else ''}")
    for identity, group in steps.items():
        print(f"\n{identity}")
        rows = [
            [
                i,
                step.event.version,
                step.event.type_name,
                _moment(step.event.timestamp),
                f"{type(step.error).__name__}: {step.error}" if step.error else _cell(_json(step.after, serializer)),
            ]
            for i, step in enumerate(group, 1)
        ]
        _table(["#", "Version", "Event", "Timestamp", "After"], rows)
    return not failed


async def _steps(
    store: DocumentStore, source: AggregateSource[Any], events: Sequence[Event[Any]]
) -> dict[object, list[AggregateStep[Any]]]:
    result: dict[object, list[AggregateStep[Any]]] = {}
    for tenant in dict.fromkeys(event.tenant_id for event in events):
        # The projection may read documents, which must be those of the tenant.
        named = tenant if store.options.tenancy is TenancyStyle.CONJOINED else None
        async with store.query_session(tenant=named) as session:
            own = [event for event in events if event.tenant_id == tenant]
            for identity, steps in (await session.events.step_through_all(source.aggregate_type, own)).items():
                result[f"{tenant}/{identity}" if tenant != DEFAULT_TENANT else str(identity)] = [
                    step for step in steps if source.handles(step.event)
                ]
    return result


def _run_report(
    projection: str,
    options: Namespace,
    events: Sequence[Event[Any]],
    steps: dict[object, list[AggregateStep[Any]]],
    serializer: JsonSerializer,
    *,
    truncated: bool,
) -> dict[str, Any]:
    return {
        "projection": projection,
        "store": _SUBJECT,
        "source": {
            "mode": "Tags" if options.tag else "Stream",
            "key": options.stream or ", ".join(f"{name}={value}" for name, value in options.tag),
            "streamId": options.stream,
            "fromVersion": options.first,
            "toVersion": options.last,
            "tags": dict(options.tag) if options.tag else None,
            "tenantId": options.tenant,
        },
        "eventCount": len(events),
        "truncated": truncated,
        "aggregates": [
            {
                "identity": identity,
                "steps": [
                    {
                        "step": i,
                        "sequence": step.event.sequence,
                        "streamVersion": step.event.version,
                        "streamId": str(step.event.stream_id),
                        "eventType": step.event.type_name,
                        "timestamp": step.event.timestamp.isoformat(),
                        "before": _json(step.before, serializer),
                        "after": _json(step.after, serializer),
                        "error": f"{type(step.error).__name__}: {step.error}" if step.error else None,
                    }
                    for i, step in enumerate(group, 1)
                ],
                "finalState": _json(group[-1].after, serializer) if group else None,
            }
            for identity, group in steps.items()
        ],
    }


# Text


def _moment(value: datetime) -> str:
    return f"{value.astimezone(UTC):%Y-%m-%d %H:%M:%S}Z"


def _cell(value: object) -> str:
    match value:
        case None:
            return ""
        case bool():
            return "yes" if value else ""
        case dict() | list():
            return json.dumps(value, ensure_ascii=False)
        case _:
            return str(value)


def _table(titles: Iterable[str], rows: Iterable[Sequence[object]]) -> None:
    lines = [[*titles], *([str(cell) for cell in row] for row in rows)]
    widths = [max(map(len, column)) for column in zip(*lines, strict=True)]
    lines.insert(1, ["-" * width for width in widths])
    for line in lines:
        print("  ".join(cell.ljust(width) for cell, width in zip(line, widths, strict=True)).rstrip())


# Arguments


def _duration(text: str) -> timedelta:
    match = re.fullmatch(r"(\d+(?:\.\d+)?)\s*(ms|s|m|h)", text.strip())
    if match is None:
        raise ArgumentTypeError(f"{text!r} is not like 90s, 10m or 1h")
    unit = {"ms": "milliseconds", "s": "seconds", "m": "minutes", "h": "hours"}[match[2]]
    return timedelta(**{unit: float(match[1])})


def _time(text: str) -> datetime:
    try:
        moment = datetime.fromisoformat(text)
    except ValueError as error:
        raise ArgumentTypeError(str(error)) from error
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def _positive(text: str) -> int:
    if not text.isdecimal() or not (number := int(text)):
        raise ArgumentTypeError(f"{text!r} is not a positive number")
    return number


def _boolean(text: str) -> bool:
    if text.lower() not in ("true", "false"):
        raise ArgumentTypeError("use true or false")
    return text.lower() == "true"


def _tags(text: str) -> dict[str, Any]:
    try:
        tags = json.loads(text)
    except ValueError as error:
        raise ArgumentTypeError(f"{text!r} is no JSON") from error
    if not isinstance(tags, dict):
        raise ArgumentTypeError('use a JSON object, such as {"StudentId": "s-1"}')
    return tags


def _tag(text: str) -> tuple[str, str]:
    name, separator, value = text.partition("=")
    if not separator:
        raise ArgumentTypeError(f"{text!r} is not like StudentId=s-1")
    return name, value


def _names(text: str) -> list[str]:
    return [name.strip() for name in text.split(",") if name.strip()]


def _parser(*, finds_store: bool) -> ArgumentParser:
    parser = ArgumentParser("pymarten" if finds_store else None, description="Manage a Marten database.")
    if finds_store:
        parser.formatter_class = RawDescriptionHelpFormatter
        parser.epilog = f"The store can also be named by the environment variable {VARIABLE}."
        parser.add_argument(
            "-s", "--store", metavar="MODULE:ATTRIBUTE", help="the store, or a function that returns it"
        )
    commands = parser.add_subparsers(title="commands", required=True, metavar="COMMAND")

    def add(name: str, command: Command, text: str, *, tenants: bool = True, within: Any = commands) -> ArgumentParser:  # noqa: ANN401
        found: ArgumentParser = within.add_parser(name, help=text, description=f"{text[0].upper()}{text[1:]}.")
        found.set_defaults(command=command, database=None, tenant=None)
        found.add_argument("-d", "--database", help="only this database of a store with several")
        if tenants:
            found.add_argument("-t", "--tenant", help="only this tenant, or the whole database that it has")
        return found

    add("db-apply", _apply, "create and update everything in the database", tenants=False)
    add("db-assert", _assert, "fail if the database differs from what the store needs", tenants=False)
    dump = add("db-dump", _dump, "write the SQL that creates everything in an empty database", tenants=False)
    dump.add_argument("path", type=Path, nargs="?", help="the file, instead of the output")
    patch = add("db-patch", _patch, "write the changes that the database needs, and how to undo them", tenants=False)
    patch.add_argument("path", type=Path, help="such as 1.orders.sql, with 1.orders.drop.sql to undo it")
    commands.add_parser("db-list", help="list the databases").set_defaults(command=_list_databases)
    commands.add_parser("describe", help="show what is registered with the store").set_defaults(command=_describe)

    marten = add("marten", _marten, "move the high water mark, or delete all data")
    marten.add_argument(
        "-a", "--advance", action="store_true", help=(advance := "take all events up to the last one as complete")
    )
    marten.add_argument("-r", "--reset", action="store_true", help="delete all data and store the initial data")
    marten.add_argument("--yes", action="store_true", help=(yes := "do not ask"))

    projections = commands.add_parser("projections", help="run, rebuild or repair projections")
    actions = projections.add_subparsers(title="actions", required=True, metavar="ACTION")
    actions.add_parser("list", help="list the projections and subscriptions").set_defaults(command=_list_projections)
    run_all = add("run", _run_projections, "run the async projections and subscriptions until stopped", within=actions)
    rebuild = add("rebuild", _rebuild, "build the documents of projections again", within=actions)
    rebuild.add_argument("--shard-timeout", type=_duration, default=timedelta(minutes=5), help="such as 10m, for each")
    rebuild.add_argument("--max-concurrent", type=_positive, default=4, help="how many at once in a database")
    change = rebuild.add_mutually_exclusive_group()
    change.add_argument(
        "--resume", action="store_true", help="do the rest of a rebuild by identity that was interrupted"
    )
    change.add_argument("--abandon", action="store_true", help="give it up, and delete what it has built")
    fingerprint = add("fingerprint", _fingerprint, "show how projections are defined, and what changed", within=actions)
    change = fingerprint.add_mutually_exclusive_group()
    change.add_argument("--write", type=Path, metavar="FILE", help="write this to a file, for your repository")
    change.add_argument("--check", type=Path, metavar="FILE", help="fail if projections differ from that file")
    change.add_argument("--accept", metavar="NAME", help="say that a change makes no difference to the documents")
    fingerprint.add_argument(
        "--fail-on",
        choices=[each.name.lower() for each in ChangeNeeds],
        default="nothing",
        help="only fail for changes that need at least this",
    )
    fingerprint.add_argument("--name", help="what the file calls this store, if not by its schema")
    fingerprint.add_argument("--yes", action="store_true", help=yes)
    floor = add("floor", _floor, "show or change after which event projections start", within=actions)
    change = floor.add_mutually_exclusive_group()
    change.add_argument("--show", action="store_true", help="the default")
    change.add_argument("--pin-current", action="store_true", help="start after the last event")
    change.add_argument("--set", type=int, metavar="N", help="start after this event")
    change.add_argument("--clear", action="store_true", help="start with the first event, or where the code says")
    parked = add("parked", _parked, "list the documents that are set aside, replay or discard them", within=actions)
    change = parked.add_mutually_exclusive_group()
    change.add_argument("--replay", action="store_true", help="build them again and let the projection go on")
    change.add_argument("--discard", action="store_true", help="build one again without the events that fail")
    parked.add_argument("--identity", metavar="ID", help="this document")
    parked.add_argument("--all", action="store_true", help="all of them")
    parked.add_argument(
        "--wait", type=_duration, metavar="TIME", help="such as 60s, for another process that runs the projection"
    )
    parked.add_argument("--oldest", type=_positive, metavar="N", help="the ones that have waited the longest")
    for each in (run_all, rebuild, floor, parked):
        each.add_argument("-p", "--projection", metavar="NAME", help="only this one")
    for each in (run_all, rebuild):
        each.add_argument("-a", "--advance", action="store_true", help=f"first {advance}")
    for each in (floor, parked):
        each.add_argument("--yes", action="store_true", help=yes)

    events = add("event-query", _query_events, "find events of all streams, in their order")
    events.add_argument("--stream", metavar="ID")
    events.add_argument("--event-type", type=_names, metavar="NAMES", help="as they are stored, separated by commas")
    for name in ("--correlation-id", "--causation-id", "--user-name"):
        events.add_argument(name)
    events.add_argument("--timestamp-from", type=_time, metavar="TIME")
    events.add_argument("--timestamp-to", type=_time, metavar="TIME")
    events.add_argument("--sequence-floor", type=int, metavar="N")
    events.add_argument("--sequence-ceiling", type=int, metavar="N")
    events.add_argument("--tags", type=_tags, metavar="JSON", help='such as {"StudentId": "s-1"}')
    events.add_argument("--payloads", action=BooleanOptionalAction, default=True, help="whether to show the data")
    streams = add("stream-query", _query_streams, "find streams")
    streams.add_argument("--aggregate-type", metavar="NAME")
    streams.add_argument("--min-version", type=int, metavar="N")
    streams.add_argument("--version-above-compacted", type=int, metavar="N")
    streams.add_argument("--archived", type=_boolean, metavar="true|false")
    for name in ("--created-from", "--created-to", "--updated-from", "--updated-to"):
        streams.add_argument(name, type=_time, metavar="TIME")
    streams.add_argument("--order-by", type=_stream_order, metavar="FIELD", help="such as 'version desc'")
    for each in (events, streams):
        each.add_argument("--page", type=_positive, default=1, metavar="N")
        each.add_argument("--page-size", type=_positive, default=50, metavar="N")
        each.add_argument("--format", choices=["Json", "Text"], default="Json")

    replay = add("projection-run", _run_projection, "show what each event does to the documents of a projection")
    replay.add_argument("projection", metavar="NAME")
    replay.add_argument("--stream", metavar="ID")
    replay.add_argument("--from", dest="first", type=int, metavar="VERSION")
    replay.add_argument("--to", dest="last", type=int, metavar="VERSION")
    replay.add_argument("--tag", type=_tag, action="append", metavar="NAME=VALUE")
    replay.add_argument("--max-events", type=_positive, default=1000, metavar="N")
    replay.add_argument("--json", action="store_true")
    return parser
