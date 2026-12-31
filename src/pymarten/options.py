"""Store settings, in Marten's own vocabulary."""

import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import Enum, auto
from typing import TYPE_CHECKING

import sqlalchemy as sa

from pymarten.errors import ConfigurationError
from pymarten.events.write_cache import AggregateWriteCache, RecentlyUsedAggregates
from pymarten.metadata import EVENT_METADATA, Metadata
from pymarten.partitioning import HashPartitions, ListPartitions, ManagedTenantPartitions, RangePartitions, TenantTable
from pymarten.row_security import tenant_setting
from pymarten.schema.parameters import storage_parameters
from pymarten.telemetry import TelemetryOptions

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    import psycopg
    from pydantic import BaseModel

    from pymarten.documents.mapping import Concurrency
    from pymarten.events.side_effects import MessageOutbox
    from pymarten.listeners import ChangeListener, SessionListener
    from pymarten.store import DocumentStore

DEFAULT_TENANT = "*DEFAULT*"
"""The tenant Marten uses when there is no other."""


class UnnamedTenant(str):
    """The default tenant of a session that was asked for without one, which may be a mistake."""

    __slots__ = ()


UNNAMED_TENANT = UnnamedTenant(DEFAULT_TENANT)

_IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]{0,62}")


def check_schema(name: str) -> None:
    # Marten creates its schemas unquoted, so only plain lower-case names can exist.
    if not _IDENTIFIER.fullmatch(name):
        raise ConfigurationError(
            f"{name!r} is not a valid schema name; it can have up to 63 lower-case letters, digits and underscores"
        )


class StreamIdentity(Enum):
    """The type of stream ids."""

    GUID = "uuid"
    STRING = "character varying"


class TenancyStyle(Enum):
    SINGLE = auto()
    CONJOINED = auto()
    """Tenants share tables, separated by a tenant id column."""


class TenantIdStyle(Enum):
    """Whether the case of tenant ids matters. This must be the same as in .NET."""

    CASE_SENSITIVE = auto()
    FORCE_UPPER_CASE = auto()
    FORCE_LOWER_CASE = auto()

    def correct(self, tenant: str) -> str:
        if tenant == DEFAULT_TENANT:
            return tenant
        match self:
            case TenantIdStyle.CASE_SENSITIVE:
                return tenant
            case TenantIdStyle.FORCE_UPPER_CASE:
                return tenant.upper()
            case TenantIdStyle.FORCE_LOWER_CASE:
                return tenant.lower()


class AutoCreate(Enum):
    """What PyMarten may do when the database lacks something the store needs.

    It does so when something is first used. To do it all at once, see `DocumentStore.storage`.
    """

    NONE = auto()
    """Nothing: .NET Marten, or a migration, owns the schema."""
    CREATE_ONLY = auto()
    """Create tables that do not exist. Existing ones are never changed."""
    CREATE_OR_UPDATE = auto()
    """Also change existing tables.

    No table is dropped, but the columns and indexes that the store no longer needs are, with what they hold.
    """
    ALL = auto()
    """Also replace document tables that cannot be changed as needed. **Their documents are lost.**"""


class Casing(Enum):
    """How field names are written to JSON."""

    DEFAULT = auto()
    """As .NET declares its members: ``CustomerId``."""
    CAMEL = auto()
    SNAKE = auto()


class EnumStorage(Enum):
    INTEGER = auto()
    STRING = auto()


class DefinitionTracking(Enum):
    """What happens if a projection has changed, but not its version. See `StoreOptions.track_definitions`."""

    RECORD = "record"
    """Log it with the level `INFO`."""
    WARN = "warn"
    """Log a warning."""
    REFUSE = "refuse"
    """Do not run the projection until it is rebuilt, or the change is accepted."""


class TagStorage(Enum):
    """Where an event store keeps the tags of events. This cannot be changed once it has some."""

    TABLES = auto()
    """In a table for each type of tags. An event can have several of one type."""
    HSTORE = auto()
    """In a column of the events, which needs the extension `hstore`. An event can have one tag of each type."""


@dataclass(frozen=True, slots=True, kw_only=True)
class JsonOptions:
    """Must match the serializer settings of any .NET store that shares the database."""

    casing: Casing = Casing.DEFAULT
    enums: EnumStorage = EnumStorage.INTEGER
    column_enums: EnumStorage | None = None
    """How columns have enums, if not like the JSON: those of duplicated fields and of flat tables."""


@dataclass(frozen=True, slots=True, kw_only=True)
class LateEventDetection:
    """Looks for events that turn up after daemons have gone on without them.

    This happens if a transaction stays open for long, and the daemon was told not to wait for it with
    `DaemonOptions.skip_live_gap_after` or `DocumentStore.advance_high_water_mark_to_latest`. Such an event is logged,
    counted, and noted in `mt_high_water_late_events`. Async projections of single streams build the document again,
    without side effects. Others and subscriptions cannot take in an event out of order. Meanwhile, `compact_stream`
    refuses streams with events that could be late.
    """

    window: timedelta = timedelta(hours=1)
    """How long to look, after the daemon has gone on."""
    interval: timedelta = timedelta(seconds=10)
    """How often to look."""


class TargetServer(Enum):
    """Which of several servers to use. The values are those of `target_session_attrs` of PostgreSQL."""

    ANY = "any"
    """What the connection string says."""
    PRIMARY = "primary"
    STANDBY = "standby"
    """Fail if there is none."""
    PREFER_STANDBY = "prefer-standby"
    """Use the primary server if there is no other."""


@dataclass(frozen=True, slots=True, kw_only=True)
class DocumentDefaults:
    """How document types are stored whose registration does not say otherwise, like the policies of .NET.

    The settings are those of `store.documents.register`. For the tenancy, there is `StoreOptions.tenancy`.
    """

    soft_deleted: bool = False
    concurrency: Concurrency | None = None
    """Snapshots always have revisions."""
    metadata: bool | frozenset[Metadata] = False
    informational: bool = True
    start_indexes_by_tenant: bool = False
    partition_by_deletion: bool = False
    """Keep deleted documents in a partition of their own, for all types that have soft deletes and no other
    partitions."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Hilo:
    """How numeric ids are assigned: in blocks that each process reserves in the table `mt_hilo`.

    Every store on the same database must have the same settings, also in .NET, or the same id could be assigned twice.
    """

    max_lo: int = 1000
    """How many ids there are in a block."""
    sequence_name: str | None = None
    """What the ids are counted under. It is the name of the document class by default, so types that share this name
    share their ids."""

    def __post_init__(self) -> None:
        if self.max_lo < 1:
            raise ConfigurationError("a block needs at least one id")


@dataclass(frozen=True, slots=True, kw_only=True)
class StoreOptions:
    schema: str = "public"
    """Where the tables are. A document type can have another one; see `DocumentRegistry.register`."""
    event_schema: str | None = None
    """That of the events and all that belongs to them, if they are to be apart from the documents."""
    stream_identity: StreamIdentity = StreamIdentity.GUID
    tenancy: TenancyStyle = TenancyStyle.SINGLE
    """Of a `MultiDatabaseStore`, this tells whether tenants that share a database can use the same ids."""
    tenant_id_style: TenantIdStyle = TenantIdStyle.CASE_SENSITIVE
    allow_default_tenant: bool = True
    """Whether sessions and bulk inserts can be for `DEFAULT_TENANT`, or for none if nothing they use is multi-tenant.

    `False` finds code that forgets the tenant. Within a session, ``for_tenant(DEFAULT_TENANT)`` is still possible.
    """
    json: JsonOptions = field(default_factory=JsonOptions)
    auto_create: AutoCreate = AutoCreate.NONE
    event_metadata: bool | frozenset[Metadata] = False
    """Record causation ids, correlation ids, headers and user names of events, or only some of these, as in
    ``frozenset({Metadata.CORRELATION_ID, Metadata.CAUSATION_ID})``. The user name is `Metadata.LAST_MODIFIED_BY`.

    An existing event store decides this for itself, unless `auto_create` allows changing it. Then the append function
    is replaced, so all stores that share the schema must record the same, including those of .NET.
    """
    message_outbox: MessageOutbox | None = None
    """Where the messages go that projections and sessions publish. Without one, they are discarded."""
    inline_side_effects: bool = True
    """Whether projections that run inline have side effects. Those in the daemon always do."""
    listeners: tuple[SessionListener, ...] = ()
    """Learn what all sessions do."""
    async_listeners: tuple[ChangeListener, ...] = ()
    """Learn what the daemons of this store save."""
    extensions: frozenset[str] = frozenset()
    """Extensions of PostgreSQL that documents need, and that are created with their tables.

    That includes `vector` even without this if there is a `VectorIndex`, and `postgis` with a `SpatialIndex`.
    """
    schema_objects: tuple[sa.Table | TenantTable | str, ...] = ()
    """Your own tables, functions and sequences, to be created and updated with those of the store::

        schema_objects=(
            sa.Table("rates", sa.MetaData(), sa.Column("currency", sa.String, primary_key=True)),
            "create sequence {schema}.invoice_numbers",
        )

    In SQL, ``{schema}`` is the schema of the store, and everything has to be in there. This is done by
    `apply_all_configured_changes_to_database`. If `auto_create` allows it, `queue_sql` does the same when it is first
    used. A `TenantTable` has a partition for each tenant.
    What you remove from here stays in the database.
    """
    schema_role: str | None = None
    """The role that changes the schema, and owns all that is created. The user of the connection must be a member.

    It needs the right to create schemas, unless they exist. Extensions are still created by the user of the connection.
    To give rights on all tables to somebody else, tell PostgreSQL once::

        alter default privileges for role owner in schema shop grant select on tables to reporting
    """
    ngrams_without_accents: bool = False
    """Let `ngram_search` and `NgramIndex` take é for e, with the extension `unaccent`, which must be in `public`.

    This is `UseNGramSearchWithUnaccent` in .NET. Indexes that exist are built again when the schema is updated.
    """

    ignored_event_indexes: frozenset[str] = frozenset()
    """Names of indexes on the event store's tables that are up to others, and are not created, changed or dropped.

    These can be indexes of your own, but also one that the store would otherwise create, and that you want to build at
    a quiet time.
    """

    unique_event_ids: bool = False
    """Refuse events with an id that another one has. With partitions, this holds within each of them."""

    index_event_types: bool = False
    """Have an index for finding events by type.

    It speeds up projections of few events among many others, and rebuilding them. Appending gets a little slower.
    """

    mandatory_stream_types: bool = False
    """Refuse to start a stream without saying for which aggregate, with `StreamTypeMissingError`."""

    partition_archived_streams: bool = False
    """Keep archived streams and their events in partitions of their own, so that they slow nothing down.

    This pays off for large event stores that archive most streams, and makes each append a little slower. Turning it on
    copies all events, so do that while nothing else runs. It cannot be turned off again.
    """
    strict_stream_ids: bool | None = None
    """Remember the ids of all streams, so that nobody can start one with the id of an archived stream.

    Only partitions make that possible, so by default, this is on with them.
    """

    partition_tenants: ListPartitions | RangePartitions | HashPartitions | ManagedTenantPartitions | None = None
    """Split the tables of all multi-tenant documents by `Metadata.TENANT_ID`, except for those registered otherwise.

    With `ManagedTenantPartitions`, add tenants before they store anything.
    """

    row_level_security: bool | str = False
    """Let PostgreSQL itself keep the documents of tenants apart, also from SQL that forgets to.

    The tables of multi-tenant documents get a policy, and sessions tell PostgreSQL their tenant with the setting
    `app.tenant_id`, or another one whose name you give. It has no effect on superusers and roles with `BYPASSRLS`, so
    use another role. Events have no such policy.
    """

    partition_events_by_tenant: bool = False
    """Give each tenant partitions for its events and streams, and an event sequence of its own.

    This pays off for many tenants with many events. The daemon then runs each projection once for each tenant, so that
    none waits for another. It needs `TenancyStyle.CONJOINED`, and `store.storage.add_tenants()` before a tenant can
    append events. An event store that has events without these partitions cannot get them.
    """

    tag_version_fill_factor: int | None = None
    """How full PostgreSQL makes the pages of the table with the versions of tags, in percent.

    Boundaries update its rows all the time. With many different tags, free space for that saves work and disk space.
    """

    tag_storage: TagStorage = TagStorage.TABLES
    build_tag_index_concurrently: bool = False
    """Whether the index of `TagStorage.HSTORE` is built without blocking those who append events, if there are some.

    As with `Index(concurrent=True)`, only `store.storage.apply_all_configured_changes_to_database()` does this.
    """
    auto_discover_tag_types: bool = True
    """Whether typed ids of aggregates, and types of fields marked with `EventTag`, are tag types too."""
    track_definitions: DefinitionTracking | None = None
    """Remember how each inline and async projection was defined, and notice if that changes but its version does not.

    The table `mt_projection_definitions` is for this. By default, nothing is compared.
    """
    aggregate_write_cache: AggregateWriteCache = field(
        default_factory=RecentlyUsedAggregates, compare=False, repr=False
    )
    """Where `store.events.cache_for_writing` keeps aggregates. By default, these are the 1000 last used ones."""
    remembered_boundaries: int = 1000
    """How many states `store.events.cache_by_tags` keeps: those that were used last."""
    command_timeout: timedelta | None = None
    """How long each statement of a session may take. Without this, what the server says holds, and usually nothing.

    In .NET, this is 5 seconds unless told otherwise.
    """
    pool_size: int = 10
    """The most connections that a store has open at once, for each database. The daemon has a few of its own."""
    check_connections_after: timedelta | None = timedelta(seconds=15)
    """How long to wait for the database before asking it, over another connection, whether it is still working.

    If it is not, the connection was lost without notice, for example by a firewall. Then it is closed, which raises an
    `OperationalError` like any broken connection, and the daemon tries again. Statements can take as long as they need.
    There is no such check behind a pooler like PgBouncer, or with `None`.
    """
    read_from: TargetServer = TargetServer.ANY
    """Which server sessions that only read should use, if there are several.

    This needs a connection string that names them all, such as ``host=one,two dbname=shop``. Standby servers are
    slightly behind, so what was just saved may be missing there. Everything else then uses the primary server.
    """
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)
    """What time it is, for the timestamps of new events. Tests can replace this."""
    translate_error: Callable[[psycopg.Error], Exception | None] | None = None
    """Turn errors of the database into those of the application, or return `None` to leave them as they are::

        def translate(error: psycopg.Error) -> Exception | None:
            return LimitExceeded() if error.sqlstate == "SH001" else None

    This is for reading and saving with a session. It is not asked about temporary errors, which are tried again.
    """
    document_defaults: DocumentDefaults = field(default_factory=DocumentDefaults)
    hilo: Hilo = field(default_factory=Hilo)
    """How numeric ids are assigned, for document types that do not say otherwise."""
    telemetry: TelemetryOptions = field(default_factory=TelemetryOptions)
    """What to report to OpenTelemetry, if the application has set it up."""
    event_names: Callable[[type[BaseModel]], str] | None = None
    """How event types are named in the database, unless you name them with ``store.events.register_as``.

    By default, that is the name of the class: `created`. With `nested_event_alias`, it is preceded by those of the
    classes that it is nested in, as in `user_events.created`. This has to be as in the .NET applications that use the
    same events, where it is the ``EventNamingStyle``. Do not change it once there are events.
    """
    notify_daemons: bool = False
    """Whether every append wakes the daemons, so that async projections follow at once.

    Daemons of stores with this setting listen for it, with one more connection to each database. It must not go through
    a pooler that shares connections between transactions. Daemons still look for events regularly as well. PostgreSQL
    commits transactions that notify one after the other, which slows down very many appends at the same time.
    """
    late_events: LateEventDetection | None = None
    """Whether to look for events that daemons have missed."""
    initial_data: tuple[Callable[[DocumentStore], Awaitable[None]], ...] = ()
    """What `DocumentStore.populate_initial_data` calls. These functions must not mind data that is already there."""

    @property
    def has_strict_stream_ids(self) -> bool:
        return self.partition_archived_streams if self.strict_stream_ids is None else self.strict_stream_ids

    @property
    def schema_of_events(self) -> str:
        return self.event_schema or self.schema

    @property
    def recorded_event_metadata(self) -> frozenset[Metadata]:
        """What `event_metadata` stands for."""
        if isinstance(self.event_metadata, bool):
            return frozenset(EVENT_METADATA if self.event_metadata else ())
        return self.event_metadata

    def __post_init__(self) -> None:
        check_schema(self.schema)
        check_schema(self.schema_of_events)
        if not all(name.strip() for name in self.ignored_event_indexes):
            raise ConfigurationError("the name of an index to ignore is empty")
        if others := self.recorded_event_metadata - EVENT_METADATA.keys():
            names = ", ".join(sorted(other.name for other in others))
            raise ConfigurationError(f"{names} cannot be chosen as event_metadata")
        if self.pool_size < 1:
            raise ConfigurationError("a store needs at least one connection")
        tenant_setting(self.row_level_security)
        if self.tag_version_fill_factor is not None:
            storage_parameters({"fillfactor": self.tag_version_fill_factor})
        if self.build_tag_index_concurrently and self.tag_storage is not TagStorage.HSTORE:
            raise ConfigurationError("`build_tag_index_concurrently` needs tag_storage=TagStorage.HSTORE")
        if self.partition_tenants and self.partition_tenants.field is not Metadata.TENANT_ID:
            raise ConfigurationError("the field for `partition_tenants` must be Metadata.TENANT_ID")
        for found in self.schema_objects:
            if isinstance(found, TenantTable):
                if not isinstance(self.partition_tenants, ManagedTenantPartitions):
                    raise ConfigurationError(f"{found.table.name} needs `partition_tenants=ManagedTenantPartitions()`")
                if found.table.schema not in (None, self.schema):
                    raise ConfigurationError(f"{found.table.name} must be in the schema of the store")
        if self.partition_events_by_tenant and self.tenancy is not TenancyStyle.CONJOINED:
            raise ConfigurationError("`partition_events_by_tenant` needs tenancy=TenancyStyle.CONJOINED")
        if self.partition_events_by_tenant and self.partition_archived_streams:
            raise ConfigurationError("`partition_events_by_tenant` excludes `partition_archived_streams`")
