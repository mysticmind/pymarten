"""PyMarten changes a schema that .NET Marten 10.7 made as .NET itself does, and .NET accepts the result."""

import re
from datetime import UTC, datetime
from decimal import Decimal
from enum import IntEnum
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    Concurrency,
    DocumentSession,
    DocumentStore,
    Index,
    Metadata,
    SchemaMismatchError,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    fields,
)
from tests.compat.bridge import DotnetError, DotnetMarten
from tests.database import MartenDatabases


class Priority(IntEnum):
    NORMAL = 0
    EXPRESS = 1


class Destination(BaseModel):
    city: str


class Crate(BaseModel):
    id: UUID
    name: str
    label: str
    checked_at: datetime
    weight: Decimal
    priority: Priority
    sealed: bool
    packed_at: datetime
    owner_id: UUID | None
    to: Destination | None


class HeavyCrate(Crate):
    lift: int = 0


class SteelCrate(HeavyCrate):
    pass


class Special:
    class GlassCrateV2x(Crate):
        pass


class Invoice(BaseModel):
    id: int = 0
    customer: str
    version: int = 0


class OrderShipped(BaseModel):
    carrier: str


def new_store(conninfo: str, schema: str, setup: set[str]) -> DocumentStore:
    options = StoreOptions(
        schema=schema,
        event_schema=f"{schema}_events" if "apart" in setup else None,
        stream_identity=StreamIdentity.STRING if "string_streams" in setup else StreamIdentity.GUID,
        tenancy=TenancyStyle.CONJOINED if "tenants" in setup else TenancyStyle.SINGLE,
        event_metadata=frozenset({Metadata.CORRELATION_ID, Metadata.CAUSATION_ID})
        if "event_ids" in setup
        else "event_metadata" in setup,
        row_level_security="secured" in setup,
    )
    store = DocumentStore(conninfo, options)
    store.events.register(OrderShipped)
    if "only_events" in setup:
        return store
    names = {
        "indexes": [Index("label"), Index("checked_at")],
        "unique": [Index("name", unique=True)],
        "renamed_index": [Index("name", name="crate_index")],
        "changed_index": [Index("weight", name="crate_index")],
    }
    duplicated = ["name", "weight", "packed_at", "priority", "owner_id", "sealed", "to.city"]
    subclasses: dict[type[Crate], str | None] = {HeavyCrate: None, Special.GlassCrateV2x: None, SteelCrate: "steel"}
    store.documents.register(
        Crate,
        schema=f"{schema}_crates" if "apart" in setup else None,
        soft_deleted="soft_deleted" in setup,
        concurrency=Concurrency.OPTIMISTIC
        if "optimistic" in setup
        else Concurrency.REVISIONS
        if "revisions" in setup
        else Concurrency.NONE,
        metadata="metadata" in setup,
        gin_index="gin" in setup,
        indexes=[index for name, indexes in names.items() if name in setup for index in indexes],
        duplicated=[
            *(duplicated if "duplicated" in setup else []),
            *(["lift"] if "hierarchy" in setup else []),
        ],
        subclasses=subclasses if "hierarchy" in setup else None,
        row_level_security="app.org_id" if "other_setting" in setup else False if "exception" in setup else None,
    )
    if "numbered" in setup:
        store.documents.register(Invoice, concurrency=Concurrency.REVISIONS)
    return store


def neutral(value: object, schema: str) -> str:
    # .NET quotes "now()" in the default of one column, which makes it the time when the table was created.
    # Some schemas belong to a store whose schema has the start of their names.
    start = re.sub("_(events|crates)$", "", schema)
    return re.sub(r"^'\d{4}-.*'::", "'now'::", str(value).replace(start, "schema"))


class Schemas:
    """Two copies of one schema, made and filled by .NET: one for each side to change."""

    def __init__(self, bridge: DotnetMarten, conninfo: str) -> None:
        self.conninfo = conninfo
        self.theirs, self.ours = f"theirs_{uuid4().hex}", f"ours_{uuid4().hex}"
        self._bridge = bridge

    def dotnet(self, command: str, schema: str, setup: set[str], auto_create: str = "CreateOrUpdate") -> None:
        options = StoreOptions()
        self._bridge(command, self.conninfo, options, schema=schema, setup=sorted(setup), start=auto_create)

    def create(self, setup: set[str]) -> None:
        for schema in (self.theirs, self.ours):
            self.dotnet("migrate", schema, setup)
            self.dotnet("fill", schema, setup)

    def describe(self, schema: str) -> dict[str, list[Any]]:
        """Everything in the schema that matters, in terms that are the same for any schema."""
        queries = {
            "columns": "select table_name, column_name, data_type, character_maximum_length, numeric_precision,"
            " column_default, is_nullable from information_schema.columns where table_schema = %(schema)s",
            "indexes": "select tablename, indexname, indexdef from pg_indexes where schemaname = %(schema)s",
            "constraints": "select conrelid::regclass::text, conname, pg_get_constraintdef(oid) from pg_constraint"
            " where connamespace = %(schema)s::regnamespace and contype <> 'n'",
            "functions": "select proname, regexp_replace(pg_get_functiondef(oid), '\\s+', '', 'g') from pg_proc"
            " where pronamespace = %(schema)s::regnamespace",
            "partitions": "select oid::regclass::text, pg_get_partkeydef(oid), pg_get_expr(relpartbound, oid)"
            " from pg_class where relnamespace = %(schema)s::regnamespace and relkind in ('r', 'p')",
            "policies": "select tablename, policyname, permissive, roles::text, cmd, qual, with_check from pg_policies"
            " where schemaname = %(schema)s",
            "secured": "select relname, relrowsecurity, relforcerowsecurity from pg_class"
            " where relnamespace = %(schema)s::regnamespace and relkind in ('r', 'p')",
            "storage": "select relname, array(select unnest(reloptions) order by 1) from pg_class"
            " where relnamespace = %(schema)s::regnamespace and relkind in ('r', 'p')",
            "sequences": "select sequencename, last_value from pg_sequences where schemaname = %(schema)s",
        }
        with psycopg.connect(self.conninfo) as connection:
            found = {name: connection.execute(query, {"schema": schema}).fetchall() for name, query in queries.items()}
            return {
                name: sorted(tuple(neutral(value, schema) for value in row) for row in rows)
                for name, rows in found.items()
            }

    def rows(self, schema: str) -> dict[str, list[Any]]:
        """What is stored, except for what differs with every save."""
        changing = ["mt_last_modified", "timestamp", "created", "mt_created_at", "last_updated"]
        with psycopg.connect(self.conninfo) as connection:
            result = {}
            for table in ("mt_doc_crate", "mt_streams", "mt_events"):
                if connection.execute("select to_regclass(%s)", (f"{schema}.{table}",)).fetchone() == (None,):
                    continue
                query = sql.SQL("select to_jsonb(t) - %s::text[] from {} t").format(sql.Identifier(schema, table))
                rows = [row for (row,) in connection.execute(query, (changing,))]
                for row in rows:
                    # Random, unless they are revisions. Event ids are too.
                    if isinstance(row.get("mt_version"), str):
                        row["mt_version"] = UUID(row["mt_version"]).version is not None
                    if table == "mt_events":
                        del row["id"]
                result[table] = sorted(rows, key=str)
            return result


@pytest.fixture
def schemas(dotnet_marten: DotnetMarten, marten_databases: MartenDatabases) -> Schemas:
    return Schemas(dotnet_marten, marten_databases.empty())


CHANGES = [
    ("", "duplicated"),
    ("duplicated", ""),
    ("duplicated", "duplicated indexes soft_deleted"),
    ("", "indexes unique gin"),
    ("indexes unique gin", ""),
    ("renamed_index", "changed_index"),
    ("indexes", "duplicated indexes"),
    ("", "soft_deleted metadata numbered"),
    ("soft_deleted metadata", ""),
    ("optimistic", "revisions"),
    ("", "tenants"),
    ("", "hierarchy"),
    ("hierarchy soft_deleted", "hierarchy soft_deleted duplicated optimistic"),
    ("duplicated indexes soft_deleted", "tenants duplicated indexes soft_deleted"),
    ("tenants", "tenants secured"),
    ("tenants secured", "tenants duplicated"),
    ("tenants secured", "tenants secured other_setting duplicated soft_deleted"),
    ("tenants secured", "tenants secured exception"),
    ("tenants", "tenants other_setting"),
    ("tenants other_setting", "tenants secured"),
    ("", "event_metadata"),
    ("event_metadata", ""),
    ("", "event_ids"),
    ("event_metadata", "event_ids tenants"),
    ("only_events string_streams event_ids", "only_events string_streams event_metadata"),
    ("only_events string_streams", "string_streams event_metadata duplicated"),
]


@pytest.mark.parametrize(("before", "after"), CHANGES)
async def test_both_sides_change_a_schema_alike(schemas: Schemas, before: str, after: str) -> None:
    schemas.create(set(before.split()))
    setup = set(after.split())
    store = new_store(schemas.conninfo, schemas.ours, setup)
    assert (
        before == ""
        or not await new_store(schemas.conninfo, schemas.ours, set(before.split())).storage.create_migration()
    )

    schemas.dotnet("migrate", schemas.theirs, setup)
    assert await store.storage.apply_all_configured_changes_to_database()

    ours, theirs = schemas.describe(schemas.ours), schemas.describe(schemas.theirs)
    assert {kind: difference for kind in ours if (difference := set(ours[kind]) ^ set(theirs[kind]))} == {}
    assert schemas.rows(schemas.ours) == schemas.rows(schemas.theirs)
    schemas.dotnet("assert_schema", schemas.ours, setup)
    for schema in (schemas.ours, schemas.theirs):
        await new_store(schemas.conninfo, schema, setup).storage.assert_database_matches_configuration()


@pytest.mark.parametrize(("before", "after"), [("only_events", "string_streams only_events"), ("string_streams", "")])
async def test_neither_side_changes_the_type_of_stream_ids(schemas: Schemas, before: str, after: str) -> None:
    schemas.create(set(before.split()))
    description, rows = schemas.describe(schemas.ours), schemas.rows(schemas.ours)
    setup = set(after.split())
    with pytest.raises(DotnetError, match="MartenSchemaException"):
        schemas.dotnet("migrate", schemas.theirs, setup)
    with pytest.raises(SchemaMismatchError, match="stream ids are"):
        await new_store(schemas.conninfo, schemas.ours, setup).storage.apply_all_configured_changes_to_database(
            AutoCreate.ALL
        )
    assert (schemas.describe(schemas.ours), schemas.rows(schemas.ours)) == (description, rows)


@pytest.mark.parametrize(
    "settings",
    [
        "duplicated indexes numbered",
        "tenants gin renamed_index event_metadata",
        "string_streams soft_deleted metadata secured tenants",
    ],
)
async def test_schemas_of_their_own(schemas: Schemas, settings: str) -> None:
    """Events and documents of one type are apart from the rest."""
    setup = {"apart", *settings.split()}
    stores = {schema: new_store(schemas.conninfo, schema, setup) for schema in (schemas.theirs, schemas.ours)}
    schemas.dotnet("migrate", schemas.theirs, setup)
    await stores[schemas.ours].storage.apply_all_configured_changes_to_database()
    for suffix in ("", "_events", "_crates"):
        assert schemas.describe(schemas.ours + suffix) == schemas.describe(schemas.theirs + suffix), suffix
    schemas.dotnet("assert_schema", schemas.ours, setup)
    await stores[schemas.theirs].storage.assert_database_matches_configuration()

    for schema, store in stores.items():
        schemas.dotnet("fill", schema, setup)
        tenant = "acme" if "tenants" in setup else None
        async with store, store.lightweight_session(tenant=tenant) as session:
            assert {crate.name for crate in await session.query(Crate).to_list()} == {"it's 100%", "empty"}
            [stream] = await session.events.query_stream_states().to_list()
            session.events.append(stream.id, OrderShipped(carrier="India Post"))
            session.patch_where(Crate, fields(Crate).name == "empty").set(fields(Crate).name, "full")
            await session.save_changes()
            events = await session.events.fetch_stream(stream.id)
            assert [event.version for event in events] == [1, 2, 3]
    for suffix, tables in (("_events", 2), ("_crates", 1)):
        rows = schemas.rows(schemas.ours + suffix)
        assert rows == schemas.rows(schemas.theirs + suffix)
        assert len(rows) == tables


async def test_revisions_can_be_given_up(schemas: Schemas) -> None:
    """.NET fails at this, with an error from PostgreSQL. It does accept the result."""
    schemas.create({"revisions"})
    with pytest.raises(DotnetError, match="MartenSchemaException"):
        schemas.dotnet("migrate", schemas.theirs, {"optimistic"})
    await new_store(schemas.conninfo, schemas.ours, {"optimistic"}).storage.apply_all_configured_changes_to_database()
    schemas.dotnet("assert_schema", schemas.ours, {"optimistic"})


async def test_dotnet_accepts_a_schema_that_python_made(schemas: Schemas) -> None:
    setup = {
        "tenants",
        "secured",
        "duplicated",
        "indexes",
        "unique",
        "gin",
        "soft_deleted",
        "revisions",
        "metadata",
        "event_metadata",
        "numbered",
        "hierarchy",
    }
    store = new_store(schemas.conninfo, schemas.ours, setup)
    script = await store.storage.to_database_script()
    with psycopg.connect(schemas.conninfo) as connection:
        connection.execute(script.encode())
    schemas.dotnet("assert_schema", schemas.ours, setup)


@pytest.mark.parametrize("soft", [False, True])
async def test_both_sides_use_a_hierarchy_alike(schemas: Schemas, soft: bool) -> None:
    """Each step is taken by one side in each schema. Then, both sides find the same in both."""
    setup = {"hierarchy", *(["soft_deleted"] if soft else [])}
    options = StoreOptions()

    def dotnet(schema: str, step: str = "") -> dict[str, Any]:
        return schemas._bridge("hierarchy", schemas.conninfo, options, schema=schema, setup=sorted(setup), start=step)

    ids = [UUID(int=n << 96) for n in range(5)]
    c, h = fields(Crate), fields(HeavyCrate)

    def crate[T: Crate](model: type[T], number: int, name: str, **more: Any) -> T:  # noqa: ANN401
        moment = datetime(1, 1, 1, tzinfo=UTC)
        return model(
            id=ids[number], name=name, label="", checked_at=moment, weight=Decimal(0), priority=Priority.NORMAL,
            sealed=False, packed_at=moment, owner_id=None, to=None, **more,
        )  # fmt: skip

    async def python(session: DocumentSession, step: str) -> None:
        match step:
            case "store":
                session.store(
                    crate(Crate, 1, "plain"),
                    crate(HeavyCrate, 2, "heavy", lift=2),
                    crate(SteelCrate, 3, "steel", lift=3),
                    crate(Special.GlassCrateV2x, 4, "glass"),
                )
            case "change":
                heavy = await session.load(Crate, ids[2])
                assert isinstance(heavy, HeavyCrate)
                heavy.lift = 20
                session.store(heavy)
            case "delete_by_the_wrong_class":
                session.delete(HeavyCrate, ids[1])
            case "delete_where":
                session.delete_where(HeavyCrate, h.name != "")
        await session.save_changes()

    async def found(session: DocumentSession) -> dict[str, list[str]]:
        models = {"crates": Crate, "heavy": HeavyCrate, "steel": SteelCrate, "glass": Special.GlassCrateV2x}
        return {
            name: [
                f"{type(crate).__name__} {crate.name} {crate.lift if isinstance(crate, HeavyCrate) else ''}"
                for crate in await session.query(model).order_by(c.id).to_list()
            ]
            for name, model in models.items()
        }

    async with (
        new_store(schemas.conninfo, schemas.ours, setup) as ours,
        new_store(schemas.conninfo, schemas.theirs, setup) as theirs,
        ours.lightweight_session() as in_ours,
        theirs.lightweight_session() as in_theirs,
    ):
        for schema in (schemas.ours, schemas.theirs):
            schemas.dotnet("migrate", schema, setup)
        for step in ("store", "change", "delete_by_the_wrong_class", "delete_where"):
            await python(in_ours, step)
            expected = dotnet(schemas.theirs, step)
            assert (step, dotnet(schemas.ours)) == (step, expected)
            assert (step, await found(in_ours)) == (step, expected)
            assert (step, await found(in_theirs)) == (step, expected)
