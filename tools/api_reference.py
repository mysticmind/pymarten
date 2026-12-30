"""Writes the API reference of the documentation from the docstrings, as Markdown for VitePress.

    uv run --group docs python tools/api_reference.py docs/reference

Every public name has a place in `PAGES`. This fails if one has none, so that a new one cannot be forgotten.
"""

import inspect
import re
import sys
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import NamedTuple

import griffe


class Page(NamedTuple):
    title: str
    about: str
    names: str
    """What the package exports, or the path of something else that users meet, such as what a method returns."""


PAGES = {
    "store": Page(
        "Store and sessions",
        "Opening a store, and reading and writing with it.",
        "DocumentStore StoreOptions QuerySession DocumentSession SessionOptions TransactionParticipant TargetServer"
        " AutoCreate JsonOptions Casing EnumStorage json_names DocumentDefaults Hilo cleaning.DatabaseCleaner"
        " npgsql.from_npgsql npgsql.to_npgsql npgsql.command_timeout_of",
    ),
    "documents": Page(
        "Documents",
        "Registering document types, and changing parts of documents.",
        "documents.mapping.DocumentRegistry Concurrency Duplicate ForeignKey CascadeAction BinaryData Int64 Metadata"
        " DocumentMetadata Patch BulkInsertMode DocumentUsage DocumentIndexUsage IndexUsage StoredIndex",
    ),
    "queries": Page(
        "Queries",
        "What `session.query` returns, and what conditions are made of.",
        "Query Page CursorPage JsonResults Command fields col each asc desc not_ documents.expressions.Expression"
        " documents.expressions.Field documents.expressions.Moment documents.expressions.Items"
        " documents.expressions.Entries documents.expressions.Cases",
    ),
    "search": Page(
        "Indexes and search",
        "Indexes, full-text search, vectors and places.",
        "Index IndexMethod IndexCasing GinIndex NgramIndex FullTextIndex TextWeight TextSearch text_search"
        " documents.search.TextMatch VectorIndex VectorDistance VectorMatch HybridMatch VectorTextMatch SpatialIndex"
        " SpatialType spatial documents.spatial.Spatial geometry.Point geometry.MultiPoint geometry.LineString"
        " geometry.MultiLineString geometry.Polygon geometry.MultiPolygon",
    ),
    "events": Page(
        "Events",
        "Appending, reading and looking after events.",
        "events.registry.EventRegistry events.operations.QueryEventStore events.operations.EventStore Event NewEvent"
        " EventStream StreamState StreamIdentity Decide Decision EventQuery StreamQuery has_tag Archived Compacted"
        " PendingAppend NewStream AggregateStep NaturalKey MappedNaturalKey natural_key_source nested_event_alias"
        " EventBinarySerializer binary_event RewriteCursor RewriteProgress EventStoreStatistics EventStoreUsage"
        " AggregateStreamStats StreamLength DocumentEvents AggregateWriteCache AggregateKey CachedAggregate"
        " RecentlyUsedAggregates",
    ),
    "tags": Page(
        "Tags",
        "Deciding on the events of several streams.",
        "TagQuery EventTag TagType TagStorage EventBoundary",
    ),
    "projections": Page(
        "Projections",
        "Building documents and tables from events.",
        "events.projections.ProjectionRegistry applies projects SnapshotLifecycle ProjectionLifecycle"
        " SingleStreamProjection MultiStreamProjection EventGrouping IdentityAccess EventProjection"
        " FlatTableProjection RowChanges CompositeProjection VectorProjection Embedder ActionType References Updated"
        " ProjectionDeleted EventSlice MessageOutbox MessageBatch MessageMetadata ProjectionUsage DefinitionTracking"
        " ProjectionDefinitionState StoredDefinition ProjectionDefinition DefinitionChange ComponentChange ChangeNeeds",
    ),
    "daemon": Page(
        "Daemon and subscriptions",
        "Running projections in the background, and following how far they are.",
        "ProjectionDaemon DaemonOptions DaemonMode StartFrom RebuildStrategy RebuildPlan RebuildState"
        " Subscription SubscriptionController SubscriptionSession"
        " EventRange DeadLetterEvent ParkedIdentity ParkedResult ParkedOutcome ShardState ProjectionStatus"
        " ProjectionProgress ProjectionFailure ProjectionWait WaitOutcome EventPosition EventSpan ScanProgress"
        " HighWaterPreview HighWaterAdvance AdvanceOutcome LateEventDetection",
    ),
    "tenancy": Page(
        "Tenants and databases",
        "Keeping tenants apart, in one database or in several.",
        "TenancyStyle TenantIdStyle DEFAULT_TENANT MultiDatabaseStore MultiDatabaseDaemon Tenancy TenantDatabase"
        " StaticDatabases DatabaseTable SingleServer NewDatabase DatabasePool PooledDatabase TenantAssignment"
        " HashAssignment SmallestDatabase ExplicitAssignment ConjoinedToPartitionedMigration TenantToMigrate"
        " TenantMigrationResult",
    ),
    "schema": Page(
        "Schema",
        "Creating and changing tables, and splitting them into partitions.",
        "MartenStorage Migration ListPartitions RangePartitions HashPartitions RollingPartitions Period"
        " ManagedTenantPartitions TenantTable Hypertable ContinuousAggregate",
    ),
    "operations": Page(
        "Listeners, telemetry, health and testing",
        "Watching an application, and testing it.",
        "SessionListener ChangeListener ChangeSet DeletedDocument TelemetryOptions TrackLevel health.HealthStatus"
        " health.HealthReport health.HealthCheck health.ProjectionLagCheck health.HighWaterCheck"
        " health.ParkedIdentitiesCheck testing.ProjectionScenario testing.StubEventStream cli.main cli.run",
    ),
    "errors": Page("Errors", "All of them are a `MartenError`.", "errors.*"),
}
_HELPERS = {"npgsql", "geometry", "health", "testing", "cli"}
"""Modules that are imported from by their name."""
_INTERNAL = re.compile(
    r"\b(EventStoreContext|DocumentStorage|DocumentMapping|DocumentRegistry|Reader|_Path|_Pending\w*|StoreModel|Query\[str\]"
    r"|SQLCompiler|OperatorType|EventRegistry|Lifeline|PendingStream|_\w+Context|FromClause|JsonSerializer)\b"
)
"""What only the package itself passes around, so a function that wants one is not for users."""
_HIDDEN = {
    "after", "compatible", "column_of_enum", "described", "each", "expect", "expression", "for_stored_tenant",
    "id_field_of", "inherit_cache", "mapping_for", "part_of", "place", "project_documents", "reads_with",
    "referenced_by", "scoped_session", "session_tenant", "table_of", "tenant_settings", "where_clauses", "whole",
    "write",
}  # fmt: skip
_HIDDEN_IN = {
    "EventStore": "remember hand_over_global prepare flush finish finish_projections clear pending_appends is_pending"
    " has_appends",
    "SubscriptionSession": "flush",
    "EventRegistry": "types has_own_types has_shared_names upcaster_for binary_serializer_for mask register_missing"
    " aliases_of dotnet_type_of sharing type_for",
    "ProjectionRegistry": "inline asynchronous global_aggregates schema_objects natural_keys stored aggregate_types"
    " typed_ids grouping_tags snapshot_source prepare is_global key_of_streams find find_member async_builders_of"
    " find_async registered_source_of aggregator_of typed_id_of check_key_is_registered source_of",
    "SingleStreamProjection": "enriched_types annotate enriches has_side_effects aggregate_type explicit_code enrich",
    "MultiStreamProjection": "enriched_types annotate enriches has_side_effects aggregate_type explicit_code enrich"
    " spans_tenants rolls_up_tenants slice_index shares_documents tag_types groups_by_stream groups_only_by_tag"
    " can_be_reversed event_types check_rules group_of group",
    "EventProjection": "event_types apply handles handlers",
    "FlatTableProjection": "event_types prepare",
    "VectorProjection": "event_types prepare search",
    "CompositeProjection": "event_types stages stream_type",
    "SubscriptionController": "failure",
    "ProjectionDaemon": "runs",
    "MartenStorage": "own_objects create_own_objects provide_tenant",
    "MultiDatabaseStore": "unopened",
    "TagType": "base column_type parameter wrap names_stream",
    "NewDatabase": "statement",
    "TextMatch": "type",
    "ListPartitions": "owner bounds",
    "RangePartitions": "owner bounds",
    "HashPartitions": "owner bounds",
    "RollingPartitions": "owner bounds",
    "Period": "start_in start_of move",
    "SingleServer": "planned provide has_database find databases holds",
    "StaticDatabases": "find databases holds",
    "DatabaseTable": "find databases holds",
    "DatabasePool": "locate knows find databases holds provide",
    "TenantDatabase": "of_dotnet",
    "TenantIdStyle": "correct",
    "DocumentSession": "close",
    "RecentlyUsedAggregates": "take store clear",
    "EventQuery": "tenants positions as_counterpart",
    "StreamQuery": "tenants as_counterpart",
}
"""What is only public for other modules of the package, by class."""
_WIDTH = 100


def main(target: Path) -> None:
    package = griffe.load("pymarten", search_paths=[Path(__file__).parents[1] / "src"])
    if not isinstance(package, griffe.Module):
        raise SystemExit("this is no package")
    exports = [str(name).strip("'\"") for name in package.exports or ()]
    places = {name: slug for slug, page in PAGES.items() for name in _names(package, page)}
    if missing := [name for name in exports if name not in places]:
        raise SystemExit(f"no page of the reference has {', '.join(missing)}")
    target.mkdir(parents=True, exist_ok=True)
    known = {name.rpartition(".")[2]: slug for name, slug in places.items()}
    for name in known:
        if name != name.lower() and name.lower() in known:
            _ANCHORS[name] = f"{name.lower()}-class"
    for slug, page in PAGES.items():
        text = "\n".join(_page(package, slug, page, known))
        (target / f"{slug}.md").write_text(re.sub(r"\n{3,}", "\n\n", text).strip() + "\n")
    rows = [f"- [{page.title}](./{slug}.md): {_lower(page.about)}" for slug, page in PAGES.items()]
    head = [
        "# API reference",
        "",
        "This is made from the docstrings of the code, which your editor also shows. The guide explains how the parts"
        " work together.",
        "",
        "Import what has no module in front of its name from `pymarten`.",
        "",
    ]
    (target / "index.md").write_text("\n".join([*head, *rows]) + "\n")


_ANCHORS = dict[str, str]()
"""For classes with the name of a function, but for its case."""


def _anchor(name: str) -> str:
    return _ANCHORS.get(name, name.lower())


def _lower(text: str) -> str:
    return text if text.startswith("All ") else text[0].lower() + text[1:]


def _names(package: griffe.Module, page: Page) -> list[str]:
    if page.names == "errors.*":
        errors = package["errors"]
        return [
            name for name, found in errors.members.items() if isinstance(found, griffe.Class) and name.endswith("Error")
        ]
    return page.names.split()


def _find(package: griffe.Module, name: str) -> griffe.Object:
    if name not in package.members and "." not in name:
        name = f"errors.{name}"
    found = package[name]
    return found.final_target if isinstance(found, griffe.Alias) else found


def _page(package: griffe.Module, slug: str, page: Page, known: dict[str, str]) -> Iterator[str]:
    yield from ("---", "outline: 2", "---", "", f"# {page.title}", "", page.about, "")
    for name in _names(package, page):
        found, short = _find(package, name), name.rpartition(".")[2]
        links = _Links(known, slug, short)
        yield from (f"## {short} {{#{_anchor(short)}}}", "")
        if found.module.path.split(".")[-1] in _HELPERS:
            yield from (f"`from {found.module.path} import {short}`", "")
        yield from _describe(found, links)


class _Links:
    """Makes links of the names that docstrings mention."""

    def __init__(self, known: dict[str, str], slug: str, own: str) -> None:
        self._known, self._slug, self._own = known, slug, own

    def add(self, text: str) -> str:
        return re.sub(r"(?<![`\[])`([A-Za-z_]+)`(?!`)", self._link, text)

    def _link(self, match: re.Match[str]) -> str:
        name = match[1]
        if name == self._own or name not in self._known:
            return match[0]
        page = "" if self._known[name] == self._slug else f"./{self._known[name]}.md"
        return f"[`{name}`]({page}#{_anchor(name)})"


def _describe(found: griffe.Object, links: _Links) -> Iterator[str]:
    if isinstance(found, griffe.Class):
        yield from _class(found, links)
    elif isinstance(found, griffe.Function):
        yield from _code(_signature(found, found.name))
        yield from _text(found, links)
    else:
        value = getattr(found, "value", None)
        if isinstance(found, griffe.TypeAlias):
            parameters = f"[{', '.join(each.name for each in found.type_parameters)}]" if found.type_parameters else ""
            yield from _code(f"type {found.name}{parameters} = {value}")
        else:
            yield from _code(f"{found.name} = {value}")
        yield from _text(found, links)


def _bases(found: griffe.Class) -> str:
    bases = [re.sub(r"^.*\.(?=\w+)", "", str(base)) for base in found.bases]
    shown = [base for base in bases if not base.startswith("_") and base not in ("Projection", "ABC")]
    return f"({', '.join(shown)})" if shown else ""


def _class(found: griffe.Class, links: _Links) -> Iterator[str]:
    members = _members(found)
    parameters = f"[{', '.join(each.name for each in found.type_parameters)}]" if found.type_parameters else ""
    yield from _code(f"class {found.name}{parameters}{_bases(found)}")
    yield from _text(found, links)
    init = found.members.get("__init__")
    if isinstance(init, griffe.Function) and not found.name.endswith("Error"):
        shown = _signature(init, found.name).removeprefix("def ").removesuffix(" -> None")
        if shown != f"{found.name}()" and not _INTERNAL.search(shown):
            yield from _code(shown)
            yield from _text(init, links)
    attributes = [each for each in members if isinstance(each, griffe.Attribute)]
    if attributes:
        for attribute in attributes:
            yield from _attribute(found, attribute, links)
        yield ""
    for each in members:
        if isinstance(each, griffe.Function):
            yield from (f"### {each.name} {{#{_anchor(found.name)}-{each.name.lower()}}}", "")
            yield from _code(_signature(each, each.name))
            yield from _text(each, links)


def _members(found: griffe.Class) -> list[griffe.Object]:
    """Its own, and those of base classes that have no place of their own."""
    result: dict[str, griffe.Object] = {}
    for each in [*reversed(found.mro()), found]:
        if each is found or each.name.startswith("_") or each.name in ("BaseQuery", "RecordQuery", "Projection"):
            for name, member in each.members.items():
                if name.startswith("_") or not isinstance(member, griffe.Function | griffe.Attribute):
                    continue
                if (docstring := result.get(name)) is not None and member.docstring is None:
                    member.docstring = docstring.docstring
                result[name] = member
    if found.name.endswith("Error"):
        return []
    # What methods set up without a word about it is no business of users.
    return [
        each
        for each in result.values()
        if each.name not in _HIDDEN
        and each.name not in _HIDDEN_IN.get(found.name, "").split()
        and not (isinstance(each, griffe.Function) and _INTERNAL.search(_signature(each, each.name)))
        and (
            isinstance(each, griffe.Function)
            or "instance-attribute" not in each.labels
            or each.docstring
            or "class-attribute" in each.labels
        )
    ]


def _attribute(owner: griffe.Class, found: griffe.Attribute, links: _Links) -> Iterator[str]:
    is_enum = any(str(base).endswith("Enum") for base in owner.bases)
    annotation = "" if is_enum or found.annotation is None else f": {_plain(found.annotation)}"
    value = "" if found.value is None or is_enum or "property" in found.labels else f" = {_default(found.value)}"
    if value.startswith((f" = {found.name} or", " = tuple(")) or value == f" = {found.name}":
        value = ""  # That is only how the constructor sets it.
    shown = f"{found.name}{annotation}{value}"
    text = inspect.cleandoc(found.docstring.value) if found.docstring else ""
    first, _, rest = _prose(text, links).partition("\n\n")
    yield f"- `{shown}`" + (f"  \n  {_joined(first)}" if first else "")
    if rest:
        yield ""
        yield from (f"  {line}" if line else "" for line in rest.splitlines())
        yield ""


def _joined(text: str) -> str:
    return text if "```" in text else " ".join(text.split())


def _default(value: object) -> str:
    text = str(value)
    if match := re.fullmatch(r"field\(default_factory=(.*)\)", text):
        return f"{match[1]}()" if re.fullmatch(r"\w+", match[1]) else "..."
    return re.sub(r"^field\(default=(.*?)(, .*)?\)$", r"\1", text)


def _plain(annotation: object) -> str:
    return re.sub(r"\b(?:sa|sql|uuid|datetime|psycopg)\.(?=[A-Z])", "", str(annotation))


def _signature(found: griffe.Function, name: str) -> str:
    parts, star = [], False
    for each in found.parameters:
        if each.name in ("self", "cls"):
            continue
        text = {
            griffe.ParameterKind.var_positional: "*",
            griffe.ParameterKind.var_keyword: "**",
        }.get(each.kind or griffe.ParameterKind.positional_or_keyword, "") + each.name
        star = star or each.kind is griffe.ParameterKind.var_positional
        if each.kind is griffe.ParameterKind.keyword_only and not star:
            parts.append("*")
            star = True
        if each.annotation is not None:
            text += f": {_plain(each.annotation)}"
        if each.default is not None and each.kind not in (
            griffe.ParameterKind.var_positional,
            griffe.ParameterKind.var_keyword,
        ):
            text += f" = {each.default}"
        parts.append(text)
    returns = f" -> {_plain(found.returns)}" if found.returns is not None else ""
    if "contextmanager" in (decorators := " ".join(str(each.value) for each in found.decorators)):
        returns = re.sub(r"Async(?:Generator|Iterator)\[(.*)\]$", r"AsyncContextManager[\1]", returns)
    start = "async def " if "async" in found.labels and "contextmanager" not in decorators else "def "
    line = f"{start}{name}({', '.join(parts)}){returns}"
    if len(line) <= _WIDTH:
        return line
    return f"{start}{name}(\n" + "".join(f"    {part},\n" for part in parts) + f"){returns}"


def _code(text: str) -> Iterable[str]:
    return ("```python", text, "```", "")


def _text(found: griffe.Object, links: _Links) -> Iterable[str]:
    return (_prose(inspect.cleandoc(found.docstring.value), links), "") if found.docstring else ()


def _prose(text: str, links: _Links) -> str:
    """Turn the examples, which follow two colons, into blocks of code."""
    result, code = list[str](), list[str]()
    first, _, rest = text.partition("\n")
    if first.endswith("::") and rest.strip() and not rest.lstrip("\n").startswith(" "):
        # There is nothing but the example, so its indentation went with that of the docstring.
        rest = "\n".join(f"    {line}" for line in rest.splitlines())
    lines = [first, *rest.splitlines()]
    starts = False

    def close() -> None:
        while code and not code[-1].strip():
            code.pop()
        if code:
            result.extend(("", "```python", *inspect.cleandoc("\n".join(code)).splitlines(), "```", ""))
            code.clear()

    for line in lines:
        if starts or code:
            if line.startswith("    ") or not line.strip():
                code.append(line)
                starts = starts and not line.strip()
                continue
            close()
            starts = False
        if line.rstrip().endswith("::"):
            starts = True
            line = line.rstrip()[:-1]
        result.append(_escaped(links.add(line)))
    close()
    return "\n".join(result)


def _escaped(line: str) -> str:
    """Keep Vue from taking generic types and templates for its own."""
    parts = re.split(r"(``.+?``|`[^`]*`)", line)
    return "".join(
        part if index % 2 else part.replace("<", "&lt;").replace("{{", "&#123;&#123;")
        for index, part in enumerate(parts)
    )


if __name__ == "__main__":
    main(Path(sys.argv[1]))
