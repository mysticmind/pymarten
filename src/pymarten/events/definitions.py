"""Describes projections so that a later build can tell whether its documents are still right."""

import ast
import hashlib
import inspect
import json
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from enum import Enum, IntEnum
from types import NoneType, UnionType
from typing import Annotated, Any, Self, TypeAliasType, Union, get_args, get_origin

from pydantic import BaseModel, RootModel

from pymarten.events.aggregation import is_applier
from pymarten.events.flat_tables import TableProjection
from pymarten.events.projections import (
    AggregateSource,
    CompositeProjection,
    EventProjection,
    MultiStreamProjection,
    ProjectionLifecycle,
    Runnable,
    SingleProjection,
    is_projecting,
    rules_of,
)

_SCHEME = 1001
"""How code is hashed. Those of .NET count from 1, and cannot be compared with these."""
_RUNTIME = "runtime"
_DEEPEST = 4
_MOST_HISTORY = 20
_EXPLICIT = ("evolve", "evolve_async", "determine_action", "determine_action_async")
_TUNING = {"version", "batch_size", "shard_count", "rebuild_strategy", "rebuild_page_size"}
"""Attributes of a class that change no document. The version is a part of the key."""


class ChangeNeeds(IntEnum):
    """What must happen after a projection has changed, from the least to the most."""

    NOTHING = 0
    """The documents are as the new code would build them."""
    BACKFILL = 1
    """The document only has new fields. Rebuild the projection to fill them, or live without them."""
    REBUILD = 2
    """Something changed that can make a difference, so rebuild the projection. After a refactoring, accept it."""
    NEW_VERSION = 3
    """All documents are affected: raise the version, or rebuild the projection."""


_LABELS = {
    ChangeNeeds.NOTHING: "needs nothing",
    ChangeNeeds.BACKFILL: "needs a rebuild to fill new fields",
    ChangeNeeds.REBUILD: "needs a rebuild",
    ChangeNeeds.NEW_VERSION: "needs a new version or a rebuild",
}


@dataclass(frozen=True, slots=True)
class ProjectionDefinition:
    """What a projection is made of, in one version."""

    name: str
    version: int
    components: Mapping[str, str]
    """Such as ``document.member:total`` with the type of that field."""
    scheme: int = 0
    """How its code was hashed, or 0 if none was."""
    code_notes: tuple[str, ...] = ()
    """Which code could not be read."""
    members: tuple[ProjectionDefinition, ...] = ()
    """The parts of a composite projection."""

    @property
    def is_from_python(self) -> bool:
        return _RUNTIME in self.components


def as_dict(definition: ProjectionDefinition) -> dict[str, Any]:
    """The same JSON as in .NET."""
    hashed = any(key.startswith("code:") for key in definition.components)
    code = ("partial" if hashed else "notVisible") if definition.code_notes else "visible"
    result: dict[str, Any] = {
        "name": definition.name,
        "version": definition.version,
        "scheme": definition.scheme,
        "code": code,
    }
    if definition.code_notes:
        result["codeNotes"] = list(definition.code_notes)
    result["components"] = dict(sorted(definition.components.items()))
    if definition.members:
        result["members"] = [as_dict(member) for member in definition.members]
    return result


def definition_from(data: Mapping[str, Any]) -> ProjectionDefinition:
    return ProjectionDefinition(
        data["name"],
        data["version"],
        dict(data["components"]),
        data.get("scheme", 0),
        tuple(data.get("codeNotes", ())),
        tuple(definition_from(each) for each in data.get("members", ())),
    )


# Describing a projection


def define(projection: Runnable, lifecycle: ProjectionLifecycle) -> ProjectionDefinition:
    """The definition that a projection has in this process."""
    if isinstance(projection, CompositeProjection):
        stages = {
            f"composite.stage:{number}": ",".join(sorted(member.name for member in stage))
            for number, stage in enumerate(projection.stages, 1)
        }
        return ProjectionDefinition(
            projection.name,
            projection.version,
            {_RUNTIME: "python", "kind": "CompositeProjection", "lifecycle": lifecycle.name.title()} | stages,
            members=tuple(
                replace(_define_one(member, lifecycle), version=projection.version)
                for stage in projection.stages
                for member in stage
            ),
        )
    return _define_one(projection, lifecycle)


def _define_one(projection: SingleProjection, lifecycle: ProjectionLifecycle) -> ProjectionDefinition:
    found = {_RUNTIME: "python", "lifecycle": lifecycle.name.title()}
    owners: list[type]
    if isinstance(projection, AggregateSource):
        owners = [projection.projection_type or projection.aggregate_type]
        rules = projection.grouping
        found["kind"] = "SingleStreamProjection" if rules is None else "MultiStreamProjection"
        found["identity.access"] = projection.identity_access.name
        found["document"] = _name(projection.aggregate_type)
        found |= {f"document.member:{path}": kind for path, kind in _members(projection.aggregate_type)}
        for kind, how in projection.aggregator.handlers:
            _add(found, f"event:{_name(kind)}", how)
        if rules is not None:
            found |= _rules(rules)
    else:
        owners = [type(projection)]
        found["kind"] = next(base.__name__ for base in type(projection).__mro__ if _is_ours(base))
        for kind in projection.event_types:
            _add(found, f"event:{_name(kind)}", "handled")
        if isinstance(projection, EventProjection):
            for model in projection.teardown_documents():
                _add(found, "document", _name(model))
                found |= {f"document.member:{_name(model)}.{path}": of for path, of in _members(model)}
        elif isinstance(projection, TableProjection):
            table = projection.table
            found["document"] = table.fullname
            found |= {f"document.member:{column.name}": str(column.type) for column in table.columns}
            found["identity"] = ",".join(column.name for column in table.primary_key)
    if projection.stream_type is not None:
        found["filter.streamType"] = _name(projection.stream_type)
    if projection.include_archived_events:
        found["filter.includeArchived"] = "true"
    if projection.shard_count > 1:
        found["shard.count"] = str(projection.shard_count)
    code, notes = _code(owners)
    return ProjectionDefinition(projection.name, projection.version, found | code, _SCHEME if code else 0, tuple(notes))


def _add(found: dict[str, str], key: str, value: str) -> None:
    found[key] = ",".join(sorted({*found.get(key, value).split(","), value}))


def _rules(rules: MultiStreamProjection[Any]) -> dict[str, str]:
    found: dict[str, str] = {}
    for subject, how in rules_of(rules):
        _add(found, f"identity.rule:{subject if isinstance(subject, str) else _name(subject)}", how)
    return found


def _is_ours(kind: type) -> bool:
    return kind.__module__.partition(".")[0] == "pymarten"


def _name(kind: Any) -> str:  # noqa: ANN401
    """How a type is written, always the same."""
    if isinstance(kind, TypeAliasType):
        return _name(kind.__value__)
    origin, arguments = get_origin(kind), get_args(kind)
    if origin is Annotated:
        return _name(arguments[0])
    if origin in (Union, UnionType):
        return " | ".join(sorted(map(_name, arguments)))
    if (
        isinstance(kind, type)
        and issubclass(kind, BaseModel)
        and (generic := kind.__pydantic_generic_metadata__)["args"]
    ):
        origin, arguments = generic["origin"], generic["args"]
    if origin is not None and arguments:
        written = [f"[{', '.join(map(_name, each))}]" if isinstance(each, list) else _name(each) for each in arguments]
        return f"{_name(origin)}[{', '.join(written)}]"
    if kind is NoneType:
        return "None"
    if isinstance(kind, type):
        return kind.__name__ if kind.__module__ == "builtins" else f"{kind.__module__}.{kind.__qualname__}"
    return "..." if kind is Ellipsis else str(kind)


def _members(model: type[BaseModel], path: str = "", depth: int = 1) -> Iterator[tuple[str, str]]:
    """The fields of a document, and those of what they contain."""
    for name, info in model.model_fields.items():
        yield f"{path}{name}", _name(info.annotation)
        if depth < _DEEPEST:
            for inner, suffix in _models_in(info.annotation):
                yield from _members(inner, f"{path}{name}{suffix}.", depth + 1)


def _models_in(annotation: Any, suffix: str = "") -> Iterator[tuple[type[BaseModel], str]]:  # noqa: ANN401
    if isinstance(annotation, TypeAliasType):
        yield from _models_in(annotation.__value__, suffix)
    elif get_origin(annotation) is Annotated:
        yield from _models_in(get_args(annotation)[0], suffix)
    elif isinstance(annotation, type) and issubclass(annotation, BaseModel):
        if not issubclass(annotation, RootModel):
            yield annotation, suffix
        else:
            yield from _models_in(annotation.model_fields["root"].annotation, suffix)
    elif arguments := get_args(annotation):
        inside = suffix if get_origin(annotation) in (Union, UnionType) else f"{suffix}[]"
        for each in arguments:
            yield from _models_in(each, inside)


# Its code


def _code(owners: Iterable[type]) -> tuple[dict[str, str], list[str]]:
    """A hash for each method that handles events, and one for the rest of each class."""
    found: dict[str, str] = {}
    notes: list[str] = []
    for owner in owners:
        for kind in owner.__mro__:
            if (
                _is_ours(kind)
                or kind.__module__ in ("builtins", "typing", "abc")
                or kind.__module__.startswith("pydantic")
            ):
                continue
            try:
                parts = _parts(kind)
            except OSError, TypeError, SyntaxError:
                notes.append(f"the source of {_name(kind)} is not available")
            else:
                found |= {f"code:{_name(kind)}:{part}": digest for part, digest in parts.items()}
    return found, notes


def _parts(kind: type) -> dict[str, str]:
    source = inspect.getsource(kind)
    tree = ast.parse(f"if 1:\n{source}" if source[0].isspace() else source)
    definition = next(node for node in ast.walk(tree) if isinstance(node, ast.ClassDef))
    parts, rest = dict[str, str](), list[ast.stmt]()
    for node in definition.body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and _handles(kind, node.name):
            parts[node.name] = _digest([node])
        elif not (isinstance(node, ast.Assign | ast.AnnAssign) and _targets(node) <= _TUNING):
            rest.append(node)
    parts["class"] = _digest([*definition.decorator_list, *definition.bases, *definition.keywords, *rest])
    return parts


def _handles(kind: type, name: str) -> bool:
    method = vars(kind).get(name)
    return name in ("create", "should_delete", *_EXPLICIT) or is_applier(method) or is_projecting(method)


def _targets(node: ast.Assign | ast.AnnAssign) -> set[str]:
    targets = node.targets if isinstance(node, ast.Assign) else [node.target]
    return {target.id if isinstance(target, ast.Name) else "" for target in targets}


def _digest(nodes: Sequence[ast.AST]) -> str:
    return hashlib.sha256("\n".join(map(_text, nodes)).encode()).hexdigest()[:16]


def _text(node: object) -> str:
    """A syntax tree without positions, comments and docstrings.

    Unlike `ast.dump`, it leaves out whatever is empty, so that it stays the same when Python's grammar grows.
    """
    if isinstance(node, list):
        return f"[{','.join(map(_text, node))}]"
    if not isinstance(node, ast.AST):
        return repr(node)
    fields = []
    for name, value in ast.iter_fields(node):
        if name in ("ctx", "type_comment", "kind") or value is None or value == []:
            continue
        kept = value
        if name == "body" and isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            kept = value[1:] if ast.get_docstring(node, clean=False) is not None else value
        fields.append(f"{name}={_text(kept)}")
    if isinstance(node, ast.Constant) and node.value is None:
        fields.append("None")
    return f"{type(node).__name__}({','.join(fields)})"


# Comparing two of them


@dataclass(frozen=True, slots=True)
class ComponentChange:
    """One difference between two definitions."""

    key: str
    before: str | None
    after: str | None
    needs: ChangeNeeds

    @property
    def is_new_event(self) -> bool:
        return self.before is None and self.key.startswith("event:")

    def __str__(self) -> str:
        if self.before is None:
            return f"added    {self.key} = {self.after}"
        if self.after is None:
            return f"removed  {self.key} (was {self.before})"
        return f"changed  {self.key}: {self.before} -> {self.after}"


@dataclass(frozen=True, slots=True)
class DefinitionChange:
    """What is different in a projection."""

    name: str
    version: int
    needs: ChangeNeeds
    """The least that is certain to be enough."""
    changes: tuple[ComponentChange, ...] = ()
    members: tuple[DefinitionChange, ...] = ()
    """The parts of a composite projection that changed."""
    depends_on_events: bool = False
    """Whether nothing is needed if there are no events of the `new_events`."""
    notes: tuple[str, ...] = ()

    @property
    def is_same(self) -> bool:
        return not self.changes and not self.members

    @property
    def new_events(self) -> list[str]:
        """The types of events that the projection did not handle before."""
        own = [change.key.removeprefix("event:") for change in self.changes if change.is_new_event]
        return own + [each for member in self.members for each in member.new_events]

    def __str__(self) -> str:
        label = "is the same" if self.is_same else _LABELS[self.needs]
        if self.depends_on_events:
            label += ", unless there are no events of the new types"
        lines = [f"{self.name} (version {self.version}) {label}"]
        lines += [f"  {change}" for change in self.changes]
        lines += [f"  {line}" for member in self.members for line in str(member).splitlines()]
        return "\n".join([*lines, *(f"  Note: {note}" for note in self.notes)])


def settle(change: DefinitionChange, *, has_events: bool) -> DefinitionChange:
    """The same, knowing whether there are such events."""
    if not change.depends_on_events:
        return change
    members = tuple(settle(member, has_events=has_events) for member in change.members)
    needs = change.needs if has_events else ChangeNeeds.NOTHING
    return replace(change, needs=needs, depends_on_events=False, members=members)


def compare(before: ProjectionDefinition | None, after: ProjectionDefinition | None) -> DefinitionChange:
    """What changed. Without the first, the projection is new, and without the second, it is gone."""
    either = after or before
    if either is None:
        raise ValueError("there is nothing to compare")
    if before is None or after is None:
        note = "it is new" if before is None else "it is gone"
        return DefinitionChange(either.name, either.version, ChangeNeeds.NOTHING, notes=(note,))
    old, new, notes = dict(before.components), dict(after.components), list[str]()
    if before.scheme != after.scheme or before.code_notes or after.code_notes:
        old, new = _without_code(old), _without_code(new)
        if before.scheme or after.scheme:
            notes.append("the code was not compared, because it is not known for both")
    changes = tuple(
        ComponentChange(key, old.get(key), new.get(key), _need(key, old.get(key), new.get(key)))
        for key in sorted(old.keys() | new.keys())
        if old.get(key) != new.get(key)
    )
    earlier = {member.name: member for member in before.members}
    later = {member.name: member for member in after.members}
    # Those that came or went are already seen in the stages.
    members = tuple(
        change for name in later if name in earlier and not (change := compare(earlier[name], later[name])).is_same
    )
    needs, depends = _rate(changes)
    for member in members:
        depends = (depends or needs is ChangeNeeds.NOTHING) and (
            member.depends_on_events or member.needs is ChangeNeeds.NOTHING
        )
        needs = max(needs, member.needs)
    if needs is ChangeNeeds.NOTHING:
        depends = False
    return DefinitionChange(after.name, after.version, needs, changes, members, depends, tuple(notes))


def _without_code(components: Mapping[str, str]) -> dict[str, str]:
    return {key: value for key, value in components.items() if not key.startswith("code:")}


def _need(key: str, before: str | None, after: str | None) -> ChangeNeeds:
    """What one difference needs, as in .NET."""
    kind, _, _ = key.partition(":")
    match kind:
        case "lifecycle" | "identity.access":
            return ChangeNeeds.NOTHING
        case "document" | "identity" | "identity.rule" | "kind" | "filter.streamType" | "runtime":
            return ChangeNeeds.NEW_VERSION
        case "document.member" if before is None:
            return ChangeNeeds.BACKFILL
        case "document.member" if after is not None:
            return ChangeNeeds.NEW_VERSION
        case "event" if before is not None and (after is None or not {*before.split(",")} <= {*after.split(",")}):
            return ChangeNeeds.NEW_VERSION
        case _:
            return ChangeNeeds.REBUILD


def _rate(changes: Sequence[ComponentChange]) -> tuple[ChangeNeeds, bool]:
    """What all of them need together, and whether that depends on which events there are."""
    needs = max((change.needs for change in changes), default=ChangeNeeds.NOTHING)
    if needs is not ChangeNeeds.REBUILD:
        return needs, False
    rebuilds = [change for change in changes if change.needs is ChangeNeeds.REBUILD]
    new_fields = any(change.needs is ChangeNeeds.BACKFILL for change in changes)
    if new_fields and all(change.is_new_event or change.key.startswith("code:") for change in rebuilds):
        return ChangeNeeds.BACKFILL, False
    depends = any(change.is_new_event for change in rebuilds) and all(
        change.is_new_event or (change.before is None and change.key.startswith("code:")) for change in rebuilds
    )
    return needs, depends


# What the database remembers


class Finding(Enum):
    """How the definition of this process relates to what the database remembers."""

    NEW = "new"
    SAME = "same"
    STILL_MIXED = "still mixed"
    CHANGED = "changed"
    REPLACED = "replaced"
    """Another process has already run a later one."""


@dataclass(frozen=True, slots=True)
class StoredDefinition:
    """The definitions that built the documents of a projection."""

    clean: ProjectionDefinition
    """The one that all documents were built with."""
    current: ProjectionDefinition
    """The last one that ran."""
    history: tuple[ProjectionDefinition, ...] = field(default=())
    """Earlier ones, the oldest first."""

    @property
    def is_mixed(self) -> bool:
        """Whether some documents were built with one definition, and some with another."""
        return self.clean != self.current

    def accept(self) -> Self:
        return replace(self, clean=self.current)


def follow(stored: StoredDefinition, running: ProjectionDefinition) -> tuple[Finding, StoredDefinition]:
    """Compare what is stored with a definition that is about to run, and return what to remember then."""
    if running == stored.current:
        return Finding.STILL_MIXED if stored.is_mixed else Finding.SAME, stored
    # After .NET ran the projection, one of Python is not older only because it was there before.
    if running in stored.history and stored.current.is_from_python == running.is_from_python:
        return Finding.REPLACED, stored
    history = (*stored.history, stored.current)[-_MOST_HISTORY:]
    return Finding.CHANGED, replace(stored, current=running, history=history)


# The file in the repository


def write_lock(definitions: Mapping[str, Sequence[ProjectionDefinition]]) -> str:
    """The text of a lock file, in the form of .NET, with the definitions of each store."""
    entries = [
        {"store": store} | as_dict(definition)
        for store in sorted(definitions)
        for definition in sorted(definitions[store], key=lambda each: (each.name, each.version))
    ]
    return json.dumps({"format": 1, "projections": entries}, indent=2, ensure_ascii=False) + "\n"


def read_lock(text: str) -> dict[str, list[ProjectionDefinition]]:
    """The definitions of each store in a lock file."""
    data = json.loads(text)
    if not isinstance(data, dict) or data.get("format") != 1:
        raise ValueError("this is no lock file of projections, or one of a later version")
    found: dict[str, list[ProjectionDefinition]] = {}
    for entry in data["projections"]:
        found.setdefault(entry["store"], []).append(definition_from(entry))
    return found
