"""Generate the parity catalogues from Marten's C# test sources.

Two catalogues are written to ``tests/parity``:

``compliance.json``
    Every suite and test in the ``JasperFx.Events.ComplianceTests`` package.
``baseline.json``
    Every test in Marten's own test projects.

The files are generated: never edit them by hand. Decisions about them belong in ``tests/parity/plan.toml``.

Usage::

    python tools/parity_catalog.py compliance --source <unpacked package> --version 3.44.0-alpha.3
    python tools/parity_catalog.py baseline --source ../marten --version 10.8.0-alpha.3
"""

import argparse
import json
import re
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

OUTPUT_DIR = Path(__file__).resolve().parent.parent / "tests" / "parity"

SUITE_ROOTS = {
    "EventStoreComplianceSuite": "events",
    "DocumentStorageComplianceSuite": "documents",
}

_CLASS = re.compile(
    r"^(?P<indent>[ \t]*)(?P<modifiers>(?:(?:public|internal|private|protected|abstract|sealed|static|partial)\s+)+)"
    r"class\s+(?P<name>\w+)(?:<[^{;]*?>)?(?:\s*\([^)]*\))?\s*(?::\s*(?P<base>\w+))?",
    re.MULTILINE,
)
# xUnit's own attributes plus Marten's variants, such as [SerializerTypeTargetedFact].
_TEST_ATTRIBUTE = re.compile(r"^(?P<indent>[ \t]*)\[(?:\w+,\s*)*(?P<kind>\w*(?:Fact|Theory))\b", re.MULTILINE)
_METHOD = re.compile(r"\bpublic\s+(?:(?:async|override|virtual|new|static)\s+)*[\w<>.]+\s+(?P<name>\w+)\s*(?:<\w+>)?\(")


class CatalogError(Exception):
    """The C# sources did not have the expected shape."""


@dataclass(frozen=True, slots=True)
class ParsedTest:
    name: str
    kind: str


@dataclass(frozen=True, slots=True)
class ParsedClass:
    name: str
    base: str | None
    abstract: bool
    tests: tuple[ParsedTest, ...]


def _width(match: re.Match[str]) -> int:
    return len(match["indent"].expandtabs(4))


def parse_classes(source: str) -> Iterator[ParsedClass]:
    """Yield each class in a C# file with the tests declared in it.

    A test belongs to the closest class above it that is indented less than the test itself, which skips helper
    classes nested between tests.
    """
    declarations = list(_CLASS.finditer(source))
    tests: dict[int, list[ParsedTest]] = {index: [] for index in range(len(declarations))}

    for attribute in _TEST_ATTRIBUTE.finditer(source):
        method = _METHOD.search(source, attribute.end())
        owners = [
            index
            for index, declaration in enumerate(declarations)
            if declaration.start() < attribute.start() and _width(declaration) < _width(attribute)
        ]
        if method is None or not owners:
            line = source.count("\n", 0, attribute.start()) + 1
            raise CatalogError(f"no test method or class found for the attribute on line {line}")
        kind = "theory" if attribute["kind"].endswith("Theory") else "fact"
        tests[owners[-1]].append(ParsedTest(method["name"], kind))

    for index, declaration in enumerate(declarations):
        yield ParsedClass(
            name=declaration["name"],
            base=declaration["base"],
            abstract="abstract" in declaration["modifiers"].split(),
            tests=tuple(tests[index]),
        )


def read_source(path: Path) -> str:
    return path.read_text(encoding="utf-8-sig")


def parse_file(path: Path) -> list[ParsedClass]:
    try:
        return list(parse_classes(read_source(path)))
    except CatalogError as error:
        raise CatalogError(f"{path}: {error}") from error


def count_attributes(paths: Sequence[Path]) -> int:
    return sum(1 for path in paths for _ in _TEST_ATTRIBUTE.finditer(read_source(path)))


def build_compliance(source: Path, version: str) -> dict[str, Any]:
    """Catalogue the shared suites, resolving the tests a suite inherits from an abstract base."""
    paths = sorted(source.rglob("*.cs"))
    merged: dict[str, ParsedClass] = {}
    for path in paths:
        for parsed in parse_file(path):
            existing = merged.get(parsed.name)
            if existing is None:
                merged[parsed.name] = parsed
            else:  # another part of a partial class
                merged[parsed.name] = ParsedClass(
                    name=parsed.name,
                    base=existing.base or parsed.base,
                    abstract=existing.abstract or parsed.abstract,
                    tests=existing.tests + parsed.tests,
                )

    def lineage(name: str) -> list[ParsedClass]:
        chain: list[ParsedClass] = []
        current: str | None = name
        while current is not None and current in merged:
            chain.append(merged[current])
            base = merged[current].base
            current = None if base == current else base  # A generic class can have the name of its base.
        return chain

    def family(name: str) -> str | None:
        return next((SUITE_ROOTS[c.name] for c in lineage(name) if c.name in SUITE_ROOTS), None)

    suites = {name: c for name, c in merged.items() if c.abstract and name not in SUITE_ROOTS and family(name)}
    bases = {c.base for c in suites.values()}
    leaves = sorted(name for name in suites if name not in bases)

    covered = {test for name in leaves for c in lineage(name) for test in ((c.name, t.name) for t in c.tests)}
    declared = {(c.name, t.name) for c in merged.values() for t in c.tests}
    if covered != declared or sum(len(c.tests) for c in merged.values()) != count_attributes(paths):
        raise CatalogError(f"tests missing from the catalogue: {sorted(declared - covered)}")

    return {
        "source": "JasperFx.Events.ComplianceTests",
        "version": version,
        "declared_tests": len(declared),
        "suites": {
            name: {
                "family": family(name),
                "tests": {t.name: t.kind for c in reversed(lineage(name)) for t in c.tests},
            }
            for name in leaves
        },
    }


def build_baseline(source: Path, version: str) -> dict[str, Any]:
    """Catalogue Marten's own tests by project, file and class."""
    projects: dict[str, dict[str, dict[str, list[str]]]] = {}
    total = 0
    for path in sorted((source / "src").rglob("*.cs")):
        relative = path.relative_to(source / "src")
        if {"obj", "bin"} & set(relative.parts):
            continue
        classes: dict[str, list[str]] = {}
        for parsed in parse_file(path):  # a name can repeat, for example in nested classes
            if parsed.tests:
                classes.setdefault(parsed.name, []).extend(t.name for t in parsed.tests)
        if classes:
            project, *rest = relative.parts
            projects.setdefault(project, {})["/".join(rest)] = classes
            total += sum(map(len, classes.values()))
        if sum(map(len, classes.values())) != count_attributes([path]):
            raise CatalogError(f"{path}: some tests are missing from the catalogue")
    if not projects:
        raise CatalogError(f"no tests found under {source / 'src'}")
    return {"source": "Marten", "version": version, "declared_tests": total, "projects": projects}


def _tests(projects: dict[str, Any]) -> set[tuple[str, str, str]]:
    return {
        (project, name, test)
        for project, files in projects.items()
        for classes in files.values()
        for name, tests in classes.items()
        for test in tests
    }


def removed_tests(before: dict[str, Any], now: dict[str, Any]) -> dict[str, dict[str, dict[str, list[str]]]]:
    """Tests of earlier versions. Most of them have moved to the shared suites, and Python's tests still name them."""
    known = _tests(now["projects"])
    removed: dict[str, dict[str, dict[str, list[str]]]] = {}
    for projects in (before.get("removed", {}), before["projects"]):
        for project, files in projects.items():
            for file, classes in files.items():
                for name, tests in classes.items():
                    if gone := [test for test in tests if (project, name, test) not in known]:
                        found = removed.setdefault(project, {}).setdefault(file, {}).setdefault(name, [])
                        found += [test for test in gone if test not in found]
    return removed


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Generate the parity catalogues from Marten's C# test sources.")
    parser.add_argument("catalog", choices=("compliance", "baseline"))
    parser.add_argument("--source", type=Path, required=True, help="unpacked package, or Marten checkout")
    parser.add_argument("--version", required=True, help="version of the source, recorded in the catalogue")
    args = parser.parse_args(argv)

    build = build_compliance if args.catalog == "compliance" else build_baseline
    try:
        catalog = build(args.source, args.version)
    except CatalogError as error:
        parser.exit(1, f"error: {error}\n")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    output = OUTPUT_DIR / f"{args.catalog}.json"
    if args.catalog == "baseline" and output.exists():
        catalog["removed"] = removed_tests(json.loads(output.read_text(encoding="utf-8")), catalog)
    output.write_text(json.dumps(catalog, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"{output}: {catalog['declared_tests']} tests")


if __name__ == "__main__":
    main()
