"""The Marten test catalogues and the plan for porting them."""

import json
import tomllib
from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Self

HERE = Path(__file__).parent


def _baseline_tests(project: str, files: dict[str, dict[str, list[str]]]) -> Iterator[str]:
    for classes in files.values():
        for class_name, tests in classes.items():
            for test in tests:
                yield f"{project}.{class_name}.{test}"


@dataclass(frozen=True, slots=True)
class Catalog:
    """Marten's tests, identified as ``Suite.test`` or ``Project.class.test``."""

    suites: dict[str, frozenset[str]]
    baseline_projects: frozenset[str]
    baseline_tests: frozenset[str]

    @classmethod
    def load(cls, directory: Path = HERE) -> Self:
        compliance = json.loads((directory / "compliance.json").read_text(encoding="utf-8"))
        baseline = json.loads((directory / "baseline.json").read_text(encoding="utf-8"))
        projects = baseline["projects"]
        return cls(
            suites={
                name: frozenset(f"{name}.{test}" for test in suite["tests"])
                for name, suite in compliance["suites"].items()
            },
            baseline_projects=frozenset(projects),
            baseline_tests=frozenset(
                test
                for found in (projects, baseline["removed"])
                for project, files in found.items()
                for test in _baseline_tests(project, files)
            ),
        )

    @property
    def compliance_tests(self) -> frozenset[str]:
        return frozenset().union(*self.suites.values())


@dataclass(frozen=True, slots=True)
class Plan:
    """The hand-written decisions in ``plan.toml``."""

    phases: dict[int, tuple[str, ...]]
    excluded: dict[str, str]
    excluded_tests: dict[str, str]
    ported: frozenset[str]
    pending: frozenset[str]
    """Tests of ported suites that a newer version has added, and that have no counterpart yet."""
    baseline_projects: tuple[str, ...]
    baseline_excluded: dict[str, str]
    not_applicable: dict[str, str]
    """Baseline tests of what only exists in C# or inside of Marten, and why, as ``Project.class`` or a single test."""

    @classmethod
    def load(cls, path: Path = HERE / "plan.toml") -> Self:
        data: dict[str, Any] = tomllib.loads(path.read_text(encoding="utf-8"))
        return cls(
            phases={int(phase): tuple(suites) for phase, suites in data["phases"].items()},
            excluded=data["excluded"],
            excluded_tests=data["excluded_tests"],
            ported=frozenset(data["ported"]),
            pending=frozenset(data["pending"]),
            baseline_projects=tuple(data["baseline"]["ported_by_feature"]["projects"]),
            baseline_excluded=data["baseline"]["excluded"],
            not_applicable={
                name: group["reason"] for group in data["baseline"]["not_applicable"] for name in group["tests"]
            },
        )


def _placement_problems(kind: str, known: Iterable[str], placed: Iterable[str]) -> Iterator[str]:
    counts = Counter(placed)
    known = set(known)
    yield from (f"{kind} {name} is not in the plan" for name in sorted(known - counts.keys()))
    yield from (f"{kind} {name} is in the plan but not in the catalogue" for name in sorted(counts.keys() - known))
    yield from (f"{kind} {name} is in the plan {n} times" for name, n in sorted(counts.items()) if n > 1)


def plan_problems(catalog: Catalog, plan: Plan) -> list[str]:
    """Every suite and project must be planned or excluded exactly once, and every exclusion explained."""
    planned = [suite for suites in plan.phases.values() for suite in suites]
    problems = [
        *_placement_problems("suite", catalog.suites, [*planned, *plan.excluded]),
        *_placement_problems("project", catalog.baseline_projects, [*plan.baseline_projects, *plan.baseline_excluded]),
    ]
    test_names = {test.partition(".")[2] for test in catalog.compliance_tests}
    problems += [f"excluded test {name} does not exist" for name in sorted(plan.excluded_tests.keys() - test_names)]
    known = catalog.baseline_tests | {test.rpartition(".")[0] for test in catalog.baseline_tests}
    problems += [f"baseline test {name} does not exist" for name in sorted(plan.not_applicable.keys() - known)]
    reasons = {**plan.excluded, **plan.excluded_tests, **plan.baseline_excluded, **plan.not_applicable}
    problems += [f"{name} is excluded without a reason" for name, reason in reasons.items() if not reason.strip()]
    problems += [f"pending test {name} does not exist" for name in sorted(plan.pending - catalog.compliance_tests)]
    problems += [f"suite {name} is ported but not in a phase" for name in sorted(plan.ported - set(planned))]
    return problems


def marker_problems(catalog: Catalog, *, compliance: Iterable[str], baseline: Iterable[str]) -> list[str]:
    """Every marker must name a real Marten test."""
    unknown_compliance = set(compliance) - catalog.compliance_tests
    unknown_baseline = set(baseline) - catalog.baseline_tests
    return [
        *(f"unknown compliance test {name}" for name in sorted(unknown_compliance)),
        *(f"unknown baseline test {name}" for name in sorted(unknown_baseline)),
    ]


def is_not_applicable(plan: Plan, test: str) -> bool:
    return test in plan.not_applicable or test.rpartition(".")[0] in plan.not_applicable


def contradictions(plan: Plan, baseline: Iterable[str]) -> list[str]:
    """Tests that are ported although the plan says that this makes no sense."""
    return [f"{test} is ported, but not applicable" for test in sorted(set(baseline)) if is_not_applicable(plan, test)]


def missing_ports(catalog: Catalog, plan: Plan, compliance: Iterable[str]) -> list[str]:
    """Tests without a Python counterpart, in suites the plan says are fully ported."""
    expected = frozenset().union(*(catalog.suites.get(suite, frozenset()) for suite in plan.ported))
    missing = expected - set(compliance)
    return sorted(
        test for test in missing if test.partition(".")[2] not in plan.excluded_tests and test not in plan.pending
    )


def settled(plan: Plan, compliance: Iterable[str]) -> list[str]:
    """Tests that the plan calls pending although they are ported."""
    return [f"{test} is ported, but still pending in the plan" for test in sorted(plan.pending & set(compliance))]
