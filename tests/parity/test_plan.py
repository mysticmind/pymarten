"""The plan must account for every Marten test suite, so that none is left out silently."""

from dataclasses import replace

import pytest

from tests.parity.catalog import (
    Catalog,
    Plan,
    contradictions,
    marker_problems,
    missing_ports,
    plan_problems,
    settled,
)

SUITE = "EventAppendCompliance"
TEST = f"{SUITE}.starting_a_stream_that_already_exists_is_refused"


@pytest.fixture(scope="module")
def catalog() -> Catalog:
    return Catalog.load()


@pytest.fixture(scope="module")
def plan() -> Plan:
    return Plan.load()


def test_every_suite_and_project_is_accounted_for(catalog: Catalog, plan: Plan) -> None:
    assert plan_problems(catalog, plan) == []


def test_a_forgotten_suite_is_reported(catalog: Catalog, plan: Plan) -> None:
    phases = {phase: tuple(s for s in suites if s != SUITE) for phase, suites in plan.phases.items()}

    assert plan_problems(catalog, replace(plan, phases=phases, ported=frozenset())) == [
        f"suite {SUITE} is not in the plan"
    ]


def test_a_suite_cannot_be_both_planned_and_excluded(catalog: Catalog, plan: Plan) -> None:
    excluded = {**plan.excluded, SUITE: "some reason"}

    assert plan_problems(catalog, replace(plan, excluded=excluded)) == [f"suite {SUITE} is in the plan 2 times"]


def test_an_exclusion_needs_a_reason(catalog: Catalog, plan: Plan) -> None:
    excluded = dict.fromkeys(plan.excluded, " ")

    assert plan_problems(catalog, replace(plan, excluded=excluded)) == [
        f"{name} is excluded without a reason" for name in plan.excluded
    ]


def test_a_marker_must_name_a_real_test(catalog: Catalog) -> None:
    assert marker_problems(catalog, compliance=[TEST], baseline=[]) == []
    assert marker_problems(catalog, compliance=[f"{SUITE}.typo"], baseline=["CoreTests.typo"]) == [
        f"unknown compliance test {SUITE}.typo",
        "unknown baseline test CoreTests.typo",
    ]


def test_a_ported_suite_must_be_complete(catalog: Catalog, plan: Plan) -> None:
    ported = replace(plan, ported=frozenset({SUITE}))

    assert missing_ports(catalog, ported, catalog.suites[SUITE]) == []
    assert missing_ports(catalog, ported, catalog.suites[SUITE] - {TEST}) == [TEST]


def test_an_excluded_test_needs_no_port(catalog: Catalog, plan: Plan) -> None:
    excluding = replace(plan, ported=frozenset({SUITE}), excluded_tests={TEST.partition(".")[2]: "some reason"})

    assert missing_ports(catalog, excluding, catalog.suites[SUITE] - {TEST}) == []


def test_a_pending_test_needs_no_port_yet(catalog: Catalog, plan: Plan) -> None:
    pending = replace(plan, ported=frozenset({SUITE}), pending=frozenset({TEST}))

    assert missing_ports(catalog, pending, catalog.suites[SUITE] - {TEST}) == []
    assert settled(pending, catalog.suites[SUITE] - {TEST}) == []
    assert settled(pending, [TEST]) == [f"{TEST} is ported, but still pending in the plan"]
    assert plan_problems(catalog, replace(plan, pending=frozenset({"Typo.test"}))) == [
        "pending test Typo.test does not exist"
    ]


def test_an_excluded_test_must_exist(catalog: Catalog, plan: Plan) -> None:
    excluded_tests = {**plan.excluded_tests, "typo": "some reason"}

    assert plan_problems(catalog, replace(plan, excluded_tests=excluded_tests)) == ["excluded test typo does not exist"]


def test_what_is_not_applicable_must_exist_and_not_be_ported(catalog: Catalog, plan: Plan) -> None:
    [whole, single] = (
        "CoreTests.typo",
        "LinqTests.synchronous_apis_throw.foreach_iteration_throws_NotSupportedException",
    )
    changed = replace(plan, not_applicable={whole: "some reason", single.rpartition(".")[0]: "some reason"})

    assert plan_problems(catalog, changed) == [f"baseline test {whole} does not exist"]
    assert contradictions(changed, [single, "LinqTests.paging_regressions.try_it_out"]) == [
        f"{single} is ported, but not applicable"
    ]
