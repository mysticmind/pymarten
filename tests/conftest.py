"""Checks the parity markers on every test run.

Mark a test with the Marten test it ports::

    @pytest.mark.compliance("EventAppendCompliance.starting_a_stream_that_already_exists_is_refused")
    @pytest.mark.baseline("EventSourcingTests.archiving_events.some_test")
"""

from collections.abc import Iterator

import pytest

from tests.compat.bridge import dotnet_marten as dotnet_marten
from tests.database import drop_databases as drop_databases
from tests.database import marten_databases as marten_databases
from tests.database import spatial_databases as spatial_databases
from tests.database import time_databases as time_databases
from tests.database import vector_databases as vector_databases
from tests.parity.catalog import Catalog, Plan, contradictions, marker_problems, missing_ports, settled
from tests.telemetry import telemetry as telemetry


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "compliance(name): ports a JasperFx compliance test, as Suite.test")
    config.addinivalue_line("markers", "baseline(name): ports one of Marten's own tests, as Project.class.test")


def _marked(items: list[pytest.Item], marker: str) -> Iterator[str]:
    for item in items:
        for mark in item.iter_markers(marker):
            yield from mark.args


# First, so that it sees every collected test before -k or -m removes any.
@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    catalog = Catalog.load()
    plan = Plan.load()
    compliance, baseline = set(_marked(items, "compliance")), set(_marked(items, "baseline"))
    problems = marker_problems(catalog, compliance=compliance, baseline=baseline) + contradictions(plan, baseline)
    problems += settled(plan, compliance)

    # Completeness can only be judged when the whole suite was collected, not a single file.
    if config.args == config.getini("testpaths"):
        problems += [f"no port of {name}" for name in missing_ports(catalog, plan, compliance)]

    if problems:
        raise pytest.UsageError("parity problems:\n  " + "\n  ".join(problems))
