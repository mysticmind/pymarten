"""Which errors are worth another try."""

import psycopg
import pytest
from psycopg import errors
from psycopg_pool import PoolTimeout

from pymarten.retries import can_read_again, can_save_again

READS = "CoreTests.read_retry_classification"


@pytest.mark.baseline(
    f"{READS}.a_command_timeout_is_not_retried",
    f"{READS}.a_server_side_statement_timeout_is_not_retried",
)
@pytest.mark.parametrize(
    "error", [errors.QueryCanceled(), PoolTimeout(), errors.SyntaxError(), errors.UniqueViolation()]
)
def test_not_worth_it(error: psycopg.Error) -> None:
    assert not can_read_again(error)
    assert not can_save_again(error)


@pytest.mark.baseline(
    f"{READS}.other_npgsql_failures_are_still_retried",
    f"{READS}.other_class_57_failures_are_still_retried",
)
@pytest.mark.parametrize(
    "error",
    [
        psycopg.OperationalError("connection lost"),
        errors.AdminShutdown(),
        errors.CrashShutdown(),
        errors.ConnectionFailure(),
    ],
)
def test_only_reads_are_repeated_without_a_connection(error: psycopg.Error) -> None:
    assert can_read_again(error)
    assert not can_save_again(error)


@pytest.mark.parametrize("error", [errors.DeadlockDetected(), errors.TooManyConnections(), errors.CannotConnectNow()])
def test_temporary_errors(error: psycopg.Error) -> None:
    assert can_read_again(error)
    assert can_save_again(error)
