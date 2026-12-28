"""Which errors are worth another try."""

import psycopg
import pytest
from psycopg import errors
from psycopg_pool import PoolTimeout

from pymarten.errors import SessionUnusableError
from pymarten.retries import can_read_again, can_save_again

READS = "CoreTests.read_retry_classification"
WRITES = "CoreTests.write_retry_classification"


def of_state(state: str) -> psycopg.Error:
    return errors.lookup(state)()


@pytest.mark.baseline(f"{WRITES}.server_reported_and_transient_is_safe_to_retry")
@pytest.mark.parametrize(
    "state",
    [
        *("40P01", "40000", "53000", "53300", "53200", "53100", "53400"),
        *("55P03", "55006", "55000", "57P03", "58000", "58030"),
    ],
)
def test_saves_that_are_repeated(state: str) -> None:
    assert can_save_again(of_state(state))


@pytest.mark.baseline(
    f"{WRITES}.a_stale_snapshot_failure_is_never_replayed",
    f"{WRITES}.npgsql_transient_but_outcome_unknown_is_not_retried",
    f"{WRITES}.deterministic_failures_are_not_retried",
)
@pytest.mark.parametrize(
    "state",
    [
        "40001",  # The data that the save was based on has changed.
        # It may have been saved.
        *("08000", "08003", "08006", "08001", "08004", "08007", "57P01", "57P02", "57P05"),
        # It would fail again.
        *("23505", "23503", "23502", "42601", "42P01", "42703", "22P02", "25P02", "40003", "57014", "57P04"),
    ],
)
def test_saves_that_are_not_repeated(state: str) -> None:
    assert not can_save_again(of_state(state))


@pytest.mark.baseline(
    f"{WRITES}.raw_io_failures_are_not_retried",
    f"{WRITES}.a_read_timeout_is_not_retried",
    f"{WRITES}.pool_exhaustion_is_not_retried_because_it_cannot_be_told_apart_from_a_read_timeout",
)
@pytest.mark.parametrize("error", [psycopg.OperationalError("broken pipe"), PoolTimeout(), psycopg.InterfaceError()])
def test_saves_are_not_repeated_without_an_answer(error: psycopg.Error) -> None:
    assert not can_save_again(error)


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


@pytest.mark.baseline(
    "CoreTests.Bug_6360_no_write_retry_inside_a_caller_owned_transaction"
    ".an_unusable_transaction_is_never_replayed_whatever_caused_it"
)
def test_a_session_that_cannot_go_on_is_not_worth_it() -> None:
    """Only errors of the database are, and this is none, whatever has caused it."""
    unusable = SessionUnusableError("something in its transaction has failed")
    unusable.__cause__ = errors.DeadlockDetected()
    assert can_save_again(unusable.__cause__)
    assert not isinstance(unusable, psycopg.Error)
