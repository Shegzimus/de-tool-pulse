"""Tests for the Athena helper, using botocore's Stubber.

The Stubber checks every request against the real Athena API model and enforces the
exact order of calls, so these tests fail if the code sends a malformed request or
polls the wrong number of times.
"""

from collections.abc import Iterator, Sequence
from typing import TYPE_CHECKING, Any

import boto3
import pytest
from botocore.stub import Stubber
from moto import mock_aws

from pulse.config import Settings
from pulse.errors import StorageError
from pulse.storage.athena import Athena, PollPolicy, QueryStats, sql_literal

if TYPE_CHECKING:
    from types_boto3_athena import AthenaClient

QID = "11111111-2222-3333-4444-555555555555"
TOKEN = "pulse-test-request-token-0123456789"  # noqa: S105 - Athena wants 32 to 128 chars


class FakeClock:
    """A clock where sleeping advances time and nothing really waits."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def client() -> "AthenaClient":
    return boto3.client("athena", region_name="us-east-1")


@pytest.fixture
def stubber(client: "AthenaClient") -> Iterator[Stubber]:
    with Stubber(client) as active:
        yield active
        active.assert_no_pending_responses()


def make_athena(client: "AthenaClient", clock: FakeClock, **overrides: Any) -> Athena:  # noqa: ANN401
    policy = PollPolicy(
        timeout_seconds=overrides.pop("timeout_seconds", 10.0),
        initial_seconds=1.0,
        max_seconds=4.0,
        sleep=clock.sleep,
        monotonic=clock.monotonic,
    )
    return Athena(client, workgroup="pulse", database="pulse_raw", polling=policy, **overrides)


def execution(state: str, **extra: Any) -> dict[str, Any]:  # noqa: ANN401
    status: dict[str, Any] = {"State": state}
    if "reason" in extra:
        status["StateChangeReason"] = extra.pop("reason")
    return {"QueryExecution": {"QueryExecutionId": QID, "Status": status, **extra}}


def results_page(
    columns: list[str],
    rows: list[list[str | None]],
    *,
    header: bool = True,
    cursor: str | None = None,
) -> dict[str, Any]:
    def row(values: Sequence[str | None]) -> dict[str, Any]:
        return {"Data": [{} if value is None else {"VarCharValue": value} for value in values]}

    data = ([columns] if header else []) + rows
    page: dict[str, Any] = {
        "ResultSet": {
            "Rows": [row(values) for values in data],
            "ResultSetMetadata": {"ColumnInfo": [{"Name": c, "Type": "varchar"} for c in columns]},
        }
    }
    if cursor:
        page["NextToken"] = cursor
    return page


# --- sql_literal ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "literal"),
    [
        ("reddit", "'reddit'"),
        ("", "''"),
        ("it's", "'it''s'"),
        ("'; DROP TABLE x; --", "'''; DROP TABLE x; --'"),
        (42, "42"),
        (-3, "-3"),
        (0.5, "0.5"),
    ],
)
def test_sql_literal(value: str | int | float, literal: str) -> None:
    assert sql_literal(value) == literal


def test_sql_literal_refuses_booleans() -> None:
    with pytest.raises(TypeError, match="Boolean"):
        sql_literal(True)  # noqa: FBT003


# --- start ------------------------------------------------------------------------------


def test_start_sends_workgroup_and_default_database(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    stubber.add_response(
        "start_query_execution",
        {"QueryExecutionId": QID},
        {
            "QueryString": "select 1",
            "WorkGroup": "pulse",
            "QueryExecutionContext": {"Database": "pulse_raw"},
        },
    )
    assert make_athena(client, clock).start("select 1") == QID


def test_start_database_override_parameters_and_token(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    stubber.add_response(
        "start_query_execution",
        {"QueryExecutionId": QID},
        {
            "QueryString": "select * from t where a = ? and b = ?",
            "WorkGroup": "pulse",
            "QueryExecutionContext": {"Database": "pulse_marts"},
            "ExecutionParameters": ["'o''neil'", "7"],
            "ClientRequestToken": TOKEN,
        },
    )
    athena = make_athena(client, clock)
    query_id = athena.start(
        "select * from t where a = ? and b = ?",
        database="pulse_marts",
        parameters=["o'neil", 7],
        request_token=TOKEN,
    )
    assert query_id == QID


def test_start_without_any_database_omits_the_context(
    client: "AthenaClient", stubber: Stubber
) -> None:
    stubber.add_response(
        "start_query_execution",
        {"QueryExecutionId": QID},
        {"QueryString": "show databases", "WorkGroup": "pulse"},
    )
    assert Athena(client, workgroup="pulse").start("show databases") == QID


def test_start_failure_raises_storage_error(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    stubber.add_client_error("start_query_execution", service_error_code="InvalidRequestException")
    with pytest.raises(StorageError, match="Could not start Athena query"):
        make_athena(client, clock).start("select nonsense")


def test_a_request_token_outside_athenas_length_limits_is_a_storage_error(
    clock: FakeClock,
) -> None:
    """boto3 validates the 32 to 128 character rule before any request is sent.

    A plain client is used on purpose: with a Stubber active, the stub answers first.
    """
    plain = boto3.client("athena", region_name="us-east-1")
    with pytest.raises(StorageError, match="ClientRequestToken"):
        make_athena(plain, clock).start("select 1", request_token="short")  # noqa: S106


# --- wait -------------------------------------------------------------------------------


def test_wait_returns_stats_when_the_query_succeeds(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    stubber.add_response(
        "get_query_execution",
        execution(
            "SUCCEEDED",
            StatementType="DML",
            Statistics={"DataScannedInBytes": 1234, "TotalExecutionTimeInMillis": 567},
        ),
        {"QueryExecutionId": QID},
    )
    stats = make_athena(client, clock).wait(QID)
    assert stats == QueryStats(
        query_id=QID, statement_type="DML", data_scanned_bytes=1234, execution_ms=567
    )
    assert clock.sleeps == []


def test_wait_polls_with_exponential_backoff_until_done(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    for state in ("QUEUED", "RUNNING", "RUNNING", "RUNNING"):
        stubber.add_response("get_query_execution", execution(state), {"QueryExecutionId": QID})
    stubber.add_response("get_query_execution", execution("SUCCEEDED"), {"QueryExecutionId": QID})
    stats = make_athena(client, clock, timeout_seconds=100.0).wait(QID)
    assert clock.sleeps == [1.0, 2.0, 4.0, 4.0], "doubles, then holds at the maximum"
    assert stats.data_scanned_bytes == 0, "missing statistics default to zero"
    assert stats.statement_type == "UNKNOWN"


@pytest.mark.parametrize("state", ["FAILED", "CANCELLED"])
def test_wait_raises_with_the_reason_when_the_query_does_not_succeed(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock, state: str
) -> None:
    stubber.add_response(
        "get_query_execution",
        execution(state, reason="TABLE_NOT_FOUND: Table 'x' does not exist"),
        {"QueryExecutionId": QID},
    )
    with pytest.raises(StorageError, match=rf"{state}.*TABLE_NOT_FOUND"):
        make_athena(client, clock).wait(QID)


def test_wait_without_a_reason_still_raises_clearly(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    stubber.add_response("get_query_execution", execution("FAILED"), {"QueryExecutionId": QID})
    with pytest.raises(StorageError, match="no reason given"):
        make_athena(client, clock).wait(QID)


def test_wait_times_out_and_cancels_the_query(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    # Checks happen at t=0, 1, 3, 7 and 11; the last one is past the 10 second limit.
    for _ in range(5):
        stubber.add_response("get_query_execution", execution("RUNNING"), {"QueryExecutionId": QID})
    stubber.add_response("stop_query_execution", {}, {"QueryExecutionId": QID})
    with pytest.raises(StorageError, match=r"still RUNNING after 10s; cancelled"):
        make_athena(client, clock).wait(QID)
    assert clock.sleeps == [1.0, 2.0, 4.0, 4.0]


def test_a_failed_cancel_does_not_hide_the_timeout(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    for _ in range(5):
        stubber.add_response("get_query_execution", execution("QUEUED"), {"QueryExecutionId": QID})
    stubber.add_client_error("stop_query_execution", service_error_code="InternalServerException")
    with pytest.raises(StorageError, match="still QUEUED"):
        make_athena(client, clock).wait(QID)


def test_wait_wraps_aws_errors(client: "AthenaClient", stubber: Stubber, clock: FakeClock) -> None:
    stubber.add_client_error("get_query_execution", service_error_code="InvalidRequestException")
    with pytest.raises(StorageError, match="Could not read the status"):
        make_athena(client, clock).wait(QID)


# --- rows -------------------------------------------------------------------------------


def expect_results(stubber: Stubber, page: dict[str, Any], cursor: str | None = None) -> None:
    expected: dict[str, Any] = {"QueryExecutionId": QID, "MaxResults": 1000}
    if cursor:
        expected["NextToken"] = cursor
    stubber.add_response("get_query_results", page, expected)


def test_rows_skips_the_header_and_maps_columns(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    expect_results(stubber, results_page(["tool", "n"], [["dbt", "12"], ["airflow", "30"]]))
    rows = list(make_athena(client, clock).rows(QID))
    assert rows == [{"tool": "dbt", "n": "12"}, {"tool": "airflow", "n": "30"}]


def test_rows_follows_pagination_and_skips_the_header_only_once(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    expect_results(stubber, results_page(["tool"], [["a"], ["b"]], cursor="t1"))
    # Later pages have no header row; a data row that looks like the header must survive.
    expect_results(
        stubber, results_page(["tool"], [["tool"], ["c"]], header=False, cursor="t2"), "t1"
    )
    expect_results(stubber, results_page(["tool"], [["d"]], header=False), "t2")
    rows = list(make_athena(client, clock).rows(QID))
    assert [row["tool"] for row in rows] == ["a", "b", "tool", "c", "d"]


def test_rows_returns_none_for_sql_nulls(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    expect_results(stubber, results_page(["tool", "sentiment"], [["dbt", None]]))
    assert list(make_athena(client, clock).rows(QID)) == [{"tool": "dbt", "sentiment": None}]


def test_rows_of_an_empty_result_is_empty(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    expect_results(stubber, results_page(["tool"], []))
    assert list(make_athena(client, clock).rows(QID)) == []


def test_rows_without_a_header_keeps_the_first_row(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    expect_results(stubber, results_page(["db"], [["pulse_raw"]], header=False))
    rows = list(make_athena(client, clock).rows(QID, has_header=False))
    assert rows == [{"db": "pulse_raw"}]


def test_rows_is_lazy_and_fetches_pages_on_demand(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    expect_results(stubber, results_page(["n"], [["1"]], cursor="t1"))
    expect_results(stubber, results_page(["n"], [["2"]], header=False), "t1")
    iterator = make_athena(client, clock).rows(QID)
    assert next(iterator) == {"n": "1"}
    with pytest.raises(AssertionError, match="1 responses remaining"):
        stubber.assert_no_pending_responses()  # the second page has not been requested yet
    assert next(iterator) == {"n": "2"}


def test_duplicate_column_names_are_refused(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    expect_results(stubber, results_page(["id", "id"], [["1", "2"]]))
    with pytest.raises(StorageError, match="duplicate column names"):
        list(make_athena(client, clock).rows(QID))


def test_rows_wraps_aws_errors(client: "AthenaClient", stubber: Stubber, clock: FakeClock) -> None:
    stubber.add_client_error("get_query_results", service_error_code="InvalidRequestException")
    with pytest.raises(StorageError, match="Could not read results"):
        list(make_athena(client, clock).rows(QID))


# --- execute and query ------------------------------------------------------------------


def test_execute_runs_a_statement_and_returns_stats(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    stubber.add_response(
        "start_query_execution",
        {"QueryExecutionId": QID},
        {
            "QueryString": "msck repair table t",
            "WorkGroup": "pulse",
            "QueryExecutionContext": {"Database": "pulse_raw"},
        },
    )
    stubber.add_response(
        "get_query_execution",
        execution("SUCCEEDED", StatementType="DDL"),
        {"QueryExecutionId": QID},
    )
    assert make_athena(client, clock).execute("msck repair table t").statement_type == "DDL"


def test_query_starts_waits_and_returns_all_rows(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    stubber.add_response(
        "start_query_execution",
        {"QueryExecutionId": QID},
        {
            "QueryString": "select tool from agg where dt = ?",
            "WorkGroup": "pulse",
            "QueryExecutionContext": {"Database": "pulse_raw"},
            "ExecutionParameters": ["'2026-12-22'"],
        },
    )
    stubber.add_response("get_query_execution", execution("RUNNING"), {"QueryExecutionId": QID})
    stubber.add_response("get_query_execution", execution("SUCCEEDED"), {"QueryExecutionId": QID})
    expect_results(stubber, results_page(["tool"], [["dbt"], ["spark"]]))
    rows = make_athena(client, clock).query(
        "select tool from agg where dt = ?", parameters=["2026-12-22"]
    )
    assert rows == [{"tool": "dbt"}, {"tool": "spark"}]


def test_query_surfaces_a_failed_query_and_never_reads_results(
    client: "AthenaClient", stubber: Stubber, clock: FakeClock
) -> None:
    stubber.add_response("start_query_execution", {"QueryExecutionId": QID})
    stubber.add_response(
        "get_query_execution", execution("FAILED", reason="SYNTAX_ERROR"), {"QueryExecutionId": QID}
    )
    with pytest.raises(StorageError, match="SYNTAX_ERROR"):
        make_athena(client, clock).query("selct 1")


# --- construction -----------------------------------------------------------------------


def test_from_settings_uses_the_workgroup_and_raw_database_by_default() -> None:
    with mock_aws():
        boto3.client("athena", region_name="us-east-1").create_work_group(Name="pulse")
        athena = Athena.from_settings(Settings(aws_region="us-east-1", athena_workgroup="pulse"))
        assert athena.start("select 1")  # moto accepts it and returns an execution id


def test_from_settings_database_override() -> None:
    with mock_aws():
        boto3.client("athena", region_name="us-east-1").create_work_group(Name="pulse")
        athena = Athena.from_settings(Settings(aws_region="us-east-1"), database="pulse_marts")
        assert athena.start("select 1")
