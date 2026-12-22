"""A small typed wrapper around Athena: start a query, wait for it, read the results.

Athena is asynchronous: ``StartQueryExecution`` returns an id, the query runs, and
results are fetched in pages. This wrapper hides the polling and pagination and turns
every failure into :class:`~pulse.errors.StorageError` (a query that FAILED or was
CANCELLED, a timeout, an AWS error), so an Airflow task fails instead of carrying on
with missing data.

The results location and the per-query scan limit come from the Athena *workgroup*
(created in a later step), so this code never sets an output bucket itself.

Athena returns every value as text, so callers cast what they need.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

from botocore.exceptions import BotoCoreError, ClientError

from pulse.errors import StorageError
from pulse.logging import get_logger
from pulse.storage.aws import RETRY_CONFIG, make_session

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence

    from types_boto3_athena import AthenaClient
    from types_boto3_athena.type_defs import StartQueryExecutionInputTypeDef

    from pulse.config import Settings

type Row = dict[str, str | None]
type Parameter = str | int | float

_PAGE_SIZE = 1000  # the maximum Athena allows
_RUNNING_STATES = frozenset({"QUEUED", "RUNNING"})

log = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class QueryStats:
    """What a finished query reports about itself. Bytes scanned is what Athena bills for."""

    query_id: str
    statement_type: str
    data_scanned_bytes: int
    execution_ms: int


@dataclass(frozen=True, slots=True)
class PollPolicy:
    """How long and how often to poll a running query.

    ``sleep`` and ``monotonic`` are injectable so tests run instantly.
    """

    timeout_seconds: float = 300.0
    initial_seconds: float = 0.5
    max_seconds: float = 5.0
    sleep: Callable[[float], None] = time.sleep
    monotonic: Callable[[], float] = time.monotonic


def sql_literal(value: Parameter) -> str:
    """Render a Python value as a SQL literal for an Athena ``?`` parameter.

    Strings are single-quoted with embedded quotes doubled. Booleans are refused
    because ``True`` would silently render as ``1``.
    """
    if isinstance(value, bool):
        msg = "Boolean query parameters are not supported; pass a string or a number"
        raise TypeError(msg)
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return repr(value)


class Athena:
    """Runs Athena queries in one workgroup."""

    def __init__(
        self,
        client: AthenaClient,
        *,
        workgroup: str,
        database: str | None = None,
        polling: PollPolicy | None = None,
    ) -> None:
        """Create a runner.

        Args:
            client: A boto3 Athena client.
            workgroup: Workgroup the queries run in (sets output location and limits).
            database: Default database for queries that do not name one.
            polling: Timeout and poll spacing. Defaults to 5 minutes, polling every
                0.5s and backing off to 5s.
        """
        self._client = client
        self._workgroup = workgroup
        self._database = database
        self._polling = polling or PollPolicy()

    @classmethod
    def from_settings(cls, settings: Settings, *, database: str | None = None) -> Athena:
        """Build a runner for the configured workgroup and the raw database by default."""
        client = make_session(settings).client("athena", config=RETRY_CONFIG)
        return cls(
            client,
            workgroup=settings.athena_workgroup,
            database=database or settings.glue_raw_database,
        )

    def start(
        self,
        sql: str,
        *,
        database: str | None = None,
        parameters: Sequence[Parameter] = (),
        request_token: str | None = None,
    ) -> str:
        """Start a query and return its execution id without waiting.

        Args:
            sql: The statement. Use ``?`` placeholders together with ``parameters``.
            database: Overrides the default database.
            parameters: Values for the ``?`` placeholders, in order. They are rendered
                with :func:`sql_literal`, so strings are quoted and escaped.
            request_token: Makes the call idempotent: starting twice with the same
                token returns the same execution instead of running the query twice.
                Athena requires 32 to 128 characters.
        """
        request: StartQueryExecutionInputTypeDef = {
            "QueryString": sql,
            "WorkGroup": self._workgroup,
        }
        if parameters:
            request["ExecutionParameters"] = [sql_literal(value) for value in parameters]
        if request_token is not None:
            request["ClientRequestToken"] = request_token
        chosen_database = database or self._database
        if chosen_database is not None:
            request["QueryExecutionContext"] = {"Database": chosen_database}
        try:
            response = self._client.start_query_execution(**request)
        except (BotoCoreError, ClientError) as error:
            msg = f"Could not start Athena query: {error}"
            raise StorageError(msg) from error
        return response["QueryExecutionId"]

    def wait(self, query_id: str) -> QueryStats:
        """Poll until the query succeeds, and return its statistics.

        Raises:
            StorageError: If the query FAILED or was CANCELLED, if AWS errors, or if
                it is still running after the timeout (it is then cancelled).
        """
        policy = self._polling
        deadline = policy.monotonic() + policy.timeout_seconds
        delay = policy.initial_seconds
        while True:
            try:
                execution = self._client.get_query_execution(QueryExecutionId=query_id)[
                    "QueryExecution"
                ]
            except (BotoCoreError, ClientError) as error:
                msg = f"Could not read the status of Athena query {query_id}: {error}"
                raise StorageError(msg) from error
            status = execution.get("Status", {})
            state = status.get("State", "UNKNOWN")
            if state == "SUCCEEDED":
                statistics = execution.get("Statistics", {})
                stats = QueryStats(
                    query_id=query_id,
                    statement_type=execution.get("StatementType", "UNKNOWN"),
                    data_scanned_bytes=statistics.get("DataScannedInBytes", 0),
                    execution_ms=statistics.get("TotalExecutionTimeInMillis", 0),
                )
                log.info(
                    "athena_query_done",
                    query_id=query_id,
                    data_scanned_bytes=stats.data_scanned_bytes,
                    execution_ms=stats.execution_ms,
                )
                return stats
            if state not in _RUNNING_STATES:
                reason = status.get("StateChangeReason", "no reason given")
                msg = f"Athena query {query_id} ended as {state}: {reason}"
                raise StorageError(msg)
            if policy.monotonic() >= deadline:
                self._cancel(query_id)
                msg = (
                    f"Athena query {query_id} still {state} after "
                    f"{policy.timeout_seconds:.0f}s; cancelled"
                )
                raise StorageError(msg)
            policy.sleep(delay)
            delay = min(delay * 2, policy.max_seconds)

    def _cancel(self, query_id: str) -> None:
        """Best-effort cancel. A failure here must not hide the timeout that caused it."""
        try:
            self._client.stop_query_execution(QueryExecutionId=query_id)
        except (BotoCoreError, ClientError):
            log.warning("athena_cancel_failed", query_id=query_id)

    def rows(self, query_id: str, *, has_header: bool = True) -> Iterator[Row]:
        """Yield result rows of a finished query as ``{column: value}`` dicts, page by page.

        Args:
            query_id: A query that has SUCCEEDED (see :meth:`wait`).
            has_header: Athena puts the column names in the first row of the first page
                for ``SELECT`` queries. Leave True for those; set False for statements
                that return data without a header.
        """
        paginator = self._client.get_paginator("get_query_results")
        pages = paginator.paginate(
            QueryExecutionId=query_id, PaginationConfig={"PageSize": _PAGE_SIZE}
        )
        columns: list[str] = []
        first_page = True
        try:
            for page in pages:
                result_set = page.get("ResultSet", {})
                if first_page:
                    infos = result_set.get("ResultSetMetadata", {}).get("ColumnInfo", [])
                    columns = [info["Name"] for info in infos]
                    if len(set(columns)) != len(columns):
                        msg = (
                            f"Athena query {query_id} returned duplicate column names "
                            f"{columns}; alias them in the query"
                        )
                        raise StorageError(msg)
                data = result_set.get("Rows", [])
                if first_page and has_header:
                    data = data[1:]
                first_page = False
                for raw_row in data:
                    values = [cell.get("VarCharValue") for cell in raw_row.get("Data", [])]
                    yield dict(zip(columns, values, strict=True))
        except (BotoCoreError, ClientError) as error:
            msg = f"Could not read results of Athena query {query_id}: {error}"
            raise StorageError(msg) from error

    def execute(
        self,
        sql: str,
        *,
        database: str | None = None,
        parameters: Sequence[Parameter] = (),
        request_token: str | None = None,
    ) -> QueryStats:
        """Run a statement that returns no rows (DDL, ``INSERT``, ``OPTIMIZE``) and wait for it."""
        query_id = self.start(
            sql, database=database, parameters=parameters, request_token=request_token
        )
        return self.wait(query_id)

    def query(
        self,
        sql: str,
        *,
        database: str | None = None,
        parameters: Sequence[Parameter] = (),
        request_token: str | None = None,
    ) -> list[Row]:
        """Run a ``SELECT``, wait, and return all rows."""
        query_id = self.start(
            sql, database=database, parameters=parameters, request_token=request_token
        )
        self.wait(query_id)
        return list(self.rows(query_id))
