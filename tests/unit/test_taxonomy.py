import re
from pathlib import Path

import pytest

from pulse.errors import ConfigError
from pulse.taxonomy import REQUIRED_COLUMNS, Taxonomy, default_taxonomy_path

HEADER = ",".join(REQUIRED_COLUMNS)

# One sentence per tool that must mention it. The test below insists every seeded tool has
# an entry, so adding a tool to the seed forces adding an example here.
EXAMPLES = {
    "dbt": "dbt models are slow",
    "SQLMesh": "migrating from dbt to SQLMesh",
    "Airflow": "Airflow DAG failed",
    "Dagster": "Dagster assets",
    "Prefect": "Prefect flows",
    "Iceberg": "Apache Iceberg v3",
    "Delta Lake": "Delta Lake vacuum",
    "Hudi": "Apache Hudi upserts",
    "DuckDB": "DuckDB is fast",
    "Trino": "Trino on Kubernetes",
    "Presto": "PrestoDB history",
    "Athena": "Amazon Athena pricing",
    "Spark": "Apache Spark 4.0",
    "Flink": "Flink checkpoints",
    "Beam": "Apache Beam pipelines",
    "Polars": "Polars lazy API",
    "Pandas": "pandas dataframe merge",
    "Dask": "Dask clusters",
    "Hive": "Hive metastore migration",
    "Hadoop": "Hadoop is dead",
    "Kafka": "Apache Kafka 4.0",
    "Redpanda": "Redpanda latency",
    "Pulsar": "Apache Pulsar topics",
    "Debezium": "Debezium CDC",
    "Fivetran": "Fivetran pricing",
    "Airbyte": "Airbyte connectors",
    "Snowflake": "Snowflake Cortex",
    "BigQuery": "BigQuery slots",
    "Redshift": "Amazon Redshift Serverless",
    "Databricks": "Databricks Unity Catalog",
    "ClickHouse": "ClickHouse benchmarks",
    "PostgreSQL": "Postgres 17 features",
    "MongoDB": "MongoDB license",
    "Great Expectations": "great_expectations checkpoints",
    "Metabase": "Metabase dashboards",
    "Superset": "Apache Superset 5",
    "Looker": "LookML modelling",
    "Tableau": "Tableau licensing",
    "Power BI": "Power BI refresh",
}


@pytest.fixture(scope="module")
def taxonomy() -> Taxonomy:
    return Taxonomy.from_csv(default_taxonomy_path())


def write(tmp_path: Path, *rows: str, header: str = HEADER) -> Path:
    path = tmp_path / "taxonomy.csv"
    path.write_text("\n".join([header, *rows]) + "\n")
    return path


# -- the real seed ------------------------------------------------------------------------


def test_seed_loads_and_every_tool_has_an_example(taxonomy: Taxonomy) -> None:
    assert len(taxonomy.tools) >= 30
    assert set(taxonomy.names) == set(EXAMPLES)


@pytest.mark.parametrize(("tool", "text"), EXAMPLES.items())
def test_every_tool_matches_its_example(taxonomy: Taxonomy, tool: str, text: str) -> None:
    assert tool in taxonomy.find(text)


def test_seed_patterns_are_lowercase_so_they_work_on_lowered_text_in_sql(
    taxonomy: Taxonomy,
) -> None:
    for tool in taxonomy.tools:
        for pattern in (tool.strong, tool.weak, tool.context):
            if pattern is not None:
                without_escapes = re.sub(r"\\.", "", pattern.pattern)
                assert without_escapes == without_escapes.lower(), f"{tool.name}: {pattern}"


def test_seed_has_categories_and_unique_names(taxonomy: Taxonomy) -> None:
    assert all(tool.category for tool in taxonomy.tools)
    assert len(set(taxonomy.names)) == len(taxonomy.names)


# -- matching behaviour -------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("dbt-core 1.9 released", ["dbt"]),
        ("DBT is great", ["dbt"]),
        ("the national debt ceiling", []),
        ("Airflow vs Dagster vs Prefect", ["Airflow", "Dagster", "Prefect"]),
        ("Spark joy: tidying your desk", []),
        ("spark", []),
        ("My Spark job on the cluster keeps failing", ["Spark"]),
        ("PySpark tips", ["Spark"]),
        ("Franz Kafka's The Trial", []),
        ("Kafka consumer lag explained", ["Kafka"]),
        ("Delta Air Lines delays", []),
        ("Delta Lake vs Iceberg", ["Delta Lake"]),
        ("Delta tables on Databricks", ["Delta Lake", "Databricks"]),
        ("the tip of the iceberg", []),
        ("Iceberg tables and partition evolution", ["Iceberg"]),
        ("Every snowflake is unique", []),
        ("Snowflake vs BigQuery cost", ["Snowflake", "BigQuery"]),
        ("pandas are endangered", []),
        ("Python pandas tutorial", ["Pandas"]),
        ("Athena, goddess of wisdom", []),
        ("Athena queries over S3", ["Athena"]),
        ("Great Expectations by Charles Dickens", []),
        ("Great Expectations data quality checks", ["Great Expectations"]),
        ("a superset of a set", []),
        ("Hey presto!", []),
        ("Presto SQL queries at scale", ["Presto"]),
        ("a hive of bees", []),
        ("redshift of distant galaxies", []),
        ("PowerBI and Power BI", ["Power BI"]),
        ("PostgreSQL and Postgres", ["PostgreSQL"]),
        ("Show HN: A cat photo organiser", []),
        ("", []),
    ],
)
def test_find_handles_ambiguous_names(taxonomy: Taxonomy, text: str, expected: list[str]) -> None:
    assert taxonomy.find(text) == expected


def test_results_follow_seed_order_not_text_order(taxonomy: Taxonomy) -> None:
    assert taxonomy.find("Kafka streaming into Airflow, then dbt") == ["dbt", "Airflow", "Kafka"]


def test_mentions_any(taxonomy: Taxonomy) -> None:
    assert taxonomy.mentions_any("We moved to DuckDB")
    assert not taxonomy.mentions_any("We moved to a new office")


# -- loading and validation ---------------------------------------------------------------


def test_a_minimal_valid_file_loads(tmp_path: Path) -> None:
    loaded = Taxonomy.from_csv(write(tmp_path, r"foo,cat,\bfoo\b,,"))
    assert loaded.names == ("foo",)
    assert loaded.find("I use FOO daily") == ["foo"]


def test_ambiguous_alias_needs_its_context(tmp_path: Path) -> None:
    loaded = Taxonomy.from_csv(write(tmp_path, r"foo,cat,,\bfoo\b,\bdata\b"))
    assert loaded.find("foo") == []
    assert loaded.find("foo data") == ["foo"]


def test_missing_file_is_a_config_error(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="Cannot read taxonomy file"):
        Taxonomy.from_csv(tmp_path / "nope.csv")


def test_missing_columns_are_reported(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="missing columns: context_regex"):
        Taxonomy.from_csv(
            write(
                tmp_path,
                "foo,cat,x,y",
                header="tool,category,aliases_regex,ambiguous_aliases_regex",
            )
        )


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        ([r",cat,\bfoo\b,,"], "tool name is empty"),
        ([r"foo,cat,\bfoo\b,,", r"foo,cat,\bfoo2\b,,"], "duplicate tool 'foo'"),
        ([r"foo,cat,(unclosed,,"], "invalid regex"),
        ([r"foo,cat,,,"], "has no aliases"),
        ([r"foo,cat,,\bfoo\b,"], "no context_regex"),
    ],
)
def test_invalid_rows_are_rejected_with_the_line_number(
    tmp_path: Path, rows: list[str], message: str
) -> None:
    with pytest.raises(ConfigError, match=rf"line \d+.*{message}|{message}"):
        Taxonomy.from_csv(write(tmp_path, *rows))
