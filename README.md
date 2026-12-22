# DE Tool Pulse

A data engineering project that answers one question: **which data tools is the data engineering community talking about, and is sentiment toward them going up or down?**

It ingests posts from Reddit and Hacker News, lands them in an S3 data lake, models them with dbt on Athena and Iceberg, uses an LLM to extract tool mentions and sentiment, and publishes a dashboard.

> Status: rebuild in progress. This repository began as a 2024 Airflow, Reddit and S3 tutorial pipeline. It is being rebuilt step by step, one pull request per step. The previous history was retired because it contained credentials.

## Planned stack

| Layer | Choice |
|---|---|
| Orchestration | Apache Airflow 3 (TaskFlow API, Assets), LocalExecutor, Docker on a small EC2 instance |
| Storage | Amazon S3, partitioned raw JSONL, Apache Iceberg tables |
| Query and transform | Amazon Athena, AWS Glue Data Catalog, dbt (dbt-athena) |
| Enrichment | Claude Haiku 5.5 through the Message Batches API, validated with pydantic |
| Infrastructure | Terraform, GitHub Actions with OIDC (no stored AWS keys) |
| Code quality | uv, ruff, strict pyright, pre-commit, pytest |
| Presentation | Evidence dashboard and dbt docs on GitHub Pages |

## Roadmap

| Step | Scope |
|---|---|
| 01 | Python tooling, strict type checking, CI |
| 02 | Typed settings, structured logging, error hierarchy |
| 03 | Data contracts and quarantine |
| 04 | Reddit source |
| 05 | Hacker News source and tool taxonomy |
| 06 | Idempotent S3 and Athena helpers |
| 07 | Terraform: state, data lake, catalog, Athena |
| 08 | IAM, GitHub OIDC, secrets, alerts |
| 09 | Airflow 3 image and compose stack |
| 10 | Ingest DAG |
| 11 | EC2 host and continuous deployment |
| 12 | Hacker News backfill and runbook |
| 13 | dbt project and staging models |
| 14 | dbt intermediate models and Iceberg marts |
| 15 | Transform DAGs and dbt slim CI |
| 16 | LLM enrichment core |
| 17 | Enrichment DAG and marts merge |
| 18 | Enrichment evaluation |
| 19 | Dashboard |
| 20 | Documentation and architecture decision records |

## License

MIT
