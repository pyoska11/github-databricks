# GitHub Activity Lakehouse

[![CI](https://github.com/pyoska11/github-databricks/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/pyoska11/github-databricks/actions/workflows/ci.yml)

A bounded, UTC-aligned data engineering project for analyzing observed public GitHub activity from OpenDigger hourly archives. It supports repository activity analysis, publication coverage monitoring, and repeatable archive recovery on Databricks Free Edition.

> Star events are observed `WatchEvent` activity, not current repository star totals. Coverage is partial and sampled; missing hours mean unknown activity.

## Architecture

```mermaid
flowchart LR
    A[OpenDigger hourly archives] --> B[Bounded Lakeflow ingestion]
    B --> C[Unity Catalog archive volume]
    B --> D[Bronze Delta and ingestion ledger]
    D --> E[dbt Silver observations]
    E --> F[Published Silver events]
    F --> G[Gold activity and coverage marts]
    G --> H[AI/BI Dashboard]
    G --> I[Native Genie]
    J[dbt tests] --> K[Publication checkpoint]
    G --> K
```

## Stack and data model

- **Databricks Free Edition:** Lakeflow Jobs, serverless SQL warehouse, Unity Catalog managed volume and Delta tables.
- **Transform and quality:** dbt Core with `dbt-databricks`; Python 3.12, `requests`, pytest, Ruff, and uv.
- **Analytics:** native Databricks AI/BI Dashboard and Genie; no external LLM or dashboard service.
- **CI:** GitHub Actions runs locked dependency sync, lint, formatting, pytest, and dbt parsing. Cloud deployment uses the local `DEFAULT` OAuth profile.

| Layer | Contents |
| --- | --- |
| Bronze | Complete compressed archives in the project volume; selected Watch, Fork, Pull Request, and Issues events in Delta; malformed records quarantined; durable per-hour ingestion ledger. |
| Silver | Checksum-versioned observations and canonical events. Downstream events select the last published checksum, so an unvalidated correction does not replace published analytics. |
| Gold | Hourly and daily repository activity, repository dimension, event-type counts, PR/issue activity, matched-period trends, and data coverage and pipeline health marts. |

The archive manifest, compressed byte count, SHA-256, gzip integrity, and event count are checked before Bronze publication. The ledger and archive hour make replays idempotent. The scheduler is bounded to one archive per run; stale pending or failed hours are selected from the ledger before recent gaps. Each run processes at most one archive. `max_hours`, lookback, and the UTC Quartz schedule are bundle variables, but the benchmark-approved cap remains one.

The inspected OpenDigger payload omitted `payload.pull_request.merged` for all 6,869 closed PR events in the production sample. The project reports merge status as unknown and returns a null merged total when any relevant status is missing. It does not treat missing payload data as zero.

## Dashboard and Genie

- [Published production Dashboard](https://dbc-2b5c4769-7757.cloud.databricks.com/dashboardsv3/01f1f882fe41109bba25a125039a4198/published)
- [Published production Genie space](https://dbc-2b5c4769-7757.cloud.databricks.com/genie/rooms/01f1f88359a8135d9ed9a766d63ff85a)

The Dashboard has Overview, Repository Analytics, Activity Trends, and Pipeline Monitoring pages. Overview includes seven KPI counters. Its curated datasets show partial UTC coverage, top repositories by observed stars and forks, daily/hourly activity, quality counts, and missing hours. Repository Analytics includes a repository selector and UTC date-range filter shared by its three rankings; both were tested against production data. Genie instructions define publication filters, comparable covered periods, and unavailable metrics. Representative questions include:

- Which repositories had the most observed star or fork events in published hours?
- What were observed event and PR/issue counts by UTC hour or day?
- How many archive hours are published, missing, pending, or failed?
- What merged PR total can be reported when merge status is missing?

The screenshots below were captured from the published production UI after refreshing the Dashboard datasets. The production snapshot at capture had one published archive hour out of eight expected (12.5% coverage), seven missing hours, and a five-hour publication lag. This is partial, sampled activity, not complete hourly coverage.

### Dashboard

#### Overview

![Production Dashboard overview with observed activity KPIs and partial UTC coverage](docs/screenshots/dashboard-overview.png)

#### Repository analytics

![Production repository rankings for observed star events, forks, and activity](docs/screenshots/dashboard-repositories.png)

#### Activity trends

![Production hourly and daily activity trends for covered UTC periods](docs/screenshots/dashboard-trends.png)

#### Pipeline monitoring

![Production publication health, missing hours, lag, and data quality](docs/screenshots/dashboard-monitoring.png)

### Genie example

The example ranks repositories by observed star events in published archive hours. These are not current repository star totals.

![Native Genie answer with top five repositories by observed star events](docs/screenshots/genie-example.png)

### Lakeflow orchestration

![Production Lakeflow job and recent task history](docs/screenshots/lakeflow-job.png)

![Successful production ingestion, transform, publish, and retention tasks](docs/screenshots/successful-pipeline-run.png)

## Measured results and limitations

The Phase 0 Free Edition benchmark processed two finalized hours with 1,042,826,945 compressed bytes total. A representative full run took 98.979 seconds; replay preserved counts and fingerprints across Bronze, Silver, and Gold. The latest dev ingest accepted 550,596,491 compressed bytes and 772,407 source events in 85 seconds. Its full first attempt stopped at a dbt ambiguous-column error; a checkpointed transform-only resume passed 15 data tests and 4 SQL unit tests without another download.

The last verified dev snapshot has four published hours and three finalized missing hours (57.14%). The refreshed production Dashboard snapshot shown above has one published hour and seven missing hours (12.5%), with five hours of publication lag. These are sampled observations, not complete hourly coverage. Benchmark and implementation evidence is in [`reports/benchmark.md`](reports/benchmark.md) and [`reports/implementation.md`](reports/implementation.md).

Free Edition quota headroom is not established by a few runs. Both production and dev schedules are paused pending longer observation and acceptance review. The recommended sustainable cadence remains one archive per day; do not progress to 4, 6, 12, or 24 daily archives without measured headroom. Seven-day archive/Bronze cleanup remains preview-only until live retention-age and historical-metric checks are possible.

## Reproduce locally

Requirements: Python 3.12, uv 0.10.6, Databricks CLI 1.31.0 or later, the existing `DEFAULT` OAuth profile, and warehouse `956f28a1a104215e`.

```sh
uv sync --locked --group dbt
uv run --no-sync ruff check src notebooks tests scripts
uv run --no-sync ruff format --check src notebooks tests scripts
uv run --no-sync pytest
databricks bundle validate -t dev -p DEFAULT
databricks bundle validate -t prod -p DEFAULT
```

For a new workspace deployment, create the `github_activity` catalog with default storage, target schema, and managed `archives` volume. Deploy the job first, run one finalized archive, then deploy the full bundle so Genie can resolve the curated tables. Keep both schedules paused while validating. To replay or recover a specific UTC archive hour:

```sh
databricks bundle deploy -t dev -p DEFAULT --select jobs.github_activity
databricks bundle run -t dev -p DEFAULT github_activity --params hour=YYYY-MM-DD-HH
databricks bundle deploy -t dev -p DEFAULT
```

Never place OAuth tokens or local authentication caches in the repository. Olist catalogs, jobs, schedules, and data are outside this project and must remain untouched.
