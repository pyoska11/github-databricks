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

## Lakeflow model DAG

The dev job exposes one native `run_<model>` and `test_<model>` task for each of the ten dbt models. `scripts/generate_job_tasks.py` reads dbt's parsed manifest and renders model dependencies, singular test assignment, and publication barriers into `resources/job.yml`. CI checks that the committed graph matches the manifest. Three model-level unit-test tasks run before materialization; models without unit tests do not get empty tasks. Model tests use cautious indirect selection, while cross-model singular tests are assigned once and wait for all referenced model validations.

```mermaid
flowchart TD
    Ingest[Ingest at most one archive] --> Bronze[Validate Bronze counts]
    Bronze --> UObs[Unit test: silver observations]
    UObs --> RObs[run_silver_observations]
    Bronze --> RObs
    RObs --> TObs[test_silver_observations]
    TObs --> REvents[run_silver_events]
    UEvents[Unit tests: silver events] --> REvents
    Bronze --> REvents
    REvents --> TEvents[test_silver_events]
    TEvents --> RDim[run_dim_repository]
    RDim --> TDim[test_dim_repository]
    TEvents --> UHourly[Unit test: hourly fact]
    UHourly --> RHourly[run_fact_repo_activity_hourly]
    TEvents --> RHourly
    RHourly --> THourly[test_fact_repo_activity_hourly]
    TDim --> THourly
    Bronze --> RCoverage[run_mart_data_coverage]
    RCoverage --> TCoverage[test_mart_data_coverage]
    TCoverage --> RHealth[run_mart_pipeline_health]
    RHealth --> THealth[test_mart_pipeline_health]
    TCoverage --> RTrending[run_mart_repo_trending]
    THourly --> RTrending
    TDim --> RTrending
    RTrending --> TTrending[test_mart_repo_trending]
    THourly --> RDaily[run_fact_repo_activity_daily]
    RDaily --> TDaily[test_fact_repo_activity_daily]
    TDaily --> RPrIssue[run_mart_pr_issue_activity]
    TDim --> RPrIssue
    RPrIssue --> TPrIssue[test_mart_pr_issue_activity]
    TEvents --> REventType[run_mart_event_type_hourly]
    REventType --> TEventType[test_mart_event_type_hourly]
    TObs --> Publish[Publish validated checksums]
    TEvents --> Publish
    TDim --> Publish
    THourly --> Publish
    TDaily --> Publish
    TCoverage --> Publish
    THealth --> Publish
    TTrending --> Publish
    TPrIssue --> Publish
    TEventType --> Publish
    Publish --> Retain[Preview retention]
```

Publication waits for all ten model test tasks. A failed correction remains unpublished because Silver events and downstream Gold read the last published checksum. Native Lakeflow repair reuses successful ingestion and unit tasks, then reruns the failed task and its dependents. The job has `max_concurrent_runs=1`; independent branches are scheduled in parallel within the workspace's Free Edition task cap.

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

The production job remains unchanged while the model-level graph is validated in dev. [Open the dev Lakeflow job](https://dbc-2b5c4769-7757.cloud.databricks.com/?o=3585137519370384#job/841207157706783) or its [successful repaired run](https://dbc-2b5c4769-7757.cloud.databricks.com/?o=3585137519370384#job/841207157706783/run/1072963352905360).

![Dev Lakeflow job with manifest-derived model run and test dependencies](docs/screenshots/lakeflow-job.png)

![Successful dev Lakeflow run showing ingestion, 10 model runs, 10 model tests, 3 unit-test tasks, publication, and retention](docs/screenshots/successful-pipeline-run.png)

![Dev Lakeflow repair timeline showing validation failure and successful repair attempts](docs/screenshots/lakeflow-repair-run.png)

## Measured results and limitations

The Phase 0 Free Edition benchmark processed two finalized hours with 1,042,826,945 compressed bytes total. A representative full run took 98.979 seconds; replay preserved counts and fingerprints across Bronze, Silver, and Gold. The model-level dev run accepted one 585,611,346-byte archive with 750,787 source events, retained 227,495 Bronze rows, and quarantined ten. The final repaired run passed 32 data tests and four unit tests, published the checksum, and completed retention preview. See [`reports/implementation.md`](reports/implementation.md) for run IDs and task timings.

Splitting dbt into 20 run/test tasks plus three unit-test tasks increased measured task time compared with the monolithic transform. For the same curated models, per-model tasks totaled 668 seconds of run/test execution and 22 seconds of setup, while the previous monolithic dbt task used 58 seconds of execution and two seconds of setup. The model task graph spanned 9 minutes 37 seconds from the first unit task through the last model test, with independent branches running concurrently. This measurement supports retaining the one-archive-per-day pilot; higher cadence is not recommended.

After the model-level repaired run, dev reports five published hours and 25 finalized missing hours (16.67%), with 13 hours of publication lag. The production Dashboard screenshot is from its 2026-12-15 capture: one published hour and seven missing hours (12.5%), with five hours of publication lag. These are sampled observations, not complete hourly coverage. Benchmark and implementation evidence is in [`reports/benchmark.md`](reports/benchmark.md) and [`reports/implementation.md`](reports/implementation.md).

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
