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

The archive manifest, compressed byte count, SHA-256, gzip integrity, and event count are checked before Bronze publication. The ledger and archive hour make replays idempotent. The scheduler is bounded to one archive per run. In `scheduled` mode, the hour derived from the trigger time gets priority when it still needs an attempt; otherwise discovery falls through to the oldest durable pending, failed, backoff-expired, unpublished-correction, or stale-running ledger hour, then to the oldest missing hour in the bounded lookback. `recover` mode skips scheduled-hour priority and drains durable ledger work first. A 404 or transient failure records a pending ledger row with exponential backoff instead of a completed archive. `max_hours`, lookback, publication lag, and the UTC Quartz schedule are bundle variables, but the benchmark-approved cap remains one.

## Lakeflow model DAG

The dev job now has ten native `build_<model>` tasks generated from dbt's parsed manifest. Each task runs `dbt build` for one model, which includes its attached unit tests, materialization, and single-model data tests. Source-referencing singular tests are selected explicitly; three cross-model tests run once after all referenced models pass. The generator removes redundant dependency edges while preserving reachability, and publication waits on the terminal model branches and cross-model validation.

```mermaid
flowchart LR
    A[Ingest one archive] --> B[Validate Bronze]
    B --> C{New valid archive or correction?}
    C -->|yes| D[10 native build_model tasks<br/>manifest dependency DAG]
    C -->|no| N[No-op: skip dbt and publication]
    D --> E[Cross-model tests]
    D --> F[Publish validated checksum]
    E --> F
    F --> G[Retention preview]
```

A false gate skips transformations when there is no new valid archive or completed correction to publish: a deferred 404 archive validates as pending, reports `process_required=false`, and all build, publication, and retention tasks are excluded. The scheduled hour is derived from the stable UTC trigger time with a configurable 50-minute publication lag; naive trigger timestamps are treated as UTC. Replaying an already published checksum is a no-op. The dev bundle sets a bounded four-archives-per-day cadence (`0 50 0,6,12,18 * * ?`, one archive per run) as the next evaluation step after the hourly 24/day experiment was rejected; production remains paused at its daily 04:00 UTC schedule. The task graph has `max_concurrent_runs=1` and at most one archive per run.

A failed correction remains unpublished because Silver events and downstream Gold read the last published checksum. Native Lakeflow repair can reuse completed ingestion checkpoints and successful tasks. The exact per-model and cross-model selectors are checked against dbt's manifest; current selector verification found all 32 data tests and four unit tests selected exactly once.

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

The production job remains paused and unchanged while the compact graph is validated in dev. [Open the dev Lakeflow job](https://dbc-2b5c4769-7757.cloud.databricks.com/?o=3585137519370384#job/841207157706783) or its [successful scheduled run](https://dbc-2b5c4769-7757.cloud.databricks.com/?o=3585137519370384#job/841207157706783/run/66629452852813).

![Dev Lakeflow job with compact manifest-derived model build dependencies](docs/screenshots/lakeflow-job.png)

![Successful scheduled dev Lakeflow run showing ingestion, Bronze validation, work gate, ten dbt build tasks, cross-model validation, publication, and retention](docs/screenshots/successful-pipeline-run.png)

## Measured results and limitations

The Phase 0 Free Edition benchmark processed two finalized hours with 1,042,826,945 compressed bytes total. A representative full run took 98.979 seconds; replay preserved counts and fingerprints across Bronze, Silver, and Gold. The prior split model-level dev run accepted one 585,611,346-byte archive with 750,787 source events, retained 227,495 Bronze rows, quarantined ten, and passed 32 data tests and four unit tests. The compact graph was validated on two newer archives: recovery run `808920524269685` processed UTC hour `2026-12-21-20` (591,414,319 compressed bytes, 796,475 source events, 276,883 Bronze rows, 13 quarantined) in 341.5 seconds, and scheduled `PERIODIC` run `66629452852813` processed `2026-12-22-07` (612,254,292 compressed bytes, 832,395 source events, 298,329 Bronze rows, seven quarantined) in 310.9 seconds. In the scheduled run, ingestion took 86 seconds, the ten `dbt build` tasks 30–44 seconds each, cross-model validation 28 seconds, publication 10 seconds, and retention preview 5 seconds. The compact dbt phase used 365 seconds of cumulative task execution and 11 seconds of setup versus 795 seconds of execution and 55 seconds of setup for the earlier 23-task split DAG; the previous monolithic dbt task was 58 seconds. Replaying the published `2026-12-21-20` checksum after clearing only `published_checksum` (run `719754430760695`) reused the archive checkpoint in 20 seconds, rebuilt all models, and restored identical layer counts and event hash `-1127331546872`. That run's retention task timed out at the old 180-second limit after publication succeeded; the limit is now 300 seconds, and the next scheduled run completed retention preview in 5 seconds with no eligible hours.

Dev now reports seven published archive hours, 162 missing hours, zero pending or failed hours, 5,450,530 published source events, and latest published hour `2026-12-22T07:00Z`; the pending 404 case for `2026-12-22-07` in run `1116760057851457` validated with `process_required=false` and skipped every build, publication, and retention task until the archive appeared. The production Dashboard screenshot is from its 2026-12-15 capture: one published hour and seven missing hours (12.5%), with five hours of publication lag. Production still has one published hour. These are sampled observations, not complete hourly coverage. Benchmark and implementation evidence is in [`reports/benchmark.md`](reports/benchmark.md) and [`reports/implementation.md`](reports/implementation.md).

Free Edition's fair-usage policy warns that exceeding quota shuts compute down for the rest of the day. `system.billing.usage` shows dev job usage of 2.944–3.754 DBUs/day on December 17–20, with 21–24 runs/day and about 0.14–0.15 DBU per 34-second failed scheduled run; December 16's single full 27-task model run used 1.2218 DBUs. The hourly 24/day experiment produced 100 consecutive failed scheduled runs from December 17 13:50 UTC to December 21 16:50 UTC because `ALTER TABLE ... ADD COLUMNS IF NOT EXISTS` is invalid on the warehouse; ingestion now checks `spark.table(...).schema.fields` before running `ALTER TABLE ... ADD COLUMNS (next_attempt_at TIMESTAMP)`. After 16:50 UTC on December 21 there were no scheduled triggers in `system.billing.usage` or `system.access.audit` until a manual dev run succeeded at 08:53 UTC on December 22, consistent with a Free Edition compute shutdown. Usage rows for December 22 were not yet ingested at 09:40 UTC, so the per-run DBU of the compact graph is not yet measured. The 24/day cadence is therefore rejected; dev is configured for a bounded four-archives-per-day evaluation at one archive per run, and the production schedule remains paused at one archive per day. Seven-day archive/Bronze cleanup remains preview-only until live retention-age and historical-metric checks are possible.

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

For a new workspace deployment, create the `github_activity` catalog with default storage, target schema, and managed `archives` volume. Deploy the job first, run one finalized archive, then deploy the full bundle so Genie can resolve the curated tables. Keep production paused while validating. To replay or recover a specific UTC archive hour:

```sh
databricks bundle deploy -t dev -p DEFAULT --select jobs.github_activity
databricks bundle run -t dev -p DEFAULT github_activity --params hour=YYYY-MM-DD-HH
databricks bundle deploy -t dev -p DEFAULT
```

Never place OAuth tokens or local authentication caches in the repository. Olist catalogs, jobs, schedules, and data are outside this project and must remain untouched.
