# GitHub Activity Lakehouse

[![CI](https://github.com/pyoska11/github-databricks/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/pyoska11/github-databricks/actions/workflows/ci.yml)

A bounded, UTC-aligned data engineering project for analyzing observed public GitHub activity from OpenDigger hourly archives. It supports repository activity analysis, publication coverage monitoring, and repeatable archive recovery on Databricks Free Edition.

> Star events are observed `WatchEvent` activity, not current repository star totals. Coverage is partial and sampled; missing hours mean unknown activity.

## Architecture

```mermaid
flowchart LR
    A[OpenDigger hourly archive] --> B[Ingest job: hourly at :50<br/>One archive + Bronze validation]
    B --> C[Unity Catalog archive volume]
    B --> D[Bronze Delta and ingestion ledger]
    D --> E[Gated transform job<br/>Batch snapshot and candidate scope]
    E --> F[Validate candidate Silver/Gold]
    F -->|validated batch only| G[Atomic checksum publish]
    G --> H[Refresh published Gold views]
    H --> I[AI/BI Dashboard]
    H --> J[Native Genie]
    H --> K[Retention preview / scoped apply]
```

## Stack and data model

- **Databricks Free Edition:** Lakeflow Jobs, serverless SQL warehouse, Unity Catalog managed volume and Delta tables.
- **Transform and quality:** dbt Core with `dbt-databricks`; Python 3.12, `requests`, pytest, Ruff, and uv.
- **Analytics:** native Databricks AI/BI Dashboard and Genie; no external LLM or dashboard service.
- **CI:** GitHub Actions runs locked dependency sync, lint, formatting, pytest, and dbt parsing. Cloud deployment uses the local `DEFAULT` OAuth profile.

| Layer | Contents |
| --- | --- |
| Bronze | Complete compressed archives in the project volume; selected Watch, Fork, Pull Request, and Issues events in Delta; malformed records quarantined; durable per-hour ingestion ledger with gap cursor. |
| Candidate | `dev_candidate`/`prod_candidate` schema clones published Silver observations and builds scoped Silver/Gold views for the explicit batch of complete unpublished hour/checksum pairs. Validation checks snapshot stability, scope coverage, Bronze/Silver reconciliation and Gold equality before anything becomes visible. |
| Silver | Checksum-versioned observations and canonical events. Downstream events select the published checksum, so an unvalidated candidate or failed correction never replaces published analytics. |
| Gold | Hourly and daily repository activity, repository dimension, event-type counts, PR/issue activity, matched-period trends, and data coverage and pipeline health marts. |

The archive manifest, compressed byte count, SHA-256, gzip integrity, and event count are checked before Bronze publication. The ledger and archive hour make replays idempotent. The ingest job runs at most one archive per run and one concurrent run. In `scheduled` mode the hour derived from the trigger time gets priority when it still needs an attempt; otherwise discovery falls through to the oldest durable pending, failed, backoff-expired, unpublished-correction, or stale-running ledger hour, then to the durable gap cursor and finally missing hours in the bounded lookback. `recover` mode skips scheduled-hour priority and drains durable ledger work first. A 404 or transient failure records a pending ledger row with exponential backoff instead of a completed archive; it is never reported as ingested. Normal hourly replay of a published hour is an explicit no-op, while `force_recheck=true` re-downloads the source, compares its checksum, and records a correction only when the checksum changes. Publication lag, lookback, and the schedules are bundle variables; the benchmark-approved cap remains one archive per run.

## Lakeflow orchestration

The dev bundle has two non-overlapping Lakeflow jobs, each with `max_concurrent_runs=1`:

- **Ingest** (`841207157706783`) runs every hour at `:50` UTC (`0 50 * * * ?`). Its three tasks are `schedule_guard`, `ingest`, and `bronze_validation`. `schedule_guard` pauses the job schedule if three consecutive periodic runs fail, while manual/repair runs bypass the breaker. `bronze_validation` reconciles ledger Bronze and quarantine counts and reports whether downstream work is needed.
- **Transform** (`201524833587084`) runs at `:15` every four hours (`0 15 0,4,8,12,16,20 * * ?`). Its 18-task graph begins with `schedule_guard`, `prepare_batch`, and a `transform_gate` condition. `prepare_batch` snapshots all complete unpublished `(hour, checksum)` pairs into `transform_batches`/`transform_batch_items`, creates the candidate Silver clone and scoped views, and supersedes abandoned unvalidated batches. When the gate is false, every build, validation, publish, refresh, and retention task is excluded. When true, ten manifest-derived native `build_<model>` dbt tasks run with one `dbt build --select <model>` command per model, preserving per-model run/test results and all 32 data tests and five dbt unit tests exactly once. One `cross_model_validation` task runs the three cross-model singular tests. `validate_candidate` verifies the exact batch snapshot, candidate scope coverage, absence of leaking events, Silver/Bronze reconciliation, and Silver hourly versus Gold event equality. Only a `validated` batch can proceed to `publish`, which immediately rechecks the snapshot, merges only the batch's candidate Silver rows into the main schema, and atomically MERGEs `published_checksum` for those exact batch hours/checksums. `refresh_published_models` then rebuilds the published main-schema views excluding `silver_observations`, and `retention` runs preview by default with a 100-hour cap.

```mermaid
flowchart LR
    A[Hourly ingest job :50] --> B[schedule_guard]
    B --> C[ingest one archive]
    C --> D[bronze_validation]
    D -. durable ledger/completed pair .-> E[Transform job :15 every 4h]
    E --> F[schedule_guard]
    F --> G[prepare_batch snapshot + candidate clone]
    G --> H{has unpublished batch?}
    H -->|no| N[All downstream tasks excluded]
    H -->|yes| I[10 native build_model dbt build tasks]
    I --> J[cross_model_validation]
    J --> K[validate_candidate]
    K --> L[publish validated batch only]
    L --> M[refresh_published_models]
    L --> O[retention preview / scoped apply]
```

A deferred 404 archive validates as pending, reports `process_required=false`, and leaves no complete unpublished pair, so the transform gate excludes all downstream work. Publication lag is 60 minutes because OpenDigger manifests observed in dev became publicly available about 61 minutes after hour end; the scheduled trigger derives the expected finalized hour from stable UTC trigger time and rejects a future expected hour. A failed or invalid candidate remains unpublished because main Silver events and downstream Gold read the last published checksum. Native Lakeflow repair can reuse successful ingestion checkpoints and completed tasks; a new transform run supersedes any abandoned `preparing`/`validated` batch.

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

The production job remains paused and unchanged while the split hourly ingest and gated batch transform are validated in dev. [Open the dev ingest Lakeflow job](https://dbc-2b5c4769-7757.cloud.databricks.com/?o=3585137519370384#job/841207157706783), its [latest verified scheduled ingest run](https://dbc-2b5c4769-7757.cloud.databricks.com/?o=3585137519370384#job/841207157706783/run/507638372698746), the [dev transform Lakeflow job](https://dbc-2b5c4769-7757.cloud.databricks.com/?o=3585137519370384#job/201524833587084), or its [four-hour validated batch run](https://dbc-2b5c4769-7757.cloud.databricks.com/?o=3585137519370384#job/201524833587084/run/708964258386732). The Lakeflow screenshots below were refreshed from the authenticated dev UI on 2026-12-24: the 18-task split transform job graph and all 18 tasks succeeded in scheduled run `708964258386732`; they exclude account identity and workspace paths.

![Dev Lakeflow transform job with split 18-task manifest-derived model build dependencies](docs/screenshots/lakeflow-job.png)

![Successful scheduled dev split Lakeflow run showing all 18 tasks succeeded through candidate validation, publication, refresh, and retention](docs/screenshots/successful-pipeline-run.png)

## Measured results and limitations

The Phase 0 Free Edition benchmark processed two finalized hours with 1,042,826,945 compressed bytes total. A representative full run took 98.979 seconds; replay preserved counts and fingerprints across Bronze, Silver, and Gold. The prior split model-level dev run accepted one 585,611,346-byte archive with 750,787 source events, retained 227,495 Bronze rows, quarantined ten, and passed 32 data tests and four unit tests. The compact graph was validated on two newer archives: recovery run `808920524269685` processed UTC hour `2026-12-21-20` (591,414,319 compressed bytes, 796,475 source events, 276,883 Bronze rows, 13 quarantined) in 341.5 seconds, and scheduled `PERIODIC` run `66629452852813` processed `2026-12-22-07` (612,254,292 compressed bytes, 832,395 source events, 298,329 Bronze rows, seven quarantined) in 310.9 seconds. In the scheduled run, ingestion took 86 seconds, the ten `dbt build` tasks 30–44 seconds each, cross-model validation 28 seconds, publication 10 seconds, and retention preview 5 seconds. The compact dbt phase used 365 seconds of cumulative task execution and 11 seconds of setup versus 795 seconds of execution and 55 seconds of setup for the earlier 23-task split DAG; the previous monolithic dbt task was 58 seconds. Replaying the published `2026-12-21-20` checksum after clearing only `published_checksum` (run `719754430760695`) reused the archive checkpoint in 20 seconds, rebuilt all models, and restored identical layer counts and event hash `-1127331546872`. That run's retention task timed out at the old 180-second limit after publication succeeded; the limit is now 300 seconds, and the next scheduled run completed retention preview in 5 seconds with no eligible hours.

The hourly ingest architecture was verified in dev on 2026-12-23 with three consecutive scheduled `PERIODIC` `:50` runs. Run `867822078824528` ingested `2026-12-23-12` (700,090,266 compressed bytes, 874,266 source rows, 322,452 Bronze rows, six quarantined, ledger duration 77.49 seconds) in 171.9 seconds; run `644816522115282` ingested `2026-12-23-13` (700,872,899 compressed bytes, 889,897 source rows, 336,507 Bronze rows, 11 quarantined, 76.62 seconds) in 164.4 seconds; run `115898723860213` ingested `2026-12-23-14` (680,257,771 compressed bytes, 886,130 source rows, 336,098 Bronze rows, 11 quarantined, 73.59 seconds) in 163.2 seconds. Each run reported the trigger-derived expected hour and actual hour, and each kept the gateway one-archive cap. The 16:15 UTC scheduled transform run `571321704440602` processed both pending hours `2026-12-23-12` and `2026-12-23-13` in one batch in 384.0 seconds; candidate validation reconciled 322,446 and 336,496 Silver/Gold events, publication recorded both hours, and dbt reported 32 data tests and five unit tests with 56 passed task-level checks across ten model builds, cross-model validation, and published-refresh views. Manual run `128945049977624` at 17:02 UTC processed `2026-12-23-14` in 357.3 seconds (336,087 reconciled events) and applied scoped seven-day retention. Dev now reports 11 published hours, 186 missing hours, four pending hours, zero failed hours, 190 backlog hours, 5.47% availability, 8,970,494 published source events, and latest published hour `2026-12-23T14:00Z`. The pending 404 case for `2026-12-22-07` in run `1116760057851457` validated with `process_required=false` and skipped every build, publication, and retention task until the archive appeared. The production Dashboard screenshot is from its 2026-12-15 capture: one published hour and seven missing hours (12.5%), with five hours of publication lag. Production still has one published hour. These are sampled observations, not complete hourly coverage. Benchmark and implementation evidence is in [`reports/benchmark.md`](reports/benchmark.md) and [`reports/implementation.md`](reports/implementation.md).

After the manual apply, scheduled validation continued without a quota error. Hourly ingest runs completed `2026-12-23-15` and `-17` through `-22`; the source's missing `2026-12-23-16` manifest returned 404 and remained pending with `attempts=1` and was never reported as ingested. Scheduled transform run `586425036233398` published hours `15` and `17` in one validated 18-task batch (387.1s), with retention preview finding no additional eligible aged hours. Scheduled transform run `708964258386732` at `00:15 UTC` on December 24 published hours `18`–`21` in one validated batch (1,268,021 reconciled events; 406.4s wall, 586s cumulative task execution, 31s setup). The `00:50 UTC` ingest run `507638372698746` completed hour `22` (310,607 Bronze rows, four quarantined, 155.8s), leaving it awaiting the next transform. At `2026-12-24T01:31Z` dev health reported 209 expected hours, 17 published, 186 missing, five pending, zero failed, one awaiting publication, 192 backlog, 8.13% availability, 14,181,539 published source events, latest published hour `2026-12-23T21:00Z`, and publication lag two hours.

Live scoped retention was validated in dev during run `128945049977624`. The retention task retired the five eligible `2026-12-15` hours (`07`, `08`, `09`, `10`, and `23`), deleted their 1,240,272 Bronze rows and source archive files, and marked `archive_path` null in the ledger while preserving checksum and row metadata. Per-hour Silver observations, Silver events, hourly Gold fingerprints, and the `2026-12-15` daily Gold aggregate were identical before and after cleanup; global Silver and Gold increased only because hour `2026-12-23-14` was published in the same run. Retention remains preview by default.

Free Edition's fair-usage policy warns that exceeding quota shuts compute down for the rest of the day. `system.billing.usage` shows dev job usage of 2.944–3.754 DBUs/day on December 17–20, with 21–24 runs/day and about 0.14–0.15 DBU per 34-second failed scheduled run; December 16's single full 27-task model run used 1.2218 DBUs. The hourly 24/day experiment produced 100 consecutive failed scheduled runs from December 17 13:50 UTC to December 21 16:50 UTC because `ALTER TABLE ... ADD COLUMNS IF NOT EXISTS` is invalid on the warehouse; ingestion now checks `spark.table(...).schema.fields` before running `ALTER TABLE ... ADD COLUMNS (next_attempt_at TIMESTAMP)`. After 16:50 UTC on December 21 there were no scheduled triggers in `system.billing.usage` or `system.access.audit` until a manual dev run succeeded at 08:53 UTC on December 22, consistent with a Free Edition compute shutdown. For December 22, `system.billing.usage` shows 3.6130 dev-job jobs SKU DBUs across the day, 4.6575 all-jobs DBUs, and 5.0774 warehouse DBUs; the compact run `66629452852813` used 0.8823 jobs SKU DBUs, while the 09:00–10:00 warehouse bucket (3.3305 DBUs) also contained other runs and ad-hoc queries and cannot be attributed to that run alone. At `2026-12-24T01:31Z`, delayed billing was visible through `usage_start_time` `2026-12-23T22:00Z` (about 3.5 hours of lag). December 23 dev jobs used 13.4586 jobs-SKU DBUs (ingest job 6.378081, transform job 7.080565), all jobs used 14.5476 DBUs (1.088930 unattributed jobs rows with empty metadata), and the SQL warehouse used 9.0290 DBUs; dev jobs plus warehouse totaled 22.487606 DBUs. Measured selected split runs: successful hourly ingest runs used 0.4597–0.6736 jobs DBUs (seven fully billed complete hours averaged 0.5923 DBU/hour, a linear ingest-only 24-hour extrapolation of 14.22 DBU/day; the hour-16 404 no-op still used 0.3957 DBU). The two clean two-hour transform cycles used 1.6576 and 1.5942 jobs DBUs plus 0.999463 and 0.999022 isolated SQL-warehouse DBUs; each warehouse hour contained 114 SQL queries entirely inside its transform run's window. Including paired ingest costs, those cycles used 3.972463 and 3.736922 all-SKU DBUs for two published hours each (1.8685–1.9862 DBU per published hour, linear 44.84–47.67 DBU/day). Across the four paired published hours the average was 1.9273 DBU/hour (46.26 DBU/day); component averages gave ingest 0.5923 + transform jobs 0.8130 + isolated warehouse 0.4996 = 1.9049 DBU/hour (45.72 DBU/day). Manual apply run `128945049977624` used 1.0455 jobs DBUs; its 17:00 warehouse bucket (1.488352 DBUs) included verification/ad-hoc SQL and is not attributed. Billing after 22:00 UTC for runs `567212021429441` (only 0.0033 DBU visible), `552610494063905`, `507638372698746`, and `708964258386732` was unavailable and is not claimed. These linear 24/day figures are extrapolations from short two-hour batches and do not include retries, source failures, or volume growth; the 24/day production cadence remains unapproved, dev runs the hourly ingest plus four-hour batched transform validation schedule, and production remains paused at one archive per day.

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

For a new workspace deployment, create the `github_activity` catalog with default storage, target schema, and managed `archives` volume. Deploy the jobs first, let the ingest job seed one finalized archive, then deploy the full bundle so Genie can resolve the curated tables. Keep production paused while validating. The dev jobs are `github_activity` (ingest, job `841207157706783`) and `github_activity_transform` (job `201524833587084`). To deploy to dev, replay/force-recheck an archive, or drain durable recovery work:

```sh
databricks bundle deploy -t dev -p DEFAULT
databricks jobs run-now --no-wait -p DEFAULT -o json --json '{"job_id":841207157706783,"job_parameters":{"hour":"YYYY-MM-DD-HH","force_recheck":"false"}}'
databricks jobs run-now --no-wait -p DEFAULT -o json --json '{"job_id":841207157706783,"job_parameters":{"hour":"YYYY-MM-DD-HH","force_recheck":"true"}}'
databricks jobs run-now --no-wait -p DEFAULT -o json --json '{"job_id":841207157706783,"job_parameters":{"recovery_mode":"recover"}}'
databricks jobs run-now --no-wait -p DEFAULT -o json --json '{"job_id":201524833587084,"job_parameters":{"retention_mode":"preview"}}'
databricks jobs get-run <run_id> -p DEFAULT -o json
```

The transform job processes every complete unpublished hour/checksum pair in one validated batch and is scheduled at `:15` every four hours; a manual run is gated the same way. Retention defaults to preview; set `retention_mode=apply` only after reviewing eligible hours and historical invariance. Never place OAuth tokens or local authentication caches in the repository. Olist catalogs, jobs, schedules, and data are outside this project and must remain untouched.
