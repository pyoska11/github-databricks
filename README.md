# GitHub Activity Lakehouse

[![CI](https://github.com/pyoska11/github-databricks/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/pyoska11/github-databricks/actions/workflows/ci.yml)

A bounded, UTC-aligned data engineering project for analyzing observed public GitHub activity from OpenDigger hourly archives. It supports repository activity analysis, publication coverage monitoring, and repeatable archive recovery on Databricks Free Edition.

> Star events are observed `WatchEvent` activity, not current repository star totals. Coverage is partial and sampled; missing hours mean unknown activity.

## Architecture

```mermaid
flowchart LR
    A[OpenDigger hourly archive] --> B[Ingest job :50 UTC<br/>One task: guard, download, validate]
    B --> C[Unity Catalog archive volume]
    B --> D[Bronze Delta and ingestion ledger]
    D --> E[Gated transform job :15 every 4h<br/>prepare_batch freezes candidate batch]
    E --> F{transform_gate}
    F -->|no work| X[Downstream excluded]
    F -->|work| G[One native dbt build<br/>10 models, 34 data tests, 5 unit tests]
    G --> H[Locked atomic publish<br/>candidate Silver + published checksum]
    H --> I[Live published views<br/>Silver/Gold]
    I --> J[AI/BI Dashboard]
    I --> K[Native Genie]
    D --> L[Separate daily maintenance job<br/>Retention preview / scoped apply]
```

## Stack and data model

- **Databricks Free Edition:** Lakeflow Jobs, serverless SQL warehouse, Unity Catalog managed volume and Delta tables.
- **Transform and quality:** dbt Core with `dbt-databricks`; Python 3.12, `requests`, pytest, Ruff, and uv.
- **Analytics:** native Databricks AI/BI Dashboard and Genie; no external LLM or dashboard service.
- **CI:** GitHub Actions runs locked dependency sync, lint, formatting, pytest, dbt parse/list, and dbt coverage/topology checks. Cloud deployment uses the local `DEFAULT` OAuth profile.

| Layer | Contents |
| --- | --- |
| Bronze | Complete compressed archives in the project volume; selected Watch, Fork, Pull Request, and Issues events in Delta; malformed records quarantined; one compact per-hour ledger. Missing hours are derived from a bounded UTC sequence and anti-join against the ledger. |
| Candidate | `dev_candidate`/`prod_candidate` schema receives one frozen `publication_scope` table with batch identity and batch-membership flag, plus cloned `silver_observations`. Candidate Silver/Gold build from that immutable scope; the dbt `on-run-start` macro checks the batch identity there so a stale repair cannot modify a newer candidate. |
| Silver | `dbt/models/silver/silver_observations.sql` (incremental, checksum-versioned observations) and `silver_events.sql` (canonical published events deduplicated by event ID from the earliest published archive). |
| Gold | `dbt/models/gold/` contains `dim_repository`, `fact_repo_activity_hourly`, `fact_repo_activity_daily`, `mart_event_type_hourly`, `mart_repo_trending`, `mart_pr_issue_activity`, `mart_data_coverage`, and `mart_pipeline_health`. |

The dbt project keeps medallion layers in `dbt/models/silver/` and `dbt/models/gold/` with split `schema.yml` files, shared sources in `dbt/models/sources.yml`, singular tests in `dbt/tests/`, and a candidate-scope batch assertion in `dbt/macros/assert_candidate_batch.sql`. It has **10 models, 34 data tests, and 5 dbt unit tests**. `scripts/check_dbt_coverage.py` verifies the model/test counts, medallion paths, and compact bundle topology.

Published views resolve visibility live from `publication_scope` (all rows with `published_checksum IS NOT NULL` in the ledger), so published analytics always show the last successfully published checksum even while a correction is running, failed, or completed but not yet published. There is no scheduled published-view refresh task. View definition changes are applied explicitly, and first-time bootstrap builds the base main-schema objects once; see [Bootstrap and explicit view migration](#bootstrap-and-explicit-view-migration).

The archive manifest, compressed byte count, SHA-256, gzip integrity, and event count are checked before Bronze publication. The ledger and archive hour make replays idempotent. The ingest job runs at most one archive per run and one concurrent run. In `scheduled` mode the trigger-derived hour gets priority; otherwise discovery checks due pending, failed, or stale ledger work, then uses a bounded expected-hour sequence from configured `start_hour` through the latest finalized hour and anti-joins against the ledger for the first never-attempted gap. `recover` mode skips scheduled-hour priority. No separate gap cursor is needed. A 404 or transient failure records a pending ledger row with exponential backoff instead of a completed archive; it is never reported as ingested. Normal replay of a published hour is an explicit no-op, while `force_recheck=true` re-downloads the source and records a correction only when the checksum changes. Publication lag, lookback, and the schedules are bundle variables; the benchmark-approved cap remains one archive per run.

## Lakeflow orchestration

The bundle defines **3 non-overlapping Lakeflow jobs with 6 native tasks total**, each with `max_concurrent_runs=1`. Bundle schedules default to `PAUSED`. Current workspace state: dev ingest/transform/maintenance are paused; prod ingest is hourly at `:50 UTC`, prod transform runs every four hours, and prod maintenance stays paused with preview as its default.

- **Ingest** (`841207157706783`, job name `GitHub Activity Ingest - dev`) runs on `0 50 * * * ?` UTC when unpaused. Its single task `ingest` combines the inline schedule guard, one-archive download/Bronze write, validation reconciliation, and ledger/checkpoint update. The guard pauses periodic schedules after three consecutive definitive failures while manual/repair runs bypass it. No separate `schedule_guard` or `bronze_validation` tasks remain.
- **Transform** (`201524833587084`, job name `GitHub Activity Transform - dev`) runs on `0 15 0,4,8,12,16,20 * * ?` UTC when unpaused. Its 4 native tasks are `prepare_batch → transform_gate → dbt_build → publish`:
  - `prepare_batch` runs under the `pipeline_lock` lease, snapshots every complete unpublished `(hour, checksum)` pair into one per-hour `transform_batch_items` lifecycle relation, clones main `silver_observations`, and writes one frozen candidate `publication_scope` table carrying both visible checksum and batch membership. Batch ID is stored in that scope; no header, owner, or candidate-items table is needed.
  - `transform_gate` is an if/else condition on `prepare_batch.values.has_work == "true"`; when false, `dbt_build` and `publish` are excluded.
  - `dbt_build` is one native dbt task running locked `dbt deps` then `dbt build --exclude package:elementary --vars ...`, preserving 10 models, 34 data tests, and 5 unit tests (49 business nodes); project ownership and Elementary package hooks run in the same invocation. `run_results.json` and task Output preserve per-model/per-test visibility. The dbt `on-run-start` macro asserts the candidate scope's batch ID equals the run batch.
  - `publish` runs under the same lock, verifies candidate batch identity, frozen scope, ledger stability, and candidate Silver/Gold reconciliation against the exact batch, merges only that batch's candidate Silver rows into main, and atomically MERGEs `published_checksum` in the ledger. A failed `dbt_build` blocks `publish`.
- **Maintenance** (`32333864834539`, job name `GitHub Activity Maintenance - dev`) runs on `0 30 2 * * ?` UTC when unpaused. Its single task `retention` defaults to `retention_mode=preview` with `max_retire_hours=200`. It acquires the pipeline lock, skips active/preparing/validated batch hours, retires only eligible complete published project hours older than seven days in order archive file → Bronze rows → ledger `archive_path=NULL`, and preserves checksum/row metadata.

A single-row Delta lease table `pipeline_lock` serializes ingest mutations, prepare freeze, publish commit, and retention apply. A failed or invalid candidate remains unpublished because main Silver events and published Gold read the last published checksum. Native Lakeflow repair of an old failed run can reuse its successful tasks, but the dbt candidate-scope assertion and publish check block stale repairs from modifying a newer candidate or publication.

The inspected OpenDigger payload omitted `payload.pull_request.merged` for all 6,869 closed PR events in the production sample. The project reports merge status as unknown and returns a null merged total when any relevant status is missing. It does not treat missing payload data as zero.

## Dashboard and Genie

- [Published production Dashboard](https://dbc-2b5c4769-7757.cloud.databricks.com/dashboardsv3/01f1f882fe41109bba25a125039a4198/published)
- [Published production Genie space](https://dbc-2b5c4769-7757.cloud.databricks.com/genie/rooms/01f1f88359a8135d9ed9a766d63ff85a)
- [Published dev Dashboard](https://dbc-2b5c4769-7757.cloud.databricks.com/dashboardsv3/01f1f88161c61dd1bcc5895180ce2ec7/published?o=3585137519370384)
- [Dev Genie space](https://dbc-2b5c4769-7757.cloud.databricks.com/genie/rooms/01f1f88161cd1642958f54bea04d8610?o=3585137519370384)

The Dashboard has Overview, Repository Analytics, Activity Trends, and Pipeline Monitoring pages. Overview includes seven KPI counters. Its curated datasets show partial UTC coverage, top repositories by observed stars and forks, daily/hourly activity, quality counts, and missing hours. Repository Analytics includes a repository selector and UTC date-range filter shared by its three rankings; both were tested against production data. Genie instructions define publication filters, comparable covered periods, and unavailable metrics. Representative questions include:

- Which repositories had the most observed star or fork events in published hours?
- What were observed event and PR/issue counts by UTC hour or day?
- How many archive hours are published, missing, pending, or failed?
- What merged PR total can be reported when merge status is missing?

The production Dashboard and Genie definitions remain intact on warehouse `956f28a1a104215e` (Dashboard `01f1f882fe41109bba25a125039a4198`, Genie `01f1f88359a8135d9ed9a766d63ff85a`). After production rollout, all **15 Dashboard datasets** succeeded and all **15 Genie SQL results** matched independent SQL. Production has 7 published hours of 318 expected (2.20%); 310 finalized hours have missing ingestion status, 0 are pending upstream, 0 failed, and 1 completed archive is awaiting the next transform publication. The latest published hour is `2026-12-28-10` UTC.

The Overview, Repository Analytics, and Pipeline Monitoring screenshots below are genuine captures from the published production Dashboard on 2026-12-28. The Activity Trends image is an earlier genuine production capture. The current snapshot has 7 published hours of 318 expected (2.20% coverage); 310 have missing ingestion status and 1 completed archive is awaiting publication. Coverage is partial and sampled.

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

The example asks Genie for the missing-hour count. Its answer is 310, matching the independently executed production SQL (evaluation case 9). A case-sensitive status comparison found during UI verification was corrected in the Genie instructions and trusted example SQL. Repository star-event rankings are observed events in published archive hours, not current repository star totals.

![Native Genie answer reporting the observed missing archive-hour count](docs/screenshots/genie-example.png)

### Lakeflow orchestration

Production now uses the compact gated pipeline. The latest scheduled ingest run `599443996442848` successfully processed one archive (`2026-12-15-13`, 264,930 Bronze rows, 15 quarantined); its completed archive is awaiting the next scheduled transform. The successful transform screenshot shows run `658692550449924`, which published the five-hour bounded pilot and passed all four Lakeflow tasks. Its dbt build and Elementary hooks passed **52/52**.

![Production Lakeflow transform job with four-task gated dbt graph](docs/screenshots/lakeflow-job.png)

![Successful production compact Lakeflow run showing all four tasks succeeded](docs/screenshots/successful-pipeline-run.png)

The earlier controlled failure and native repair remain recorded in the implementation report; the UI capture is available here:

![Native Lakeflow repair run with successful repaired tasks](docs/screenshots/lakeflow-repair-run.png)

The native dbt task Output retains model and test names, timings, skips, and the final totals. These are historical captures from the earlier 50-result build: the successful build passed 50/50, and the controlled uniqueness-test failure reported `PASS=12, ERROR=1, SKIP=37`. The latest post-migration native build passed 52/52, as recorded below; the earlier Lakeflow repair reran the failed dbt task and publication successfully.

![Native dbt task Output with all models and tests passing](docs/screenshots/dbt-output-success.png)

![Native dbt task Output showing a failed uniqueness test and skipped dependents](docs/screenshots/dbt-output-failure.png)

### Elementary OSS observability

The branch integrates the pinned OSS dbt package `elementary-data/elementary==0.26.1` with `dbt-core==1.11.11` and `dbt-databricks==1.13.1`. The package supplies its standard metadata models and run hooks; the existing candidate ownership hook remains in place. Elementary metadata uses a separate schema derived from the dbt candidate schema (`dev_candidate_elementary` in dev). The recurring business build excludes `package:elementary`; all 10 business models, 34 data tests, and 5 unit tests remain selected. For on-demand bootstrap, use the `github_activity` profile's `dev_candidate`/`prod_candidate` output so package tables land in the actual candidate Elementary schema:

```sh
dbt deps --project-dir dbt --profiles-dir <profiles-dir>
dbt run --project-dir dbt --profiles-dir <profiles-dir> --target dev_candidate \
  --select package:elementary --vars '{"source_schema":"dev"}'
```

For production, use `--target prod_candidate` and `source_schema=prod`. The dev command above creates or updates `github_activity.dev_candidate_elementary`; it does not bootstrap the main `dev_elementary` schema by mistake.

Generate the same stock Elementary UI on demand with Elementary CLI 0.26.2 on Python 3.12. Copy `dbt/profiles.yml.example` to a local profiles directory, set `DATABRICKS_HOST` and `DATABRICKS_CONFIG_PROFILE=DEFAULT`, then use the target-specific Elementary profile and project target. The example profile now points dev reports to `dev_candidate_elementary` and prod reports to `prod_candidate_elementary`:

```sh
# Latest dev invocation
uv run --python 3.12 --with 'elementary-data[dbt1-databricks]==0.26.2' \
  edr report --profiles-dir <profiles-dir> --profile-target dev \
  --project-profile-target dev_candidate --env dev --select last_invocation \
  --disable-samples true --file-path /tmp/elementary-dev-latest.html --open-browser false

# Latest prod invocation
uv run --python 3.12 --with 'elementary-data[dbt1-databricks]==0.26.2' \
  edr report --profiles-dir <profiles-dir> --profile-target prod \
  --project-profile-target prod_candidate --env prod --select last_invocation \
  --disable-samples true --file-path /tmp/elementary-prod-latest.html --open-browser false
```

Open the generated HTML file in an authenticated local browser. To inspect a particular dbt invocation, replace `last_invocation` with `invocation_id:<id>`. The report is local HTML, not a hosted Databricks app; notebook `displayHTML` rendered a blank iframe in the POC. Passing and controlled-failure report captures are [elementary-success.png](docs/screenshots/elementary-success.png) and [elementary-failure.png](docs/screenshots/elementary-failure.png).

## Measured results and limitations

- **Compact successful run** `15082858367983` (2026-12-24, hour `2026-12-23-23` plus `-22`) completed in **227.475s wall** with 4 tasks and cumulative task setup **6s**, execution **218s**. `prepare_batch` 58.6s wall (setup 2s, exec 56s); `transform_gate` 0.9s; `dbt_build` 71.2s wall (setup 1s, exec 70s; dbt phase 38.88s) with **PASS=50 WARN=0 ERROR=0 SKIP=0 TOTAL=50** (10 models, 34 data tests, 5 unit tests); `publish` 95.3s wall (setup 3s, exec 92s), reconciled 310,603 + 300,787 events and published hours `2026-12-23-22` and `-23`. Warehouse query history inside the dbt task window shows 87 warehouse queries (all dbt) with 81.463s summed execution and 99.439s summed total duration.
- **Post-migration compact run** `809419935633540` (2026-12-28, hour `2026-12-28-05`) completed in **243.126s wall** across four successful tasks. Native `dbt deps` installed Elementary 0.26.1 and dbt-utils 1.4.2; dbt passed **52/52** (10 models, 34 data tests, 5 unit tests, 3 hooks), with a 91.12s dbt phase. Publish reconciled 289,661 events. The follow-up billing query returned no row for this run's IDs, so DBU attribution is unavailable.
- **Post-migration failure and native repair**: run `788803558237666` failed the injected `unique_silver_observations` test (`PASS=14, ERROR=1, SKIP=37, TOTAL=52`) and skipped publication. Native repair `741903139190404` reran only `dbt_build` and `publish`, passed **52/52**, and published the corrected `2026-12-22-11` archive after reconciling 307,476 Silver/Gold events.
- **Controlled failure and repair**: run `1043892686590887` on hour `2026-12-24-00` injected `validation_fixture=fail`; `dbt_build` task `679813076015348` failed on `Failure in test unique_silver_observations` with `PASS=12 ERROR=1 SKIP=37 TOTAL=50`, and `publish` was skipped. Native repair `581667025031661` reran only `dbt_build` `694117014414355` (exec 73s, setup 2s; dbt phase 36.32s, **PASS=50/50**) and `publish` `281932843563976` (exec 41s, setup 2s; reconciled 298,182 events, published hour `2026-12-24-00`, `remaining_pending_hours=0`); `prepare_batch` and `transform_gate` were reused, not rerun.
- **Stale repair isolation**: failed run `165941043211533` (old batch `batch-165941043211533`) was repaired after newer batch `batch-15082858367983` superseded it. Repair `598096153044333` reran only `dbt_build` `789214321953531` (+ skipped `publish`), which failed in the dbt ownership hook with `Candidate schema does not belong to batch batch-165941043211533`; it did not touch the newer candidate.
- **Correction visibility**: a controlled ledger-state integration test toggled hour `2026-12-23-22` through running, failed, and completed-new-checksum correction states. In all states `publication_scope` and `mart_data_coverage` kept the old published checksum, and Silver events/observations/hourly Gold stayed at 310,603 rows with identical fingerprint (`-4743109848023366355`). The ledger was restored exactly and baseline equality re-verified.
- **Overlap and locking**: scheduled ingest run `707265502034855` started at 02:50:05 UTC while compact transform `15082858367983` was running and completed hour `2026-12-24-00` at 02:51:50. The transform publish still published only its validated frozen hours `22/23`; `pipeline_lock` was free after all runs and candidate ownership stayed explicit.
- **Maintenance preview**: run `412610292336161`, task `452605867948603` succeeded (14.4s wall, setup 3s, exec 10s) with `{"mode":"preview","max_retire_hours":200,"eligible_hours":[],"eligible_bronze_rows":0,"retired_hours":[],"skipped_hours":[]}`. Local retention tests cover preview/apply, active-batch exclusion, exact archive deletion, and resumability.
- **Dev state** after run `809419935633540`: 116 published of 311 expected hours (37.30%), 190 missing, 5 pending, 0 failed, 0 awaiting publication; latest published hour `2026-12-28-05` UTC, 33,009,895 observed events, 1,102 quarantined events in published coverage. The five old pending hours are upstream source 404s.
- **Production state** after the five-hour pilot backfill: 7 published of 318 expected hours, 311 missing, 0 pending, 0 failed, 0 awaiting publication; latest published hour `2026-12-28-10` UTC. The five historical archives were ingested sequentially one per run and published in one transform batch.
- The bounded dev soak completed with **89/89 scheduled ingest** and **25/25 scheduled transform** successes. Both dev schedules were then paused before the metadata migration and post-migration verification. No higher cadence was enabled; the one-archive-per-run cap remains in force.
- Later scheduled ticks and transform details from the completed soak are retained in the implementation report; these are historical pilot measurements and do not establish production quota headroom.
- After that scheduled transform completed, the real dbt project was run against a shallow-cloned snapshot in a separate schema. The passing build selected all 10 business models, 34 data tests, and 5 unit tests and recorded 52/52 PASS including hooks. A controlled failure recorded `PASS=14 ERROR=1 SKIP=37 TOTAL=52`; Elementary still recorded the invocation. Rebuilding the same snapshot repaired it to 52/52 PASS. These runs never published from the isolated schema.
- At 8 threads, the isolated integrated build took 85.97s; Elementary's end hook took 7.44s. The same 8-hour batch's pre-integration Lakeflow dbt task took 52.49s. This cross-environment comparison does not attribute the entire 33.48s difference to Elementary; query-history and billing attribution are pending. The active soak job was not redeployed.

### Benchmark comparison

| Path | Tasks | Wall | Cumulative task setup / execution | Jobs SKU DBU | Warehouse DBU | Notes |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 18-task split transform `586425036233398` | 18 (2 hours) | 387.1s | 36s / 566s | 1.5942 | 0.999022 | 114 warehouse queries, 102.8s query duration |
| Compact transform `15082858367983` | 4 (2 hours) | 227.5s | 6s / 218s | **1.082039** | Not attributable per run | 87 warehouse queries, 81.463s summed execution / 99.439s summed total |

All compute stayed within the existing Free Edition setup; no paid resources were enabled and no quota error occurred. Billing has no rows attributable to the Dec 28 prod run IDs, so no production DBU figure is claimed. The five-hour backfill pilot is complete; further historical backfill remains bounded and should stop on any quota pressure. Dev schedules remain paused; production ingest and transform are active at the configured cadence; production maintenance remains paused/preview-only.

Production metadata was left untouched: job `148392017391427` remains `PAUSED` on its original deployment, the Olist catalog `olist_project` (68 tables) and job `60397381576699` remain present, and all writes stayed scoped to `github_activity` project paths and jobs.

## Reproduce locally

Requirements: Python 3.12, uv 0.10.6, Databricks CLI 1.31.0 or later, the existing `DEFAULT` OAuth profile, and warehouse `956f28a1a104215e`.

```sh
uv sync --locked --group dbt
uv run --no-sync dbt deps --project-dir dbt
uv run --no-sync ruff check src notebooks tests scripts
uv run --no-sync ruff format --check src notebooks tests scripts
uv run --no-sync pytest
mkdir -p /tmp/dbt-profile && cp dbt/profiles.yml.example /tmp/dbt-profile/profiles.yml
DATABRICKS_HOST=example.cloud.databricks.com uv run --no-sync dbt parse --project-dir dbt --profiles-dir /tmp/dbt-profile
DATABRICKS_HOST=example.cloud.databricks.com uv run --no-sync dbt ls --project-dir dbt --profiles-dir /tmp/dbt-profile --resource-type model --output path
uv run --no-sync python scripts/check_dbt_coverage.py
databricks bundle validate -t dev -p DEFAULT
databricks bundle validate -t prod -p DEFAULT
```

### Bootstrap and explicit view migration

For a new workspace, create the `github_activity` catalog with default storage, target schema, and managed `archives` volume. Deploy the jobs first, let the ingest job seed one finalized archive (which initializes the ledger, Bronze, `publication_scope`, and lock table), then create the main-schema base objects and published views once from the dbt project using the main target schema, for example:

```sh
uv run --no-sync dbt run --project-dir dbt --profiles-dir <profile-dir> --target dev \
  --exclude package:elementary \
  --vars '{"coverage_start":"2026-12-15-07","archive_publication_lag_minutes":60,"source_schema":"dev","published_bootstrap":true}'
```

This creates main `silver_observations` from only checksummed published hours and creates the Silver/Gold views. The `published_bootstrap=true` branch reads the main published `publication_scope` view and does not require a batch-items compatibility relation. The candidate transform task runs `dbt deps` followed by one `dbt build --exclude package:elementary`; package hooks still record results. `publish` is the only workflow step that writes main `silver_observations` and ledger publication state. This bootstrap SQL compiled and the consolidated path passed an isolated real-data build, but a clean main-schema Lakeflow bootstrap has not yet run: the current dev soak uses the previous deployment and was deliberately not redeployed. For later view-definition-only migrations on an existing schema, skip rebuilding the incremental observations table:

```sh
uv run --no-sync dbt run --project-dir dbt --profiles-dir <profile-dir> --target dev \
  --exclude silver_observations \
  --vars '{"coverage_start":"2026-12-15-07","archive_publication_lag_minutes":60,"source_schema":"dev"}'
```

Use a prod profile/target with `schema: prod` and `source_schema: prod` for production. Preserve Dashboard/Genie interfaces during deploy. Bundle defaults stay paused; production cadence is activated only after the dev acceptance and a successful real prod ingest/transform/publish. Keep maintenance preview-only.

### Operations

The dev jobs are `github_activity` (ingest `841207157706783`), `github_activity_transform` (`201524833587084`), and `github_activity_maintenance` (`32333864834539`). Run one-off operations only after reviewing cost/quota state:

```sh
databricks bundle deploy -t dev -p DEFAULT
databricks jobs run-now --no-wait -p DEFAULT -o json --json '{"job_id":841207157706783,"job_parameters":{"hour":"YYYY-MM-DD-HH","force_recheck":"false"}}'
databricks jobs run-now --no-wait -p DEFAULT -o json --json '{"job_id":841207157706783,"job_parameters":{"recovery_mode":"recover"}}'
databricks jobs run-now --no-wait -p DEFAULT -o json --json '{"job_id":201524833587084,"job_parameters":{"validation_fixture":""}}'
databricks jobs run-now --no-wait -p DEFAULT -o json --json '{"job_id":32333864834539,"job_parameters":{"retention_mode":"preview","max_retire_hours":"200"}}'
databricks jobs get-run <run_id> -p DEFAULT -o json
```

The transform job processes every complete unpublished hour/checksum pair in one frozen batch and is gated the same way manually or on schedule. Retention defaults to preview; use `retention_mode=apply` only after reviewing eligible hours and historical invariance. Never place OAuth tokens or local authentication caches in the repository. Olist catalogs, jobs, schedules, and data are outside this project and must remain untouched.
