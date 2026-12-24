# Pipeline metadata inventory and reduction

Updated for PR #1 review comment `8040139193`. This report distinguishes the actual live dev schema (still running deployment version 31) from the reduced code design. No live metadata relation was migrated or dropped because the bounded soak is active; the new code has not been deployed.

## Before and target relation counts

An actual `github_activity.information_schema.columns` inspection of the deployed dev resources found **8 project-owned physical control tables**, plus two views. Elementary's 30 standard package models live separately and are excluded from these custom-control counts.

| Live object (before) | Columns | Current use / readers | Writer | New code design |
| --- | ---: | --- | --- | --- |
| `dev.ingestion_ledger` | 22 | Ingest discovery/retry, prepare/publish, retention, Silver/coverage, dashboard-facing views | ingest and publish | Keep compact checkpoint at 19 columns; remove `url`, `error_message`, `started_at`. URL is derived; task output carries error detail; duration and update/completion timestamps cover timing needs. Transitional insert code still supports legacy `url NOT NULL`. |
| `dev.ingestion_gap_state` | 3 | Durable cursor for never-attempted historical gaps | old ingest cursor functions | Remove. Build a bounded UTC hour sequence and anti-join to ledger; scheduled hour and due retry/recovery remain higher priority. |
| `dev.transform_batches` | 8 | Batch lifecycle, previously joined by prepare/publish/retention | prepare/publish | Remove from new initialization and reads. Store lifecycle per hour in `transform_batch_items`, and derive batch state from its rows. |
| `dev.transform_batch_items` | 8 | Frozen batch membership and lifecycle; prepare/publish/retention | prepare/publish | Keep one 5-column relation: `batch_id, source_hour, checksum, status, created_at`. Legacy columns are read only for an in-place additive migration; no old relation is dropped. |
| `dev.pipeline_lock` | 4 | Cross-job serialization for ingest/prepare/publish/retention | lock helper | Keep minimal lease. Separate Lakeflow jobs each have `max_concurrent_runs=1`, which does not serialize across jobs; dropping this fence permits overlapping ledger/candidate/publication writes. |
| `dev_candidate.batch_items` | 2 | Frozen current batch membership consumed by dbt/tests | prepare | Remove as a separate physical snapshot. Membership is represented by `is_batch_item=true` rows in candidate `publication_scope`. |
| `dev_candidate.candidate_owner` | 4 | dbt start hook and publish stale-repair validation | prepare | Remove as a separate physical snapshot. The `batch_id` stored on every frozen scope row is the ownership fence; dbt macro and publisher check it. |
| `dev_candidate.publication_scope` | 3 | Frozen published visibility plus proposed batch rows | prepare | Replace with one 5-column frozen relation: `batch_id, source, source_hour, published_checksum, is_batch_item`. |
| `dev.publication_scope` view | 3 | Published Silver/Gold scope | initializer (definition only) | Keep as a live view over `published_checksum`; no recurring replacement. |
| `dev.batch_items` view | 2 | No production SQL consumer found | old initializer | Do not create on clean initialization. dbt's logical `batch_items` source aliases the same candidate `publication_scope` relation. |

The intended steady-state custom physical metadata layout is **4 tables instead of 8**: compact ledger, per-hour batch lifecycle, shared lease, and frozen candidate scope. This is a design/count comparison, not a claim that the deployed workspace has already been reduced. After a safe migration the views are the one published scope view; no permanent main-schema empty batch-items placeholder is needed.

## Code changes and safety behavior

- Removed `gap_cursor`, `next_gap_cursor`, and `advance_gap_cursor`; historical discovery generates only the configured bounded hour range and `LEFT ANTI JOIN`s the ledger. Direct benchmark results on the existing warehouse: project window returned in **1.655s client wall**; synthetic 100,000-hour range returned in **1.993s client wall**. These are client wall observations, not warehouse execution time or DBU.
- Removed new creation/reads/writes of `transform_batches`; removed candidate `candidate_owner` and `batch_items` writes. `transform_batch_items` now stores batch identity and lifecycle on each hour. `ensure_batch_state()` performs only additive compatibility migration and carries old statuses forward; it does not drop legacy objects.
- Candidate ownership and membership are frozen together in candidate `publication_scope`. Published rows and proposed rows are distinguished by `is_batch_item`. The source is frozen before dbt starts, so later ledger arrivals cannot change the run's selection. The main published scope remains a projection of ledger publication state, so failed corrections remain hidden.
- Retained `pipeline_lock` because ingestion, preparation, publication, and retention are independent jobs writing shared state. It protects candidate replacement and ledger publication against overlaps. Lease durations are bounded above their respective task timeouts: prepare/publish 1,800s and retention 900s; ingest's existing lease is 1,500s for a 1,200s task.
- `dbt deps` now runs in the same native dbt task before the single business build, so an ignored `dbt/dbt_packages` directory is not required in a clean deployment. No task or job was added.
- Main-schema bootstrap has a deliberate `published_bootstrap=true` path that reads only published scope, avoiding a missing batch-items relation. Candidate schema initialization remains in `prepare_batch`. Compiled bootstrap SQL and isolated real-data business runs passed, but clean main-schema Lakeflow bootstrap has **not** been executed: deploying into the active soak would violate the review's preserve-soak requirement.

## Evidence boundary and migration plan

Local validation passed Ruff lint/format, 64 pytest cases, coverage/topology, dbt deps/parse, and dev/prod bundle validation. The consolidated dbt code also passed a stable isolated real-data snapshot: **52/52** results (10 business models, 34 data tests, 5 unit tests, 3 hooks). Isolated migration SQL was exercised against old-format batch tables and preserved published/failed/validated states. The successful command did not publish business data.

The deployed jobs are still version 31 and remain in an active dev soak. Latest observed ingest run `549247399675260` succeeded in 159.005s; transform `385520637157381` succeeded in 242.619s. Therefore no claim is made for a clean native Lakeflow run of the new code, post-change Lakeflow benchmark, live Dashboard/Genie regression, or completed soak. Production and Olist remain untouched.

After the soak, a separately reviewed migration must: (1) snapshot the legacy metadata relations and verify rollback access; (2) check workspace/job/dbt readers; (3) deploy the code to dev; (4) run clean bootstrap, replay, correction/failure/repair, overlap, retention preview/apply and isolated analytics comparison; (5) verify no legacy readers; then only (6) remove obsolete dev relations. This PR does not perform those drops.
