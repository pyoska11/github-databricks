# Pipeline metadata inventory and simplification proposal

This is the pre-migration inventory requested in PR #1. It describes the current dev design from the notebook, dbt, and dashboard readers. The proposal keeps the compact 3-job/6-task workflow and makes no live-data deletion. Any future physical cleanup needs a reader check, snapshot/equivalence evidence, and a separate rollback-ready migration.

## Current metadata objects

| Object | Purpose | Readers | Writers | Decision |
| --- | --- | --- | --- | --- |
| `dev.ingestion_ledger` | Durable source-hour status, retries, checksum, Bronze counts, published checksum, timestamps, and coverage state. | `ingest.py` discovery/validation/coverage; `prepare_batch.py`; `publish.py`; `retain.py`; dbt coverage and Silver source models; dashboard/Genie-facing published views. | `src/github_activity/ingest.py`; `notebooks/publish.py`. | **KEEP.** It is the source of truth for retries, gaps, corrections, and visibility. No other object carries enough information to replace it safely. |
| `dev.ingestion_gap_state` | One durable cursor for bounded discovery of never-attempted hours outside the recent lookback. | `gap_cursor`, `advance_gap_cursor`, and gap recovery in `src/github_activity/ingest.py`. | `advance_gap_cursor` in `src/github_activity/ingest.py`. | **KEEP for now.** Removing it would restart a scan from `start_hour` and repeatedly read a growing ledger. A future replacement needs measured scan cost and a cursor-resume test. |
| `dev.transform_batches` | Batch header and lifecycle (`preparing`, `validated`, `published`, `failed`). | `prepare_batch.py`, `publish.py`, and retention's active-batch exclusion. | `prepare_batch.py`, `publish.py`. | **KEEP.** One small header represents run-level lifecycle; no consumer-free duplicate has been established. |
| `dev.transform_batch_items` | Frozen durable `(batch, source_hour, checksum)` members plus per-hour validation/publication state. | `prepare_batch.py`, `publish.py`, `retain.py`; candidate preparation and dbt cross-model tests. | `prepare_batch.py`, `publish.py`. | **KEEP.** Row grain is required for checksum-scoped validation, atomic publication, repair, and retention safety. Do not replace with an opaque header payload. |
| `dev.pipeline_lock` | Cross-job lease serializing shared ledger, candidate, publish, and retention writes. | `src/github_activity/lock.py` and lock assertions in ingest, prepare, publish, retain. | `src/github_activity/lock.py`. | **KEEP.** `max_concurrent_runs=1` applies per job and cannot serialize the three jobs against one another. |
| `dev.publication_scope` view | Published checksum projection over the durable ledger; keeps the previously published version visible during correction attempts. | Published Silver/Gold views and analytics consumers. | Created by `initialize()` in `src/github_activity/ingest.py`. | **KEEP; stop replacing it on every initialization.** Define once with `CREATE VIEW IF NOT EXISTS`; no published visibility behavior changes. |
| `dev.batch_items` empty view | Empty compatibility placeholder in the published schema. | No production SQL consumer found. dbt's `publication.batch_items` source resolves in `dev_candidate`, where `prepare_batch.py` writes a table. | Recreated as an empty view by `initialize()` in `src/github_activity/ingest.py`. | **STOP RECREATING; retain any existing object.** Remove it from new initialization only after tests prove the candidate table remains the dbt source. Do not drop the live view in this change. |
| `dev_candidate.candidate_owner` | One-row batch/run fence checked by the dbt `on-run-start` macro and publication code. | `dbt/macros/assert_candidate_batch.sql`, `publish.py`. | `prepare_batch.py`. | **KEEP.** It blocks stale repairs from writing into the fixed candidate schema. It duplicates the batch identity deliberately at the candidate boundary. |
| `dev_candidate.batch_items` | Frozen dbt input membership for one prepared batch. | `silver_observations` and candidate-scope tests. | `prepare_batch.py`. | **KEEP.** It prevents later ledger changes or ingests from changing the current build's input set. |
| `dev_candidate.publication_scope` | Frozen published visibility plus this candidate's proposed checksum rows. | `silver_events`, coverage models, and cross-model tests. | `prepare_batch.py`. | **KEEP.** It isolates candidate computation from concurrent ingestion and exposes corrections only after publication. |

The candidate tables are snapshots of durable state, not independent sources of truth. They are rewritten under the shared lease before each dbt build and fenced by `candidate_owner`. They remain necessary while candidate computation and published visibility have different scopes.

## Small reversible implementation

1. Add the pinned Elementary package and its standard result hook in `dbt/`, with its metadata models directed to a separate `dev_candidate_elementary` namespace derived from the candidate target schema.
2. Bootstrap only Elementary package models on demand. Exclude `package:elementary` from the recurring business `dbt build`; keep all 10 business models, 34 data tests, and 5 unit tests selected and preserve the current task dependency into `publish`.
3. Change `initialize()` to create `publication_scope` only when absent, and stop creating/replacing the unused empty `batch_items` placeholder. Keep all existing objects and data in place. Reverting the code restores the former initialization behavior; no data migration or drop is needed.
4. Keep `ingestion_gap_state`, batch header/items, lock, and candidate snapshots until a separately tested equivalence proves they can be consolidated without extra scans or weaker fencing.

## Proposed job and file shape

```text
Ingest (one archive/run)
  └─ ingest: ledger + Bronze + bounded recovery

Transform (existing four tasks)
  ├─ prepare_batch: frozen candidate inputs + ownership fence
  ├─ transform_gate: skip empty batches
  ├─ dbt_build: business dbt build + Elementary on-run-end result capture
  └─ publish: validate and atomically expose the batch

Maintenance (existing one task)
  └─ retention: preview by default; serialized apply when explicitly requested
```

No new recurring task, job, warehouse, catalog, or reporting service is proposed. Repository changes stay in `dbt/packages.yml`, `dbt/package-lock.yml`, `dbt/dbt_project.yml`, `resources/job.yml`, focused tests, documentation, and the existing ingestion initializer. HTML reports remain on demand.

## Isolated validation and rollback boundary

While the authorized dev soak is active, validation must use a separate schema and must not deploy or overwrite the active `dev_candidate` schema. Clone only the specific frozen candidate input relations into the isolated target; build output and Elementary metadata stay there. Do not publish. Remove only isolated schemas after recording results. Production and Olist are outside this change.

Rollback before any future production use: revert the code/config commit and redeploy the previous dev bundle after the soak. Existing Elementary metadata tables may remain in the dev-only namespace; no business tables or ledger rows are dropped. Production deployment remains out of scope and paused.
