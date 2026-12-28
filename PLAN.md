# GitHub Activity Intelligence Lakehouse — Implementation Plan

## 1. Goal and constraints
Build an end-to-end, periodically refreshed GitHub public activity analytics project on Databricks Free Edition, with native Genie for natural-language analytics. The coding agent owns implementation, deployment, monitoring, debugging and verification. Do not require the user to inspect the Databricks UI unless an essential capability cannot be accessed via API.

- Use existing OAuth profile `DEFAULT` and existing serverless SQL warehouse `956f28a1a104215e`; verify both before use.
- Workspace: `https://dbc-2b5c4769-7757.cloud.databricks.com`.
- Preserve all existing Olist catalogs, jobs, schedules and data. Never modify or delete them.
- Use a new catalog `github_activity`, separate dev/prod schemas and unique bundle deployment paths. Default to dev; do not enable production schedules until acceptance gates pass.
- Free Edition only; no paid services, external paid LLMs, local Spark, Docker, Airflow, custom agent framework or continuously running compute.
- Prefer maintained packages and native capabilities over custom implementations: Databricks CLI/SDK, requests with urllib3 retry, PySpark, dbt-databricks, pytest, uv. Check compatibility and pin dependencies. Never expose tokens or commit credentials.
- Read this entire plan and existing repository before changing code. If starting from a reference repository, preserve its license/attribution and reuse only relevant generic components.

## 2. Phase 0 — Capability checks and benchmark (mandatory first)
- [x] Verify `databricks auth profiles`, `current-user me`, `jobs list`, `warehouses list`, `catalogs list`, CLI version and Python/uv versions.
- [x] Verify SQL execution with SELECT 1 (valid statement wait timeout, poll if pending), serverless notebook/job execution, Unity Catalog table/volume writes, bundle validation/deployment and Genie API availability. Use isolated project resources only.
- [x] Inspect current official Free Edition limitations and available SDK/CLI commands. Do not assume outbound domains, Genie APIs, dbt task types or unattended authentication are supported.
- [x] Validate OpenDigger archive and manifest URLs against upstream documentation. Candidate test file: `https://gharchive.open-digger.net/2026-12-14-12.json.gz` (observed ~473 MiB compressed on user's Mac; not a completed download). Test a recent finalized hour too. Verify manifest format, checksum and publication delay where available.
- [x] Test direct outbound download from serverless using bounded connect/read timeouts. Stream to an isolated Unity Catalog volume using supported APIs; never load the whole file into driver memory. Validate gzip integrity and checksum if published. Record HTTP status, bytes, duration, and failures.
- [x] If outbound blocked, test a bounded local download/upload for benchmark only. For unattended ingestion, evaluate GitHub Actions with supported secure authentication and available free quota; do not copy personal OAuth caches into CI or assume PAT/service principals are available. If no viable unattended route, stop and report blocker before building production ingestion.
- [x] Process one complete hourly file through minimal Bronze → Silver → Gold and quality checks. Measure download, upload (if applicable), compute startup, parsing, writes, dbt build, tests and total wall time separately. Record event counts by type, compressed/uncompressed bytes where measurable, Delta storage size and observed quota errors. Distinguish wall time from billable/actual compute metrics; mark unavailable metrics explicitly.
- [x] Verify replay of the same hour creates no duplicate logical events or inflated metrics. Run a second distinct hour if quota permits; no unbounded retries.
- [x] Write `reports/benchmark.md` with real measurements, commands, run IDs, evidence and a recommended sustainable cadence. Never fabricate quota or performance numbers.

Phase 0 evidence is tracked in [reports/benchmark.md](reports/benchmark.md). The direct serverless download succeeded, so the conditional local staging and GitHub Actions fallback were unnecessary. The replay passed with matching warehouse fingerprints. The distinct finalized hour passed in Lakeflow run `133808992351158`. The initial pilot is one archive per day and one per run. Higher cadence requires observed quota headroom.

### Scale gate
Start with 1 hour, then 4, 6, 12 and 24 hourly files per day only if prior stages are stable and quota permits. At ~473 MiB/hour, 24 hours is ~11.1 GiB compressed; this is an extrapolation from one file, not a guaranteed daily size. A job every 6 hours must process all six missing hours for full coverage; four sampled hours/day is not full coverage. Prefer bounded catch-up of contiguous hours, with explicit coverage and lag. Do not promise full coverage until verified. Stop scaling on quota errors or repeated failures; preserve checkpoints and resume after recovery. No large historical backfill before benchmark approval.

## 3. Target architecture
OpenDigger hourly archives → bounded ingestion → Unity Catalog volume / Bronze Delta → dbt Silver → dbt Gold → Databricks AI/BI dashboard + native Genie.

Lakeflow Jobs orchestrates ingestion, transformations, tests and publication. Databricks Declarative Automation Bundles (Asset Bundles) deploy resources. CLI/SDK provide operational monitoring. GH Archive may be used as a separately labeled comparison/fallback only after evaluating coverage and compatibility; never silently substitute incomplete data. GitHub REST API enrichment is optional and rate-limited, not the primary event feed.

## 4. Repository layout (adapt existing structure rather than duplicating it)
```
PLAN.md
AGENTS.md
README.md
pyproject.toml
uv.lock
databricks.yml
resources/                  # jobs, dashboard and supported deployment resources
src/github_activity/       # source client, ingestion, checkpoint logic
notebooks/                  # thin serverless entrypoints if required
dbt/                       # models, sources, tests, macros, profiles template
scripts/                    # thin operational CLI only where native tools insufficient
tests/
reports/
docs/
.github/workflows/          # CI, optional authenticated ingestion/deployment
```
Keep configuration centralized; use bundle variables and environment-specific targets. Do not hardcode secrets. Avoid unnecessary wrappers around SDK/CLI.

Implementation and acceptance evidence is tracked in [reports/implementation.md](reports/implementation.md).

## 5. Phase 1 — Ingestion and Bronze
- [x] Define UTC hourly partitions and durable ingestion ledger: source, hour, URL, checksum/version, status, attempts, bytes, row count, timestamps, error category and run ID.
- [x] Discover finalized missing hours with bounded lookback and max hours per run; also recover durable pending/failed/stale-running ledger hours outside the recent lookback. Handle gaps, late publication, 404, 429, 5xx and network failures distinctly. Use exponential backoff with jitter and respect Retry-After; cap retries and total runtime.
- [x] Download streaming/chunked with integrity validation; avoid partial files being marked complete. Use supported volume/file APIs, no unsafe driver collection. Retain source metadata and raw payload for retained event types. Document whether raw archive or all event types are retained; do not label filtered Bronze as complete raw coverage.
- [x] Use explicit minimal schema and preserve unknown fields where appropriate. Quarantine malformed records with reason; avoid silently dropping them.
- [x] Ensure idempotent writes by stable event ID and/or deterministic source-hour replacement with safe recovery. Handle crash between data commit and ledger update. Prevent overlapping ingestion runs.
- [x] Initial focus: WatchEvent (star activity), ForkEvent, PullRequestEvent, IssuesEvent; optionally PushEvent only if benchmark supports it. Keep coverage/count metadata for all observed types when feasible.
- [x] Retention: propose 7 days for raw archives/Bronze, longer for compact Silver/Gold; implement explicit project-scoped cleanup only after validation. Do not use aggressive VACUUM or delete unrelated data.

## 6. Phase 2 — dbt transformation and data model
- [x] Configure dbt-databricks with secure supported authentication and serverless warehouse; separate dev/prod schemas. Prefer native dbt job task if supported; otherwise supported serverless execution path.
- [x] Silver: normalized events with event_id, event_type, event_time UTC, repo_id/name, action and necessary fields; deduplicate, validate timestamps and handle schema evolution. Checksum versions preserve the last published version until a correction passes tests and publication. Preserve repository identity across renames via repo_id. Minimize personal data; do not retain unnecessary actor identifiers or event text.
- [x] Gold: `fact_repo_activity_hourly`, `fact_repo_activity_daily`, `dim_repository`, `mart_repo_trending`, `mart_pr_issue_activity`, `mart_data_coverage` (names adaptable).
- [x] Incremental models must reprocess affected hours/days for late arrivals and corrections; avoid double-counting on retries. Use dbt built-in incremental strategies/macros where suitable. Avoid full refresh in scheduled runs.
- [x] Define metrics: observed star events (not net stars or current total stars), forks, PR opened/closed and merged only where payload supports it, issues opened/closed, active repositories, growth vs comparable covered periods. Unknown PR merge status stays null and is never treated as zero. Do not infer language from events unless enriched; missing language is unknown. Optional GitHub API enrichment for selected repos with caching, pagination, rate-limit handling and snapshot timestamps.
- [x] Add dbt tests: uniqueness, not-null, accepted values, relationships, freshness/coverage, reconciliation between layers, nonnegative counts. Test late arrivals, duplicate replay, missing hours, malformed records and incremental/full recomputation equivalence on a small fixture.

## 7. Phase 3 — Orchestration and operations
- [x] Create one project-scoped Lakeflow Job with dependency chain: ingestion → Bronze validation → manifest-derived native per-model dbt run/test tasks → checksum publication → retention. Each downstream run waits for upstream validation; max concurrent runs=1. Schedule paused.
- [x] Configure bounded batch size and schedule based on benchmark; target every 6 hours only if sustainable. Track missing hours and lag rather than silently skipping. Do not start SQL warehouse manually for prolonged idle periods.
- [x] Agent uses `databricks bundle validate -t dev`, `bundle deploy -t dev`, `bundle run -t dev <job-key>` and supported jobs get-run/get-run-output commands or SDK. Poll with backoff; inspect task-level errors and terminal result. Distinguish deployment success from actual data execution success.
- [x] On transient failure retry at most twice; on code failure diagnose, patch, test and redeploy at most three attempts per issue. Stop on auth, quota, unsupported feature, destructive action or persistent upstream failure; report exact blocker. Never retry quota errors in a tight loop.
- [x] Verify SQL results, ledger, freshness, coverage, dbt test outcomes and run duration after deployment. Record resource IDs and run IDs in report, not secrets.
- [x] Add health view/report with last successful run, lag, missing hours, failed hours, event counts and duration. Use native monitoring rather than building a custom monitoring service.

## 8. Phase 4 — Dashboard and native Genie
- [x] Complete Dashboard acceptance: four pages and all 15 Gold datasets are deployed and SQL-verified in dev and prod. Authenticated visual review and screenshots are complete; repository and UTC date filters were exercised against production data and matched independent SQL.
- [x] Create native Genie space/agent using supported API/SDK if available; no LangGraph, custom chatbot or external LLM. If creation/configuration API unavailable on Free, provide exact minimal UI steps and report this limitation rather than claiming automation.
- [x] Provide table/column descriptions, joins, metric definitions, trusted example SQL and instructions to respect coverage, distinguish star events from total stars, avoid unsupported causal claims and acknowledge missing data.
- [x] Evaluate 15 representative questions against a stable dev snapshot and independent SQL (rankings, trends, PR activity, coverage, and pipeline health). Initial result was 14/15; PR merge semantics were corrected and case 7 rechecked successfully. Genie should query curated Gold data, not large raw archives by default.
- [x] Deployed Dashboard datasets and Genie questions were verified against real dev and production data. Production UI screenshots are captured and visually reviewed; repository and UTC date filters were verified interactively.

## 9. Phase 5 — CI/CD and documentation
- [x] CI: uv sync, lint/format, pytest, dbt parse/compile where supported, bundle validation where authentication is available. Use small fixtures; no full data download in CI.
- [x] Optional deployment workflow only with verified supported unattended credentials; otherwise local OAuth deployment is acceptable and document limitation. Never store OAuth cache or secrets in repo/logs. Do not enable paid runners/services.
- [x] README includes architecture, setup, data source/coverage limits, data model, schedule policy, monitoring, Genie questions, measured benchmarks, actual production analytics screenshots, and dev Lakeflow run evidence.
- [x] AGENTS.md: instruct future agents to use CLI/SDK, verify actual runs, protect Olist, respect quota, and report blockers rather than asking user to inspect UI unnecessarily.

## 10. Definition of done and handoff
- [x] Benchmark report with measured evidence and sustainable cadence.
- [x] End-to-end dev run succeeds with real data; rerun same hour is idempotent; missing hour recovery and late-data update verified.
- [x] Gold metrics reconcile with Silver; coverage is visible; all required tests pass.
- [x] Scheduled cloud execution verified without Mac if supported; otherwise clearly mark unresolved authentication/network dependency.
- [x] Dashboard and Genie validated, or exact unsupported capability documented with minimal manual workaround.
- [x] Keep production schedules paused pending sustained quota review; verify no Olist resources were modified.
- [x] Final report: implemented files, architecture decisions, actual commands/run IDs, data volumes, timing, tests, quota observations, known issues, and next actions. Never claim success without evidence.

### Additional portfolio acceptance gates

- [x] Capture the required seven screenshots from the published UI. Production Dashboard and Genie plus dev Lakeflow DAG and successful run are real captures; the Lakeflow pair was refreshed on 2026-12-24 for the split transform job/run and no mock screenshots were used.
- [x] Verify production Dashboard datasets and Genie answers after updated models and resources are deployed.
- [x] Confirm GitHub Actions status for the feature branch and open a review-ready PR. Do not merge it.

## Agent execution instruction
Execute phases in order, starting with capability checks and the one-hour benchmark. Continue autonomously through safe, reversible dev work when gates pass. Prefer simple native solutions and packages. Do not ask for routine approvals; request user input only for essential authentication, unsupported capabilities, irreversible changes or decisions involving cost. If benchmark fails, document evidence and propose the smallest viable adjustment rather than blindly implementing the rest. Keep PLAN.md checkboxes updated as work is verified.

## PR #1 follow-up — model-level Lakeflow DAG (2026-12-16)

- [x] Replace the dev monolithic transform with manifest-generated `run_<model>` and `test_<model>` tasks for all ten dbt models, plus non-empty pre-materialization tasks for the three models with unit tests. Validate cautious indirect selection, unique assignment of all 32 data tests, and all four unit test selectors.
- [x] Add separate Bronze validation, explicit all-model publication barrier, and downstream retention. Preserve one-archive batch cap, one concurrent job run, checksum publication, incremental transformations, and existing ingestion ledger.
- [x] Deploy dev first; verify the controlled validation failure blocks model tasks and publication. Native repairs `432220967172249` and `521325142453945` reused the successful ingestion and unit tests; all ten model runs, ten model tests, 32 data tests, and four unit tests passed; publish and retention preview then succeeded. See [reports/implementation.md](reports/implementation.md) for per-task evidence.
- [x] Compare actual task timings with the prior monolithic dbt task. The split increases cumulative task and setup time; retain the one-archive-per-day pilot and do not scale cadence.
- [x] Validate both bundle targets. Keep production deployment and schedules unchanged pending UI capture and sustained quota review; verify the Olist catalog and job remain present.
- [x] Push the implementation and documentation updates to PR #1. Follow-up commit `21c91b0`; GitHub Actions push run `49797395028` and PR run `49797408276` passed.
- [x] Capture and visually review the dev model DAG, successful repaired run, and repair history in the authenticated Edge UI. Images are embedded in the README and exclude identity and workspace paths.
- [x] Refresh the PR description and review comment with screenshot links, cloud evidence, benchmark, passing CI, and remaining quota limitations. PR #1 remains open and unmerged.

## PR #1 follow-up — compact DAG, scheduled reliability, and cadence evidence (2026-12-22)

- [x] Replace the 27-task `run_<model>`/`test_<model>` graph with a manifest-generated 16-task compact graph: `ingest`, `bronze_validation`, `work_gate`, ten `build_<model>` tasks using `dbt build`, one cross-model validation task, `publish`, and `retention`. Keep one archive per run and one concurrent run.
- [x] Verify selector coverage and dependency semantics: each build selector resolves to exactly one model; all 32 data tests and four unit tests are selected exactly once; cross-model tests run once after their referenced models; publish waits on terminal model branches plus cross-model validation; generated graph `--check` passes.
- [x] Fix scheduled-run failures: check ledger schema before `ALTER TABLE ... ADD COLUMNS`; treat naive trigger timestamps as UTC; give the scheduled hour priority while retaining bounded durable-ledger recovery and `next_attempt_at` backoff; add regression tests for schema migration, naive trigger time, scheduled priority, recovery mode, and one-archive cap.
- [x] Make the publication lag configurable through bundle, job, notebooks, and dbt coverage; remove the unused duplicate Bronze validation variable and widget; raise the retention timeout to 300 seconds after a publication-successful correction run timed out in retention.
- [x] Deploy dev bundle version 26 and verify scheduled `PERIODIC` run `66629452852813` ingested and published `2026-12-22-07` in 310.9 seconds with all 16 tasks succeeded. Record ledger bytes, rows, quarantine, timings, and warehouse reconciliation.
- [x] Verify deferred-archive handling in run `1116760057851457`: a real 404 became a pending ledger row with backoff, Bronze validation set `process_required=false`, and all 13 downstream tasks were excluded without publication.
- [x] Verify durable recovery and idempotent correction: recovery run `808920524269685` processed `2026-12-21-20` and reconciled Bronze/Silver/Gold; correction run `719754430760695` reused the archive checkpoint, rebuilt all models, restored the published checksum, and produced identical counts and event hash.
- [x] Record real quota evidence: 100 consecutive failed scheduled runs from `ALTER TABLE ... ADD COLUMNS IF NOT EXISTS`, 21–24 runs/day at 2.944–3.754 jobs DBU/day, no scheduled triggers for 15 hours after `2026-12-21T16:50Z`, and Free Edition fair-usage shutdown behavior. Reject 24/day and set dev to the next bounded four-archives-per-day evaluation; keep production paused at one daily archive.
- [x] Recapture the Lakeflow DAG and successful-run screenshots from the authenticated Orca embedded browser, remove the stale 27-task repair screenshot, hide the Resource column and job details sidebar, and update README, PLAN, implementation report, and screenshot provenance.
- [x] Keep the Olist catalog `olist_project` and job `60397381576699` untouched; keep production at deployment version 6 with a paused daily 04:00 UTC schedule.
- [x] Push implementation commit `00a7a6a` to PR #1; GitHub Actions push run `51026709217` and PR run `51026720498` passed. Refresh the PR description with the compact DAG, quota evidence, cadence decision, and refreshed screenshots; keep PR #1 open and unmerged.

## PR #1 follow-up — hourly split orchestration, validated batches, gap durability, and scoped retention (2026-12-23)

- [x] Split the dev workflow into an hourly `:50` UTC ingest job (`841207157706783`: `schedule_guard` → `ingest` → `bronze_validation`) and a separate gated `:15` UTC transform job (`201524833587084`: `schedule_guard` → `prepare_batch` → `transform_gate` → ten native `build_<model>` tasks + `cross_model_validation` → `validate_candidate` → `publish` → parallel `refresh_published_models`/`retention`). Both keep `max_concurrent_runs=1`; production remains paused.
- [x] Implement candidate-scope validation before atomic publication: `prepare_batch` snapshots the complete unpublished `(hour, checksum)` batch, clones published Silver observations into the candidate schema, and supersedes abandoned batches; `validate_candidate` verifies snapshot stability, scope coverage, no leaking events, Silver/Bronze reconciliation, and Gold equality; only a validated batch can `publish`, merging exact batch Silver rows and atomically updating the published checksums. Add regression tests for multi-hour batches, corrections replacing published checksums, failed candidates, no-op cases, and force-recheck checksum comparison.
- [x] Make gap recovery durable and consistent: persist `ingestion_gap_state.cursor_hour`, prefer scheduled-hour priority while bounded ledger recovery handles pending/failed/stale hours and backoff, keep the one-archive cap, and pause periodic schedules after three consecutive definitive failures while allowing manual repair runs. Report expected/actual/available hours, backlog, pending, failed, awaiting-publication and availability.
- [x] Set publication lag to 60 minutes with a stable trigger-derived expected UTC hour and future-hour rejection; document and test replay versus `force_recheck=true` correction semantics.
- [x] Validate live seven-day scoped retention: retire only eligible published archives/Bronze hours under the 100-hour preview/apply cap; verify archive and Bronze deletion, ledger `archive_path` clearing, and historical Silver/Gold metric invariance. Keep preview as the default.
- [x] Verify three consecutive scheduled hourly ingest runs (`867822078824528`, `644816522115282`, `115898723860213`) for hours `2026-12-23-12/13/14`, scheduled multi-hour transform run `571321704440602` for hours `12` and `13` in one validated batch, and manual apply run `128945049977624` for hour `14` plus live retention of five aged hours. Record exact task timings, dbt checks (32 data tests and five unit tests), reconciliation counts, and warehouse query isolation.
- [x] Record delayed billing at 2026-12-23T17:10Z honestly: December 22 dev jobs 3.6130 DBU, all jobs 4.6575 DBU, warehouse 5.0774 DBU, compact full run `66629452852813` jobs SKU 0.8823 DBU; December 23 billing was visible only through the 13:00 UTC bucket at 17:10 UTC, so new split-run DBU is not claimed. Keep production paused and reject unmeasured higher cadence.
- [x] Reconcile overnight scheduled runs and delayed billing through `2026-12-24T01:31Z`: ingest hours 15 and 17–22 completed while hour 16 stayed pending on a 404; transform runs `586425036233398` (hours 15+17) and `708964258386732` (hours 18–21, 406.4s) published validated batches with no quota errors. December 23 visible dev jobs were 13.4586 DBUs, warehouse 9.0290 DBUs; seven billed ingest hours averaged 0.5923 jobs DBU (linear 14.22/day ingest-only) and two isolated paired cycles measured 1.8685–1.9862 DBU per published hour (linear 44.84–47.67 DBU/day all-SKU; component average 45.72/day). Post-22:00 billing was unavailable and not claimed; 24/day production remains unapproved and paused.
- [x] Update README, PLAN, implementation report, screenshot provenance, and PR #1 with final evidence; push the feature branch without merging and keep production paused.
- [x] Refresh split-job screenshots on 2026-12-24 after authentication recovered in the Orca embedded browser: `docs/screenshots/lakeflow-job.png` (transform job `201524833587084`, all 18 tasks in the Tasks graph) and `docs/screenshots/successful-pipeline-run.png` (scheduled run `708964258386732`, all 18 tasks succeeded, hours `2026-12-23-18`–`-21`). Captured in a 1024-wide dev viewport and cropped only to remove empty background below content; job-details sidebar closed and identity/workspace paths excluded.

## PR #1 follow-up — 3 jobs / 6 native tasks, medallion dbt layout, and live published views (2026-12-24)

- [x] Simplify orchestration to **3 non-overlapping jobs with 6 native tasks**: ingest (`841207157706783`, one `ingest` task at `:50` UTC combining inline schedule guard, one-archive download, Bronze write, validation reconciliation, and ledger/checkpoint), transform (`201524833587084`, `prepare_batch → transform_gate → dbt_build → publish`), and maintenance (`32333864834539`, one `retention` task). Remove the model-DAG generator plus standalone `schedule_guard`, `bronze_validation`, `validate_candidate`, `refresh_published_models`, and `cross_model_validation` tasks.
- [x] Replace per-model dbt tasks with one native Lakeflow dbt task running one unfiltered `dbt build`, preserving **10 models, 34 data tests, and 5 unit tests** with per-model/test visibility in task Output and `run_results.json`. Organize dbt by medallion layer (`dbt/models/silver/` for `silver_observations`/`silver_events`, `dbt/models/gold/` for dims/facts/marts), split model YAML by layer, keep singular tests under `dbt/tests/` and sources in `dbt/models/sources.yml`, and keep names, refs/sources, materializations, catalog/schema mappings, tests, and published interfaces unchanged. `scripts/check_dbt_coverage.py`, dbt parse/list, and pytest verify the layout and 3-job/6-task topology.
- [x] Serialize ingest mutations, prepare freeze, publish commit, and retention apply with a single-row Delta lease `pipeline_lock`. Freeze candidate inputs as tables `batch_items`/`publication_scope` plus `candidate_owner`; assert ownership in the dbt `on-run-start` macro so a stale repair cannot modify a newer candidate. Keep `publication_scope` anchored to every `published_checksum IS NOT NULL` row so the last published checksum and analytics remain visible during failed, running, or unpublished-completion corrections. Remove legacy candidate views with `drop_relation` before creating candidate tables.
- [x] Remove scheduled published-view refresh. Published views resolve visibility live from `publication_scope`; definition changes are applied only by explicit dbt deploy/migration, with a documented first-time bootstrap command for base main `silver_observations`/views. Verify Dashboard and Genie freshness after migrating dev views: all 15 dev Dashboard datasets succeeded and all 15 dev Genie cases matched independent SQL exactly; production Dashboard/Genie resources were not changed.
- [x] Verify cloud integration evidence in dev: successful compact run `15082858367983` (4 tasks, 227.475s wall, 6s setup/218s execution, 50/50 dbt PASS, published `2026-12-23-22/-23`); controlled failure run `1043892686590887` (`unique_silver_observations`, `PASS=12 ERROR=1 SKIP=37 TOTAL=50`, publish skipped) and repair `581667025031661` (only failed `dbt_build` and skipped `publish` reran; 50/50 PASS; published `2026-12-24-00`); stale repair `598096153044333` blocked by candidate ownership; correction visibility integration kept old published checksum and 310,603 Silver/Gold rows across running/failed/completed-new-checksum states; overlapping scheduled ingest `707265502034855` did not leak into the validated transform publish; maintenance preview `412610292336161` succeeded with no retirements; `pipeline_lock` clean afterward.
- [x] Record benchmark comparison and billing limitations honestly: compact run reduced wall and cumulative task setup/execution vs 18-task run `586425036233398`; `system.query.history` shows 87 dbt warehouse queries (81.463s summed execution, 99.439s summed total) vs 114 queries/102.8s. `system.billing.usage` at 2026-12-24T10:16Z still ended at `2026-12-23T23:00:00Z`, so compact-run jobs/warehouse DBU is unavailable and not claimed. Keep all dev schedules `PAUSED` in bundle and workspace; production job remains `PAUSED` at its original deployment, `olist_project` (68 tables) and job `60397381576699` remain untouched, and no paid services were added.
- [x] Refresh genuine dev UI screenshots from the authenticated Orca browser: `docs/screenshots/lakeflow-job.png` (1024×520, transform job `201524833587084`, 4-node Tasks graph) and `docs/screenshots/successful-pipeline-run.png` (1024×600, run `15082858367983`, all 4 tasks succeeded). Update `README.md`, `docs/screenshots/README.md`, and `reports/implementation.md`; keep production Dashboard/Genie screenshots as genuine 2026-12-15 captures.
- [x] Run final local Ruff/pytest/dbt/coverage/bundle-validate checks (Ruff lint/format clean, **59 passed**, dbt parse/ls **10 models / 34 data tests / 5 unit tests**, coverage/topology OK, dev/prod bundle validation OK), push implementation commit `2353fbe` to PR #1 (GitHub Actions push `51500079063` and PR `51500087042` passed), and refresh the PR description/comment with compact DAG, medallion, evidence, screenshots, and unresolved billing limitation while keeping PR #1 open and unmerged.

## PR #1 acceptance follow-up — lease, Bronze gate, billing, and dbt Output (2026-12-24)

- [x] Extend the ingestion writer lease to 1,500 seconds, beyond the 1,200-second task timeout. Validate checksum-scoped Bronze row and quarantine counts before setting ledger status `complete`; fail the task and leave the row ineligible when validation fails.
- [x] Verify the failure fence in dev after final deployment: controlled recheck run `648439867370616` failed before completion for published hour `2026-12-23-23`; the ledger remained `failed` and retained the previous published checksum. Transform run `304325829173010` passed `prepare_batch`, took the no-work gate, and excluded `dbt_build` and `publish`. Normal recheck run `992971879117089` restored the hour to `complete` with the same checksum.
- [x] Read delayed billing: compact transform run `15082858367983` accrued **1.082039 jobs DBU**. Daily warehouse usage was **3.538607 DBU** on Dec 24, but available billing metadata does not associate that amount with one job run; it is not attributed as the compact run's warehouse cost.
- [x] Capture native Databricks task Output in the authenticated Orca embedded browser: successful task `915561680056122` and failed task `679813076015348`, both 1600×1000; add real screenshots and provenance to README.
- [x] Bounded dev soak completed on 2026-12-28: 89/89 scheduled ingest runs and 25/25 scheduled transform runs succeeded. Both dev schedules were paused before the new deployment; current production schedules remain paused. These counts establish successful observed runs, not sustainable future quota headroom.
- [x] Recheck deployment protection: dev jobs `841207157706783`, `201524833587084`, and `32333864834539` are paused with no active runs; production job `148392017391427` remains paused on its daily schedule; Olist job `60397381576699` and catalog `olist_project` remain present and untouched.

## PR #1 follow-up — Elementary OSS observability POC (2026-12-24)

- [x] Resolve the exact version set in an isolated `/tmp` project using Python 3.12: `dbt-core==1.11.11`, `dbt-databricks==1.13.1`, Elementary CLI `0.26.2`, dbt package `0.26.1`. dbt Hub did not yet publish package `0.26.2`; `edr` reported 0.26.2 and package 0.26.1 compatible. The CLI fails under the machine's default Python 3.14, so use the project-supported Python 3.12.
- [x] Bootstrap Elementary in a separate dev-only schema, then run isolated success and controlled-failure dbt builds. Warehouse rows confirmed pass/fail/skipped statuses, and the report showed three passing tests for the success invocation and pass/fail/skip for the failure invocation. Main `dbt/`, all 10 business models, tests, jobs, and schedules were not changed.
- [x] Verify `dbt ls --exclude package:elementary` against an isolated copy of the full project: 10 business models, 34 data tests, 5 unit tests. Package models can be explicitly excluded from business builds while the Elementary on-run-end hook remains active. Initial package bootstrap built 30 metadata models once.
- [x] Measure the POC: metadata bootstrap 136.72s (32 dbt PASS results); success build 52.74s wall with the on-run-end hook taking 27.03s; controlled-failure build 27.89s with 1 test FAIL, 2 dependent SKIP, and the hook succeeding in 8.56s. Query history for the POC window contained 170 POC-schema statements totaling 80.2s execution; three dbt invocations accounted for 79, 33, and 20 statements. The remaining 38 include both report generations and validation. No Lakeflow job was used, so there is no POC Jobs DBU; billing frontier `2026-12-24T07:20Z` predates the run, and hourly warehouse DBU is not attributable.
- [x] Generate stock HTML via `edr report --select invocation_id:<id>` with samples disabled. Each report was about 4.8 MB. Direct browser rendering worked; serverless notebook `displayHTML` ran successfully but displayed an empty iframe. Save genuine report captures in `docs/screenshots/elementary-success.png` and `docs/screenshots/elementary-failure.png`, and document direct local `edr report` as the usable OSS access path for now.
- [x] Clean up only the isolated POC schemas, report volume, and temporary notebook after capturing screenshots. Production and Olist remain untouched. The scheduled tick `1039471414972979` and later soak results are historical; the bounded soak completed with 89/89 ingest and 25/25 transform successes, and both dev schedules are now paused. No sustained quota claim is made.

## PR #1 follow-up — Elementary integration and control-state review (2026-12-24)

- [x] Document the existing metadata inventory and a reversible proposal in `reports/metadata-inventory.md` before changing code. Preserve ledger, cursor, batch header/items, cross-job lock, and candidate fences; stop recreating only the unused empty published-schema `batch_items` view. Do not drop existing live objects.
- [x] Add `elementary-data/elementary==0.26.1`, locked via `dbt/package-lock.yml`; use package-provided start/end hooks and a dedicated schema derived from the dbt target. The business task excludes `package:elementary`, while retaining 10 business models, 34 data tests, and 5 unit tests. Keep CLI 0.26.2 on Python 3.12 for on-demand reports; do not add it to recurring task dependencies.
- [x] Verify local dbt environment `dbt-core==1.11.11`, adapter `1.13.1`, Python 3.12.12 and DEFAULT OAuth connection. Isolated package bootstrap in `github_activity.dev_elementary_verify_elementary` built 30 Elementary models in 80.75s, PASS=33/33; Elementary end hook took 6.12s. Parse/selector check found 10 business models, 34 data tests, 5 unit tests, 30 package models, and both standard package hooks.
- [x] Stop the running initializer from replacing `publication_scope` each run and from recreating the empty base-schema `batch_items` placeholder. Existing objects and data stay in place; candidate tables used by dbt are unchanged. Ruff and format passed; pytest passed 62 cases; dev/prod bundle validation passed.
- [x] Preserve the soak during the Elementary POC. Historical scheduled ingests `903106876016885` and `981882346820086`, then transform `385520637157381`, completed successfully; the soak later completed at 89/89 ingest and 25/25 transform successes and was paused before migration.
- [x] On the stable frozen batch `batch-385520637157381`, isolated real-project build passed 10 models/34 data tests/5 unit tests with Elementary end hook; controlled fixture recorded one failing uniqueness test and 37 skipped nodes, and the same snapshot repaired to 52/52 PASS. The hook succeeded after failure and recorded the invocation.
- [x] Generate invocation-specific stock reports with samples disabled and capture the real 1920×1080 browser results in `docs/screenshots/elementary-success.png` and `elementary-failure.png`. Each HTML report was 5.1 MB; the success test page shows 34/34 pass and the failure page shows 1 fail/7 pass/26 skipped data tests.
- [x] Verify controlled Elementary hook failure in a temporary project copy: a selected model and its test passed, the copied package end hook raised a controlled runtime error, and dbt exited nonzero. With `publish` still depending on successful `dbt_build`, that invocation cannot pass the publication gate. The test did not touch candidate or production state.
- [x] Recheck delayed query-history and billing after migration. For post-migration run `809419935633540`, no matching `system.billing.usage` rows were available; per-run DBU remains unattributed. See the 2026-12-28 report section.
- [x] Drop only the temporary `github_activity.dev_elementary_verify` and `github_activity.dev_elementary_verify_elementary` schemas after capturing reports. Verify both names are absent; no other schemas or catalogs were targeted.
- [x] Push integration commit `5bb6e3c` and verify GitHub Actions: push run `51627751445` and PR run `51627757899` both passed. PR #1 remains open/unmerged; active soak jobs were not redeployed.

### PR #1 metadata reduction follow-up (review comment `8040139193`)

- [x] Add `dbt deps` to the existing native dbt task before its single business build; no DAG node added.
- [x] Fix the clean-main-schema dbt dependency by using a published-only bootstrap branch; initialize candidate scope in `prepare_batch` and fence the batch from the consolidated scope relation.
- [x] Remove cursor state/functions, new batch-header creation/read, candidate owner and candidate-items physical snapshots. Consolidate lifecycle per hour and candidate state into one frozen scope relation. Keep the cross-job lease for correctness.
- [x] Add compatibility status migration without dropping live legacy relations. Audit ledger fields and reduce the new schema from 22 to 19 columns.
- [x] Validate local code: Ruff lint/format, 64 pytest cases, dbt coverage (10 models/34 data tests/5 unit tests), and dev/prod bundle validation.
- [x] Validate consolidated dbt build on a stable isolated real-data snapshot: 52/52 including hooks; execute old-to-new batch status migration SQL in an isolated schema; benchmark bounded anti-join at 1.655s for the project window and 1.993s for a synthetic 100,000-hour range (client wall only).
- [x] GitHub Actions passed for implementation commit `3fb077e`: push run `51635007431` and PR run `51635014451`.
- [x] End the dev soak, snapshot legacy metadata, deploy the reduced layout with rollback, verify no readers, and remove only reviewed obsolete dev relations. The 2026-12-28 snapshot, before/after counts, and native post-migration run are recorded below and in the implementation report.
- [ ] Complete current-version failure/repair, stale-repair, overlap, newest-hour/gap-recovery, and isolated retention-apply acceptance on dev. Then evaluate prod rollout and bounded backfill only if those gates pass and quota evidence supports it. Current prod and dev schedules are paused; no prod migration or activation has occurred.

Updated 2026-12-28: the dev soak completed at 89/89 ingest and 25/25 transform successes; all dev schedules remain paused. Current-code dev failure/repair, stale repair, scheduled-hour priority, bounded recovery, overlap fencing, and isolated retention apply passed. Production was snapshotted and migrated with rollback, deployed with schedules initially paused, passed a real one-hour ingest/transform/publish with dbt 52/52 and Elementary hooks, and then passed 15/15 Dashboard datasets and 15/15 Genie SQL comparisons. A sequential five-archive pilot backfill is complete. Production ingest is hourly and transform every four hours; maintenance remains paused/preview-only. No current-run DBU attribution is available and no quota error has occurred. See the final 2026-12-28 section in [reports/implementation.md](reports/implementation.md).

## PR #1 review follow-up — resumable migration and post-migration dev proof (2026-12-28)

- [x] Make `ensure_batch_state()` rerun the null-only status backfill on every invocation, preserving non-null values; add a regression that simulates an interrupted backfill after `ALTER TABLE` and succeeds on retry.
- [x] Snapshot nine current dev control relations in `github_activity.dev_metadata_rollback_20261228_final`; stage and compare row counts/fingerprints before table replacement.
- [x] Migrate dev ledger 22→19 columns and batch items 9→5 while preserving 120 ledger rows, 114 lifecycle rows, all status values, and 115 then-current published hours; replace `publication_scope` with the expected 5-column definition.
- [x] After checking paused schedules, no active runs, and source readers, remove only the five reviewed obsolete relations. Final counts: 15 relations in `dev`, 11 in `dev_candidate`; candidate `publication_scope` and published main view remain.
- [x] Deploy current files to the paused dev bundle and verify a real one-archive ingest `1082344976220128` for `2026-12-28-05`, then native transform `809419935633540`; dbt `PASS=52 ERROR=0 SKIP=0`, `publish` reconciled 289,661 events, and all four tasks succeeded.
- [x] Verify post-migration native failure fencing and repair. Failure run `788803558237666` on one frozen hour failed only the controlled `unique_silver_observations` test (`PASS=14, ERROR=1, SKIP=37, TOTAL=52`); `publish` was `UPSTREAM_FAILED`. Native repair `741903139190404` reran only `dbt_build` and `publish`, passed 52/52, and published 307,476 reconciled events for `2026-12-22-11`.
- [x] Verify current-code stale repair blocking: repair `561887998884433` for old parent run `165941043211533` failed dbt with `Candidate schema does not belong to batch batch-165941043211533`; `publish` was skipped. No stale batch was published.
- [x] Verify scheduled priority and bounded recovery with a real periodic tick. Temporary one-shot dev schedule run `329977393017413` had `trigger_type=periodic`, expected and actual hour `2026-12-28-09`, and exactly one archive despite backlog. The original hourly `:50` schedule was immediately restored to `PAUSED`. One manual recovery run `336300717594937` then selected exactly one historical hour `2026-12-22-17`; transform `476137066048889` published both hours and left zero awaiting publication.
- [x] Verify overlap fencing with current code. While transform `131616806881730` was building frozen hour `2026-12-28-08`, ingest run `70755897290243` completed hour `2026-12-28-07`. The transform published only `2026-12-28-08`; `2026-12-28-07` remained pending until follow-up transform `682867668394589` published it. Both transforms succeeded and each left zero pending publication.
- [x] Verify retention preview/apply with a disposable synthetic row in dev. Preview `866243664995962` selected only `2026-12-15-06` with one Bronze row. Apply `66152564033625` retired only that exact archive/hour; the file and checksum-scoped Bronze row were removed, ledger path was nulled, and the synthetic ledger row was then removed. Silver Delta version stayed 69 and the fixture produced no Silver event. Production maintenance remains preview-only.
- [x] Recheck all 15 dev Dashboard datasets and 15 Genie cases after migration. SQL results matched 15/15; one long-list answer returned all ten rows in SQL but summarized only five in prose.
- [x] Complete current-code stale-repair, scheduled-priority/gap-recovery, overlap-fencing, and isolated retention-apply dev acceptance. All dev schedules remain paused.
- [x] Snapshot and migrate production safely, verify real production ingest/transform/publish, bootstrap Elementary, and confirm Dashboard/Genie. Production schedules are active at hourly/four-hourly cadence; maintenance remains paused and preview-default.
- [x] Query billing for current production runs: `system.billing.usage` returned no attributable rows. No DBU is claimed; the sequential five-hour backfill pilot completed without a quota error. Further backfill should remain bounded and pause on quota pressure.

Dev schedules remain paused. Production ingest and transform are active at the requested cadence; maintenance stays paused/preview-only. Keep the one-archive-per-run cap and leave PR #1 open/unmerged.


## Production Genie and screenshot follow-up (2026-12-28)

- [x] Re-check latest PR comments and live production schedules before changes; latest ingest/transform definitions match the approved one-archive-per-run cadence.
- [x] Reproduce and fix Genie case-sensitive `ingestion_status` comparison; deployment version 11 updated the production Genie definition. Add a regression assertion for lowercase coverage status semantics.
- [x] Verify production Genie case 9 against independent SQL: both return 310 missing-status finalized hours. Keep the preceding 15/15 stable-snapshot evaluation and record this focused retest separately.
- [x] Observe scheduled production ingest run `599443996442848` through completion after deployment. It processed one archive (`2026-12-15-13`, 264,930 Bronze rows, 15 quarantine) and awaits the next transform publication. No quota error or per-run DBU attribution.
- [x] Capture genuine 2560×1440 production Dashboard, Genie, transform DAG, and successful-run UI screenshots with Orca after authentication. Activity Trends remains an earlier real production capture because current page visualizations did not fully render.
- [x] Leave Olist untouched, preserve the approved production schedules, and keep PR #1 open and unmerged.
- [x] Deploy the corrected Genie status description to dev version 33 with all dev schedules paused and no active runs; focused case 9 matched SQL at 192 in dev and 310 in prod.


## Elementary OSS report access (2026-12-28)

- [x] Add a prod target for the Elementary report profile and document usable per-environment `edr report` commands with latest/exact invocation selection and samples disabled.
- [x] Run the documented prod command against the actual `prod_candidate_elementary` schema using DEFAULT OAuth; generated and opened `/tmp/elementary-prod-latest.html` in Orca.
- [x] Capture the real production stock UI for invocation `6e3f23da-d8e3-44d2-bd38-6b2b383dbb21`: 34 passing data tests, 11 healthy tables, 0 warnings/errors; do not commit the generated HTML artifact.
