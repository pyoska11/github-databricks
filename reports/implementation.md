# Databricks implementation and validation

The [Phase 0 benchmark](benchmark.md) established direct serverless access, the one-archive pilot sizing, and replay behavior. This report tracks the separate dev deployment and its acceptance tests. All timestamps and archive hour keys are UTC.

## Phase 1

- Catalog `github_activity`, schema `dev`, managed volume `archives`, bundle deployment `1443727718764521`, Lakeflow job `841207157706783`. The root job is capped at one concurrent run and one archive per run. The isolated benchmark job is unscheduled.
- Initial dev run `714226242642871` failed before download in task `99015130888176` and the platform's retry `541882904401551`. The base-image urllib3 rejects `retry_after_max`. The ingestion environment now pins requests 2.34.2 and urllib3 2.8.1, matching the local archive tests. CLI bundle validation resolved the native environment and the serverless replay succeeded.
- Run `942313603068097`, task `639331185607143`, succeeded in 69.413 seconds. Run `391473302890937`, task `1036298932995742`, successfully replayed the same 07:00 UTC hour. The warehouse still showed 245,732 Bronze rows, including 21 quarantined for missing repository ID (statement `01f1f880-7813-11e7-b9bb-50d478582756`). The archive has 760,225 events and 546,086,931 compressed bytes. Archive artifacts are content-addressed by hour and SHA-256. Delta replaces the matching source hour before the ledger records completion. A retry after interruption safely replaces the same hour again. Ledger status and timestamps distinguish a started attempt from a completed write.
- Bronze keeps four event types and their raw GitHub payloads, plus malformed records for diagnosis. The volume keeps the complete source archive. Ledger event counts cover every observed type. Silver drops raw payloads, malformed text, and actor fields. The seven-day archive/Bronze retention proposal is pending validation of cleanup after Silver publication.
- Local lint and formatting checks passed, as did seven pytest cases covering archive promotion, leading-zero URL behavior, checksum failure, bad gzip, HTTP categories, and bounded retry delays.

The [initial dev snapshot](dev-bronze-initial.json) and [dev Bronze replay snapshot](dev-bronze-replay.json) have identical grouped counts, distinct IDs, and content fingerprints for 07:00 UTC. The retry client deletes partial files after failed integrity checks.

## Phases 2 and 3

- Development run `245579551540743` built one incremental and eight view models and passed 14 data tests. Run `285721509816267` then recovered the missing 08:00 UTC hour and completed the full ingest → dbt → publish chain in 132.149 seconds. Task `271928288630939` retained 261,297 of 776,649 source events and quarantined four rows. Task `504208714249015` passed 10 data tests and three SQL unit tests, including changed-hour correction, cross-hour deduplication, and PR action semantics. Task `76917014662155` published two UTC hours. There were two further finalized gaps at that timestamp.
- The [two-hour warehouse snapshot](dev-pipeline.json) records 1,536,874 source events, 507,029 Bronze rows, 25 quarantined rows, and 507,004 events in both Silver and hourly Gold. The two completed archives total 1,095,077,500 compressed bytes.
- Run `840137287545100` replayed 08:00 UTC end to end in 135.600 seconds. The [replay snapshot](dev-pipeline-replay.json) matches every Bronze, Silver, and Gold count and fingerprint from the preceding run. The ingestion attempt count advanced while the publication checksum stayed stable.
- Silver incrementally replaces accepted hours with changed checksums. Gold views query the compact Silver table, so late and corrected hours are reflected in the corresponding hourly and daily views without a scheduled full refresh. The global Silver view resolves duplicate event IDs to the earliest observed archive.
- The initial replay exposed a brief coverage change while a previously published hour was being rechecked. Coverage now keys publication on the previously accepted checksum, independent of the current attempt state. Job tasks use explicit timeouts and disable serverless auto-optimization retries. The deployment sync rule was narrowed to include dbt's SQL tests in the cloud.
- During daemon recovery, two sessions edited the shared workspace. The continuing session reconciled the dbt files against the models already proven in the workspace, then verified local parsing and bundle validation before redeployment.

## Phase 4

- Bundle deployment version 6 created the [published dashboard](https://dbc-2b5c4769-7757.cloud.databricks.com/dashboardsv3/01f1f88161c61dd1bcc5895180ce2ec7/published) and [native Genie space](https://dbc-2b5c4769-7757.cloud.databricks.com/genie/rooms/01f1f88161cd1642958f54bea04d8610) on warehouse `956f28a1a104215e`. Version 7 corrected dashboard SQL serialization. All six [dashboard dataset queries](dashboard-validation.jsonl) passed. The trends panel had no matched prior-day hours in the pilot sample.
- The [initial Genie evaluation](genie-validation.jsonl) matched warehouse SQL exactly on eight of ten questions. The top-repository query ran across a replay publication transition. The daily-total query returned the same day and count with UTC midnight timestamp formatting. Both [targeted reruns](genie-recheck.jsonl) matched against stable SQL results with date normalization. This gives ten verified question outcomes using eight initial cases and two reruns. The tests measure SQL result agreement and do not establish accuracy on open-ended prompts.
- The deployed Genie configuration has eight curated data sources and five example SQL queries. Its instructions define observed star events, stable repository joins, UTC coverage gaps, and matched-period comparisons.

## Phase 5

- Local pytest passed seven tests. Ruff checks and formatting passed. dbt parse passed with the locked dependencies and placeholder host. The GitHub workflow covers these commands. This workspace has no Git remote or authenticated CI deployment, so bundle validation runs locally through DEFAULT OAuth.

## Scheduler and incremental repair

- The native one-time dev schedule started `659984154570445` at 12:23 UTC with trigger `PERIODIC`. Ingestion task `724873811560869` discovered the missing 09:00 UTC archive and retained 257,701 rows, including eight quarantined records.
- The restored SQL tests caught a Silver write defect in dbt task `656561429346589`. Delta history showed `REPLACE WHERE false` from a predicate captured during dbt parse. SQL statement `01f1f882-92c0-1cae-9991-6eec51e8a485` confirmed exactly 245,711 excess observations in the 07:00 hour. The canonical Silver view had masked the duplicate data before the stronger comparison ran. The strategy now evaluates the ledger predicate at execution and delegates the write to dbt-databricks' built-in Delta replacement macro.
- The corrected dev deployment restored the daily schedule to paused and cleared the 07:00 published checkpoint to rebuild that hour from verified Bronze. It reruns transform through publication and retention preview without fetching another copy of those archives.
- Production deployment `1443727718764642` created paused Lakeflow job `148392017391427` with its own bundle paths, `github_activity.prod` schema, and managed `archives` volume.

- Repair run `657615211113602` exposed a macro namespace error. Redeployment switched to dbt's adapter dispatch. Run `953253152379959` then rebuilt 07:00 and 09:00 directly from Bronze in 79.025 seconds. Transform task `191657681126682` built ten models and passed all 15 data tests and all three unit tests. The run skipped ingestion, then published repaired partitions and ran retention preview successfully.
- Retention task `956440828278032` found zero eligible hours, as expected for recent pilot data. The project-scoped task previews by default and supports an explicit apply invocation. The local fixture verifies preview safety, scoped file deletion and Bronze-before-ledger finalization. No live archive or Bronze data was deleted.
- The first attempt to create the production Genie space returned HTTP 403 with a list of missing production Gold views. The bundle deployed the production job before that API error. The documented bootstrap uses `bundle deploy --select jobs.github_activity`, followed by a successful seed run and a full analytics deployment. The dbt job now runs models before tests so the first build can initialize the incremental relation required by its unit tests.
- [Delta history](dev-repair-history.json) confirms the repair replaced 07:00 and 09:00 only. The [repaired dev snapshot](dev-repaired.json) reconciles 764,697 events through Silver and Gold. The 07:00 and 08:00 fingerprints match the earlier verified run. The same published [dashboard datasets](dashboard-refresh.jsonl) refreshed to three hours, and [Genie](genie-refresh.jsonl) returned the same published-hour count as SQL.
- The first production run `892322687421824` succeeded in 142.457 seconds after seeding the 09:00 UTC archive. Ingest task `206736581661312` accepted 550,596,491 compressed bytes and 772,407 source records. Transform task `807153868668786` built ten models and passed 15 data tests and three unit tests. Publication task `1057349609434755` recorded one published hour and 257,693 Silver and Gold events. Retention task `845748909199338` found no expired pilot data. The [production warehouse snapshot](prod-pipeline.json) matches the dev fingerprints for the same hour.
- Production analytics deployment version 4 created the native Genie space after the required views were available. The [production analytics resource IDs](prod-assets.json) and [published dashboard query checks](prod-dashboard-validation.jsonl) refer to the isolated production schema. CI now includes seven local archive tests and two retention cases.

## Release verification

- Scheduled dev run [792583013165492](https://dbc-2b5c4769-7757.cloud.databricks.com/jobs/841207157706783/runs/792583013165492) succeeded with trigger `PERIODIC` in 138.203 seconds. Native scheduling selected the missing 10:00 UTC hour and ran all four tasks without a local submission. Task `41252949922105` retained 248,047 Bronze rows and quarantined 17. Task `183938873776618` built ten models and passed all 18 dbt tests. Publication task `1033571514120058` reported four published hours, one finalized missing hour, one hour of coverage lag, and 39.802 seconds of ingestion. Retention preview task `429544974269026` succeeded.
- The [final dev SQL snapshot](dev-scheduled.json) reconciles 1,012,727 events in Silver and Gold across four published archive hours. Of 3,070,873 source events in 2,185,891,858 compressed bytes, Bronze retained 1,012,777 rows, including 50 quarantined records.
- The [production dashboard](https://dbc-2b5c4769-7757.cloud.databricks.com/dashboardsv3/01f1f882fe41109bba25a125039a4198/published) passed all six dataset SQL checks, and the [production Genie space](https://dbc-2b5c4769-7757.cloud.databricks.com/genie/rooms/01f1f88359a8135d9ed9a766d63ff85a) matched the warehouse on two production smoke questions. [Production Genie evidence](prod-genie-validation.jsonl)
- Production deployment version 5 enabled the [daily pilot schedule](prod-schedule.json) for one archive per day at 04:00 UTC, with one concurrent run and retention in preview. Dev deployment version 12 restored the paused schedule. The first recurring production trigger after enablement is due December 16 at 04:00 UTC. Actual scheduled execution was verified in dev, and a separate manual end-to-end run was verified in prod.
- No quota errors appeared in the measured runs. The Free Edition warehouse remains the existing serverless warehouse with a ten-minute auto-stop. The observed executions support starting the one-archive pilot. Sustained daily quota, higher cadence, and live seven-day expiration require longer observation. The Olist jobs and resources were left untouched.

## Reproduce the release checks

```sh
uv sync --locked --group dbt
uv run --no-sync ruff check src notebooks tests scripts
uv run --no-sync ruff format --check src notebooks tests scripts
uv run --no-sync pytest
databricks bundle validate -t dev -p DEFAULT
databricks bundle validate -t prod -p DEFAULT
databricks jobs get-run 792583013165492 -p DEFAULT -o json
databricks jobs get-run-output 183938873776618 -p DEFAULT -o json
uv run --python 3.12 scripts/verify_pipeline.py gold
uv run --python 3.12 scripts/verify_pipeline.py gold --target prod
```

Code entry points are in `src/github_activity/` and `notebooks/`. Bundle settings and native analytics definitions are in `databricks.yml`, `resources/`, and `assets/`. The dbt project and fixtures are in `dbt/`, and `README.md` covers bootstrap, replay, retention and recovery.
