# GitHub Activity Lakehouse

This Databricks Free Edition project analyzes observed public GitHub activity on a bounded OpenDigger pilot. It uses UTC archive hours and exposes partial coverage in the dashboard and Genie.

OpenDigger hourly archives → Unity Catalog volume and Bronze Delta → dbt Silver and Gold → AI/BI dashboard and native Genie.

## Run the dev project

Use Python 3.12, uv 0.10.6 and Databricks CLI 1.31.0 or later. The project expects the existing `DEFAULT` OAuth profile and SQL warehouse `956f28a1a104215e`. Use the workspace's default storage for the `github_activity` catalog. In a new deployment of this project, create the target schema and its `archives` managed volume before the first ingestion run. Deploy only the job first with `databricks bundle deploy -t dev -p DEFAULT --select jobs.github_activity`. Run it successfully before deploying the full bundle so Genie can validate the curated tables.

```sh
uv sync --locked --group dbt
uv run --no-sync pytest
databricks bundle validate -t dev -p DEFAULT
databricks bundle deploy -t dev -p DEFAULT
databricks bundle run -t dev -p DEFAULT github_activity
```

Set `--params hour=YYYY-MM-DD-HH` on a run to replay one finalized UTC hour or recover a gap outside the lookback window. Automatic discovery checks at most 12 recent hours by default, waits 20 minutes after each hour closes, and picks the oldest eligible gap. A 404 records a pending archive so a later attempt can recover it. Every run processes at most one archive.

The source is the public [OpenDigger GitHub event archive](https://open-digger.cn/en/docs/user-docs/data-sources/github). This project consumes the upstream feed and its checksummed manifests. OpenDigger publishes the archive under CC0 1.0 Universal for rights it holds. Coverage depends on the public GitHub Events API and when OpenDigger publishes each hour. The pipeline checks the manifest, compressed bytes, SHA-256, gzip integrity and record count before accepting an hour. [OpenDigger data license](https://open-digger.cn/en/docs/user-docs/data-license)

## Data model and coverage

- `ingestion_ledger` records the archive status, attempt count, checksums, timings, counts and run ID. The managed volume stores the complete compressed archive.
- `bronze` retains Watch, Fork, Pull Request and Issues events, raw payload and quarantined records. An atomic source-hour replacement makes reprocessing safe. The ledger has counts for all observed event types.
- `silver_observations` incrementally replaces only accepted hours with a changed checksum. `silver_events` picks a canonical event by ID across the available hours. The normalized layer keeps no actor fields or free-form event content.
- Gold reports repository activity by UTC archive hour and date, observed PR and issue counts, event types, the latest observed repository name, and comparable-hour star activity. Use `repo_id` to join repository data. Observed star events count WatchEvent actions of `started`. PR merges are included in PR closes. Current repository star totals, net stars, and language are unavailable.
- `mart_data_coverage` includes expected finalized hours, missing and pending hours, and a `validated` publication flag. `mart_pipeline_health` shows publication lag, coverage and ingestion duration. Use matched published UTC hours for growth comparisons.

## Operate and recover

Start with one archive per day. The dev bundle has a paused 04:00 UTC schedule. The production pilot runs daily at 04:00 UTC once enabled after acceptance. Increase cadence only after observing stable execution and quota capacity at the current scale. The two benchmark jobs took about 100 seconds end to end on representative runs, with 496,740,014 and 546,086,931 compressed bytes respectively. See the [benchmark report](reports/benchmark.md) and [implementation report](reports/implementation.md).

```sh
databricks jobs get-run RUN_ID -p DEFAULT -o json
databricks jobs get-run-output TASK_RUN_ID -p DEFAULT -o json
uv run --python 3.12 scripts/verify_pipeline.py gold
```

For a failed transform or publication, inspect task output and the ledger first. Repair or rerun after addressing the error. The publication task runs after dbt tests and writes the accepted checksum to the ledger. If quota is exhausted, wait for the platform to restore compute access before retrying. The plan proposes seven days for raw archives and Bronze, with longer retention for Silver and Gold. Cleanup is pending validation and applies only to project-owned paths and tables.

The AI/BI definition is in `assets/` and the Genie configuration is in `resources/analytics.yml`. Try asking Genie for observed star events by published UTC hour, the top repositories by observed star events, or the number of missing finalized archive hours. The evaluation compares Genie with SQL against curated models.

CI uses the pinned uv lockfile for lint, pytest and dbt parsing. Bundle validation and deployment use local OAuth until an unattended deployment credential is verified. Once deployed, Lakeflow schedules execute on Databricks compute.

## Project retention

The job's `retention_mode` defaults to `preview`. After publication, the retention task reports up to ten completed and published archive hours that reached seven days. Preview only reads the ledger. For an approved cleanup window, run the project job's retention task with `--only retention --params retention_mode=apply`. It checks the project namespace and checksum-addressed path before deleting expired files and the matching Bronze hour. The ledger keeps checksum and coverage evidence. Compact Silver and Gold remain available. Test a preview before any cleanup.

`silver_observations` disables dbt full refresh because its compact history can outlive Bronze. Restore an old hour from its OpenDigger archive if a reconstruction requires an expired Bronze source.
