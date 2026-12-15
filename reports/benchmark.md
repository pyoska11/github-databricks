# Phase 0 benchmark

Measured 2026-12-15 UTC on Databricks Free Edition. This benchmark uses the isolated `github_activity.benchmark` schema and the `github_activity_phase0/dev` bundle. The existing `DEFAULT` OAuth profile and warehouse `956f28a1a104215e` were used. The workspace had two existing Olist jobs and the `olist_project` catalog. All benchmark writes target project resources.

## Capability checks

- CLI 1.31.0, uv 0.10.6, system Python 3.9.6, uv Python 3.12.12, and SDK 0.176.0. `databricks auth profiles` validated DEFAULT. `auth describe` and the SDK identified CLI OAuth backed by the OS keyring. `current-user me`, `jobs list`, `warehouses list`, and `catalogs list` all succeeded.
- The existing serverless warehouse returned 1 for `SELECT 1` via Statement Execution with `wait_timeout: 10s`, statement `01f1f87e-4e39-1774-a6ce-69f00b31e7b3`.
- `databricks catalogs create` returned a missing metastore storage root error. The warehouse executed `CREATE CATALOG IF NOT EXISTS github_activity` using Databricks default storage, statement `01f1f87e-6aea-18ad-99e7-858d4d6b493f`. `databricks schemas create` and `databricks volumes create` then succeeded. The notebook wrote and read both a volume file and a managed Delta table. [Default storage](https://docs.databricks.com/aws/en/storage/default-storage)
- `databricks genie list-spaces` and `WorkspaceClient(profile="DEFAULT").genie.list_spaces()` both returned an empty response object. This verifies API listing access. Space creation and query behavior require separate tests.
- `databricks bundle validate -t dev -p DEFAULT` and `databricks bundle deploy -t dev -p DEFAULT` succeeded. Deployment `1443727718764481` created Lakeflow Job `682632840841683`.
- Free Edition limits include serverless-only compute, restricted outbound domains, one 2X-Small warehouse, five concurrent job tasks per account, and compute shutdown on fair-usage exhaustion. GitHub Actions standard runners are free on public repositories, but GitHub-to-Databricks OIDC setup requires account-level federation APIs, which Free Edition excludes. Workspace service-principal and token-management list calls returned empty lists. Native scheduled jobs with direct download are the path under test. [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) · [GitHub Actions billing](https://docs.github.com/en/actions/concepts/billing-and-usage) · [Databricks GitHub federation](https://docs.databricks.com/aws/en/dev-tools/auth/provider-github)

## Upstream and first download

The OpenDigger endpoint publishes gzip-compressed newline-delimited JSON using `YYYY-MM-DD-H.json.gz`, with a matching `.manifest.json`. Hours below are UTC. The manifest records creation time, event count, compressed size, SHA-256, and minute-level segment details. The creation timestamps indicate roughly three minutes after each measured hour ended. This is an observation from the manifest rather than a measured publication SLA. A lookup using `2026-12-15-07` initially returned 404 while `2026-12-15-7` returned a manifest whose internal hour is zero-padded. The hour 10 manifest returned 404 at roughly 11:55 UTC. [OpenDigger source documentation](https://open-digger.cn/en/docs/user-docs/data-sources/github) · [Manifest announcement](https://open-digger.cn/en/blog/2026-12-04-github-hourly-archive)

| UTC hour | Manifest created | Events | Compressed bytes | SHA-256 |
| --- | --- | ---: | ---: | --- |
| 2026-12-14 12:00 | 13:02:58.563 | 736,894 | 496,740,014 | `7694c6a1d819fc15e20daefd6c2d39bfe75df587bf89451f31b6d24a435d166b` |
| 2026-12-15 07:00 | 08:02:58.536 | 760,225 | 546,086,931 | `8af2de21464f1122f2f8e28e2bc02d1edbef9ccc0933f4529c921bc5bcb2ec99` |
| 2026-12-15 09:00 | 10:03:03.211 | 772,407 | 550,596,491 | `2d30d1357be21113bdf600c4d8685802453c31b146c9b873661d37b4e58afeaa` |

The first serverless run `422133611849682` (task `754254649649896`) got HTTP 200 from both endpoints. It streamed directly to the volume in bounded chunks, matched the manifest SHA-256 and compressed byte count, and verified the gzip by reading it to EOF. The expanded byte count was 2,329,830,898. A local upload was unnecessary. Bronze projects selected fields for Watch, Fork, Pull Request, and Issues events. The complete compressed input is in the benchmark volume.

| Time recorded in notebook | Seconds |
| --- | ---: |
| Manifest fetch and download into volume | 3.59 |
| SHA-256 and gzip validation | 5.97 |
| Spark parse and event-type count | 11.43 |
| Bronze Delta write, including source rescan | 11.62 |
| Total notebook, including smoke checks and Spark startup overhead | 52.98 |

| Event type | Rows |
| --- | ---: |
| CommitCommentEvent | 789 |
| CreateEvent | 41,857 |
| DeleteEvent | 20,875 |
| DiscussionEvent | 173 |
| ForkEvent | 4,823 |
| GollumEvent | 351 |
| IssueCommentEvent | 69,737 |
| IssuesEvent | 60,452 |
| MemberEvent | 1,712 |
| PublicEvent | 2,707 |
| PullRequestEvent | 158,214 |
| PullRequestReviewCommentEvent | 10,592 |
| PullRequestReviewEvent | 41,596 |
| PushEvent | 283,526 |
| ReleaseEvent | 18,242 |
| WatchEvent | 21,248 |
| Total | 736,894 |

Lakeflow reported 63.659 seconds of wall time for the first Bronze job, including 3 seconds of task setup and 60 seconds of task execution. Setup is the Jobs API measurement. It does not isolate the full Spark session startup from other notebook overhead. The job-scoped `system.billing.usage` lookup returned no records at benchmark time (statement `01f1f87f-137f-1f6e-b69b-eec69ea7c512`), so DBUs and actual worker compute time are unavailable.

## First transformation and correction

The native dbt task used adapter 1.13.1, dbt Core 1.12.7, Databricks-managed Run As authentication, and the existing warehouse. Runs were started with `databricks bundle run -t dev -p DEFAULT --no-wait` and monitored via `databricks jobs get-run` and `databricks jobs get-run-output`. [Native dbt task](https://docs.databricks.com/aws/en/jobs/tasks/dbt)

- Run `459494883647375`, task `923783486167461`. Both models built (dbt reported 14.93 seconds). Five tests passed and one failed in the 2.39-second test stage. The warehouse confirmed the seven null repository IDs belonged to ForkEvent rows (statement `01f1f87f-005e-15af-a5ea-0b77118c6247`). The original run was canceled when the platform requested an automatic retry.
- Deployment version 3 added a queryable quarantine view, retained suspect rows in Bronze, filtered invalid keys and event timestamps from Silver, added an independent Bronze-to-Silver check, and set explicit task retry limits. It also normalized the single-digit hour URL issue before the next download.
- Corrected run `239370979985533`, task `129053325039068`, succeeded. dbt built three models in 8.19 seconds and passed all seven tests in 2.78 seconds. The job took 55.118 seconds, with 2 seconds of task setup and 52 seconds of task execution. The first Bronze job and corrected dbt job took 118.777 seconds of combined job wall time across the two successful runs. The failed trial, intervening debug time, and warehouse idle time are excluded.
- The warehouse confirmed seven quarantined rows with reason `missing_repo_id` (statement `01f1f87f-3fa2-1fc7-9681-cd9bb09fba62`). Bronze has 244,737 rows and Silver has 244,730 unique eligible events. Gold has 72,888 rollup rows summing to 244,730 events. Delta active data sizes from the SDK snapshot were 3,966,501 bytes for Bronze, 3,960,288 for Silver, and 340,193 for Gold. These sizes exclude archive files, Delta history, and the quarantine view.

## Reproduce the isolated benchmark

Run these commands from the directory reported by `pwd` at the repository root. Capture the output of each run and wait for completion before submitting the next one.

```sh
cd benchmarks/phase0
databricks bundle validate -t dev -p DEFAULT
databricks bundle deploy -t dev -p DEFAULT
databricks bundle run -t dev -p DEFAULT benchmark
databricks bundle run -t dev -p DEFAULT --params hour=2026-12-15-07 benchmark
```

```sh
databricks jobs get-run RUN_ID -p DEFAULT -o json
databricks jobs get-run-output TASK_RUN_ID -p DEFAULT -o json
uv run --python 3.12 benchmarks/phase0/snapshot.py
```

Capture the SDK snapshot before and after replay and compare the `.counts.rows` for each table. Each group includes a count, distinct IDs or summed activity, and a fingerprint computed from the projected row contents.

## Replay

Replay run `435422305389678` finished successfully in 98.979 seconds. The Bronze task `583672156459087` reported 3 seconds of setup and 42 seconds of execution. Its HTTP download, integrity validation, Spark parse/count, and Bronze write took 3.25, 6.34, 8.99, and 11.38 seconds respectively. The dbt task `902795906825913` reported 2 seconds of setup and 50 seconds of execution. The dbt model build took 7.34 seconds and all seven tests passed in 2.54 seconds.

The SDK snapshots [before replay](benchmark-before.json) and [after replay](benchmark-replay.json) have identical per-hour and per-type counts, distinct event IDs or aggregate event counts, and content fingerprints for all three layers. Gold remained at 244,730 events. This comparison ignores SQL execution IDs and physical file details, which can change when Delta rewrites data.

## Second finalized hour

Run `133808992351158`, Bronze task `991933430621766`, downloaded the 07:00 UTC archive directly with HTTP 200 for the manifest and archive. SHA-256 matched and gzip validation expanded 546,086,931 bytes to 2,502,844,727 bytes. The parse counted 760,225 events, including 31,235 Watch, 5,331 Fork, 151,936 Pull Request, and 57,230 Issues events. It also counted 284,391 Push events, which the benchmark excludes from Bronze.

| Step | Seconds |
| --- | ---: |
| Manifest and archive download into volume | 4.41 |
| SHA-256 and gzip validation | 6.59 |
| Spark parse and event-type count | 10.18 |
| Bronze Delta write | 11.41 |
| Total notebook | 38.42 |
| Lakeflow Bronze setup | 2 |
| Lakeflow Bronze execution | 45 |

The second-hour pipeline succeeded in 101.664 seconds. dbt task `835763260587043` reported 2 seconds of setup and 50 seconds of execution. The models built in 7.71 seconds and all seven tests passed in 2.51 seconds. Across both hours, Bronze retained 490,469 rows, Silver retained 490,441 unique eligible events, and Gold reconciled to 490,441 events across 141,101 rollup rows. The two-hour Delta data sizes were 7,849,777 bytes (Bronze), 8,132,761 bytes (Silver), and 660,617 bytes (Gold). See the [two-hour SQL snapshot](benchmark-two-hours.json) for statement IDs and counts by hour and event type.

## Scale decision

The recommended initial pilot is **one archive per day, at most one per run**, with the schedule paused during dev validation. This is partial coverage. The measured hours totaled 1,042,826,945 compressed bytes. Treat roughly 0.5 GB of archive storage per selected hour and about 100 seconds of end-to-end job wall time as pilot sizing estimates. Neither a sustained daily quota nor full coverage can be inferred from two hours. Observe daily runs and explicit gaps before testing four per day, then six, twelve, and twenty-four. Leave PushEvent out of Bronze during the pilot. No quota errors appeared in the benchmark runs.
