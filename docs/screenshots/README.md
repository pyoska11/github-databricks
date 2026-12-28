# Databricks UI screenshots

These are real captures from the authenticated Databricks Free Edition UI using Orca's embedded browser. Dashboard and Genie images show the published production resources; Lakeflow images show the production transform job and run. Desktop viewport was 2560×1440. Captures omit credentials and unrelated workspace resources.

- `dashboard-overview.png`, `dashboard-repositories.png`, and `dashboard-monitoring.png` were refreshed on 2026-12-28 from production Dashboard `01f1f882fe41109bba25a125039a4198`. Overview and monitoring show 7 published hours, 310 missing ingestion hours, 0 pending, 0 failed, 318 expected, 2.20% coverage, and latest published hour `2026-12-28-10` UTC. One historical archive is complete in Bronze and awaiting publication by the next scheduled transform.
- `dashboard-trends.png` is an earlier genuine production Dashboard capture from 2026-12-15.
- `genie-example.png` was captured on 2026-12-28 from production Genie space `01f1f88359a8135d9ed9a766d63ff85a`; its 310 missing-hour answer matches independent SQL evaluation case 9 after a case-sensitive status fix.
- `lakeflow-job.png` shows the production transform job `448091958923502` and its four-task graph: `prepare_batch` → `transform_gate` → `dbt_build` → `publish`.
- `successful-pipeline-run.png` shows production run `658692550449924`: all four tasks succeeded; the dbt/Elementary build passed 52/52.
- `lakeflow-repair-run.png` retains the real dev native repair capture described in the implementation report.
- `dbt-output-success.png` and `dbt-output-failure.png` are historical native task captures. `elementary-success.png` is a current production Elementary report; `elementary-failure.png` remains the historical controlled-failure report.

The screenshots show sampled, partial coverage. The Dashboard overview and monitoring pages were refreshed after a scheduled one-archive ingest; that archive remains unpublished until the next scheduled transform.

The two 1600×1000 dbt Output captures were taken on 2026-12-24 in Orca's authenticated embedded browser from native Databricks task pages. `dbt-output-success.png` shows task run `915561680056122` in successful job run `15082858367983` with `PASS=50 WARN=0 ERROR=0 SKIP=0 TOTAL=50`. `dbt-output-failure.png` shows original task run `679813076015348` in job run `1043892686590887`, including the failed `unique_silver_observations` test and `PASS=12 ERROR=1 SKIP=37 TOTAL=50`. The job details sidebar was closed; no identity, credentials, or workspace path is visible.

`elementary-success.png` is a 1920×1080 capture of the stock Elementary OSS HTML report generated on 2026-12-28 from production schema `github_activity.prod_candidate_elementary`, selecting latest invocation `6e3f23da-d8e3-44d2-bd38-6b2b383dbb21`. It shows **34/34 data tests passed** and 11 healthy tables. Report generation used `--disable-samples true`; no credentials or failing-row samples are visible. `elementary-failure.png` is the historical 2026-12-24 controlled-failure report from an isolated dev snapshot, showing **1 failed, 7 passed, 26 skipped** tests. The HTML reports are generated locally with `edr report`; Databricks notebook `displayHTML` previously rendered a blank iframe.
