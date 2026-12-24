# Databricks UI screenshots

These PNGs are real captures from the published production Databricks Dashboard and Genie space, plus the authenticated dev Lakeflow UI. The four Dashboard pages and Genie example were captured from production on 2026-12-15. The Lakeflow job graph and successful run screenshots were refreshed from the authenticated dev UI on 2026-12-24 through Orca's embedded browser in a 1024-wide iPad Pro viewport, then cropped only to remove empty background below the captured content. They exclude account identity details and workspace resource paths.

- `dashboard-overview.png`
- `dashboard-repositories.png`
- `dashboard-trends.png`
- `dashboard-monitoring.png`
- `genie-example.png`
- `lakeflow-job.png`
- `successful-pipeline-run.png`
- `dbt-output-success.png`
- `dbt-output-failure.png`

Dashboard coverage at the production capture: one published archive hour out of eight expected (12.5%), seven missing hours, and five hours of publication lag. The screenshots show sampled, partial coverage; production remains paused at one published hour.

The Lakeflow job screenshot (1024×520) shows the compact dev transform job `201524833587084` Tasks tab with the 4-node graph `prepare_batch` → `transform_gate` → `dbt_build` → `publish`. The job-details sidebar was closed and the categorical task labels were left readable without workspace paths. The successful run screenshot (1024×600) shows all 4 tasks succeeded in scheduled run `15082858367983`, the 02:15 UTC run on 2026-12-24 that validated and published hours `2026-12-23-22` and `2026-12-23-23` in one frozen batch. The List tab was captured with the job-details sidebar closed and no Resource or workspace-path column.

These captures supersede the earlier 2026-12-24 captures of the 18-task split transform job and run `708964258386732`. The latest verified cloud evidence is in `README.md` and `reports/implementation.md`.

The two 1600×1000 dbt Output captures were taken on 2026-12-24 in Orca's authenticated embedded browser from native Databricks task pages. `dbt-output-success.png` shows task run `915561680056122` in successful job run `15082858367983` with `PASS=50 WARN=0 ERROR=0 SKIP=0 TOTAL=50`. `dbt-output-failure.png` shows original task run `679813076015348` in job run `1043892686590887`, including the failed `unique_silver_observations` test and `PASS=12 ERROR=1 SKIP=37 TOTAL=50`. The job details sidebar was closed; no identity, credentials, or workspace path is visible.

`elementary-success.png` and `elementary-failure.png` are 1920×1080 captures of the stock Elementary OSS HTML report generated from isolated dev POC metadata and opened directly in Orca's browser. They show the passing invocation and the controlled fail/skip invocation respectively. The report contains only POC model/test names and no sampled rows. A separate Databricks notebook `displayHTML` attempt executed successfully but rendered a blank visible iframe, so these screenshots document the direct local HTML report path rather than a Databricks notebook embed.
