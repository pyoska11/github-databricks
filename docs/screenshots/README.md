# Databricks UI screenshots

The seven existing PNGs are real captures from the published production Dashboard, Genie space, Lakeflow job, and successful run on 2026-12-15. The Dashboard datasets were refreshed before capture; the capture regions exclude account identity details. The production job was intentionally left unchanged while the model-level DAG is validated in dev.

- `dashboard-overview.png`
- `dashboard-repositories.png`
- `dashboard-trends.png`
- `dashboard-monitoring.png`
- `genie-example.png`
- `lakeflow-job.png`
- `successful-pipeline-run.png`

Dashboard coverage at capture: one published archive hour out of eight expected (12.5%), seven missing hours, and five hours of publication lag. The screenshots show sampled, partial coverage.

The current dev Lakeflow DAG, successful repaired run, and repair history still need capture in the Databricks UI. The connected Playwright browser was navigated to the dev run, but Databricks redirected it to `accounts.cloud.databricks.com/login` (`Login - Databricks`). The API/CLI OAuth profile does not authenticate this browser session. No replacement images were made. Once the connected browser is authenticated, update `lakeflow-job.png` and `successful-pipeline-run.png`, and add `lakeflow-repair-run.png`.
