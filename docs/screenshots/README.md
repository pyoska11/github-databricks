# Databricks UI screenshots

These PNGs are real captures from the published Databricks Dashboard, Genie space, and Lakeflow UI. The four Dashboard pages and Genie example were captured from production on 2026-12-15. The Lakeflow job and run screenshots were captured from the authenticated dev UI on 2026-12-22 through Orca's embedded browser. They exclude account identity details and workspace resource paths.

- `dashboard-overview.png`
- `dashboard-repositories.png`
- `dashboard-trends.png`
- `dashboard-monitoring.png`
- `genie-example.png`
- `lakeflow-job.png`
- `successful-pipeline-run.png`

Dashboard coverage at the production capture: one published archive hour out of eight expected (12.5%), seven missing hours, and five hours of publication lag. The screenshots show sampled, partial coverage; production remains paused at one published hour.

The Lakeflow job screenshot shows the compact manifest-derived 16-task dev graph on the Tasks tab. The successful run screenshot shows all 16 tasks succeeded in run `66629452852813`, the scheduled `PERIODIC` run that ingested and published UTC hour `2026-12-22-07` in 310.9 seconds. The task-list capture hides the Resource column and omits the job details sidebar, so recent workspace paths and account identity are not included.

These two Lakeflow images predate the 2026-12-23 split orchestration: dev now runs an hourly `:50` ingest job (`841207157706783`, 3 tasks) and a gated four-hourly `:15` transform job (`201524833587084`, 18 tasks) with candidate validation and scoped retention. The Orca browser profile still landed on the Databricks sign-in page when checked after the Orca restart at `2026-12-24T01:27Z`, so refreshed split-job screenshots were not captured and no image was fabricated. The latest verified cloud evidence is in `README.md` and `reports/implementation.md`.
