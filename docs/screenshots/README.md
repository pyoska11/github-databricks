# Databricks UI screenshots

These PNGs are real captures from the published Databricks Dashboard, Genie space, and Lakeflow UI. The four Dashboard pages and Genie example were captured from production on 2026-12-15. The Lakeflow job and run screenshots were captured from the authenticated dev UI on 2026-12-16. They exclude account identity details and workspace resource paths.

- `dashboard-overview.png`
- `dashboard-repositories.png`
- `dashboard-trends.png`
- `dashboard-monitoring.png`
- `genie-example.png`
- `lakeflow-job.png`
- `successful-pipeline-run.png`
- `lakeflow-repair-run.png`

Dashboard coverage at capture: one published archive hour out of eight expected (12.5%), seven missing hours, and five hours of publication lag. The screenshots show sampled, partial coverage.

The Lakeflow job screenshot shows the manifest-derived 27-task dev graph. The successful run screenshot shows all 27 tasks succeeding after repair. The repair timeline shows the controlled Bronze validation failure, task retries, successful reruns, publication, and retention preview. The relevant run is `1072963352905360`; the final native repair is `521325142453945`.
