# Databricks UI screenshots

These PNGs are real captures from the published Databricks Dashboard, Genie space, and Lakeflow UI. The four Dashboard pages and Genie example were captured from production on 2026-12-15. The Lakeflow job graph and successful run screenshots were refreshed from the authenticated dev UI on 2026-12-24 through Orca's embedded browser in a 1024-wide iPad Pro viewport, then cropped only to remove empty background below the captured content. They exclude account identity details and workspace resource paths.

- `dashboard-overview.png`
- `dashboard-repositories.png`
- `dashboard-trends.png`
- `dashboard-monitoring.png`
- `genie-example.png`
- `lakeflow-job.png`
- `successful-pipeline-run.png`

Dashboard coverage at the production capture: one published archive hour out of eight expected (12.5%), seven missing hours, and five hours of publication lag. The screenshots show sampled, partial coverage; production remains paused at one published hour.

The Lakeflow job screenshot shows the split transform job `201524833587084` Tasks tab with its manifest-derived 18-task graph: `schedule_guard` → `prepare_batch` → `transform_gate` → ten native `build_<model>` tasks plus `cross_model_validation` → `validate_candidate` → `publish` → `refresh_published_models` and `retention`. The graph was fitted to the narrow viewport so all 18 nodes are visible. The successful run screenshot shows all 18 tasks succeeded in scheduled run `708964258386732`, the 00:15 UTC run on 2026-12-24 that validated and published hours `2026-12-23-18` through `2026-12-23-21` in one batch. The List tab was captured with the job-details sidebar closed and no Resource or workspace-path column, so recent workspace paths and account identity are not included.

These captures supersede the earlier 2026-12-22 screenshots of the compact 16-task dev job and run `66629452852813`. The latest verified cloud evidence is in `README.md` and `reports/implementation.md`.
