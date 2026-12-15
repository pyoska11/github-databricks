# GitHub Activity Lakehouse

Read `PLAN.md` and `reports/implementation.md` before work. Confirm the latest Lakeflow run and deployment before retrying a command or proceeding after an interrupted session.

- Use the Databricks CLI and SDK with OAuth profile `DEFAULT` and the existing SQL warehouse. Default deployments to `dev`. Keep all writes scoped to the `github_activity` catalog, project bundle paths, and project jobs.
- Preserve all Olist data, resources, and schedules. Keep work within Databricks Free Edition and maintain the benchmark-approved cap of one archive per run.
- Verify actual task runs and warehouse statements. Record run IDs, test totals, and coverage in `reports/implementation.md`, then update verified checkboxes in `PLAN.md`.
- Keep production schedules paused until the acceptance gates and quota review are complete. Stop retrying on quota errors. Preserve the ledger so a later run can safely resume.
- Keep commands and reports free of OAuth tokens, caches, or credentials. Use APIs to inspect the workspace and document the exact error if a feature requires the UI.
