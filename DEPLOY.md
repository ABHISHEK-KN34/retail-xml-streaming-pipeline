# Databricks development deployment

Use a dedicated demo catalog. The job replaces the five derived tables on each run. Keep production data out of this namespace.

1. Use a Unity Catalog enabled workspace and a dedicated classic cluster with a Spark 4 runtime, notebook workspace files and permission to attach. The bundle uses the cluster's built-in Spark and Delta libraries. Keep the local Python requirements off the cluster.
2. Run [00_setup.sql](notebooks/00_setup.sql) as an authorized catalog owner. For an existing dedicated catalog, substitute its name throughout setup and override the bundle catalog variable. Grant the job identity catalog and schema usage, table creation and modification, read access to landing, and read/write access to state. Restrict raw tables and checkpoints. The optional analyst grants in the script apply to Gold.
3. Upload only the two XML files under data/inbox to `/Volumes/retail_demo/bronze/landing/`. Use unique immutable names. Keep state separate. The bundle excludes sample data.
4. Authenticate the Databricks CLI for the target workspace. Set the existing cluster ID and run from the project root in PowerShell.

```powershell
$env:BUNDLE_VAR_cluster_id = "<cluster-id>"
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev reconcile
```

5. Verify the first run using the queries below. Upload both example XML files and a renamed copy of the first order, then run the job again. Expect the totals in the README. Schedule the job at your preferred interval for repeated bounded runs.

```sql
SELECT * FROM retail_demo.gold.daily_store_sales ORDER BY event_date, store_id;
SELECT reason, count(*) FROM retail_demo.silver.quarantine GROUP BY reason;
DESCRIBE HISTORY retail_demo.gold.daily_store_sales;
SELECT * FROM retail_demo.gold.daily_store_sales VERSION AS OF 0;

-- Expect zero rows. Aggregate each child table before joining.
WITH items AS (
  SELECT order_id, sum(line_total) AS billed
  FROM retail_demo.silver.line_items GROUP BY order_id
), payments AS (
  SELECT order_id, sum(amount) AS paid
  FROM retail_demo.silver.payments GROUP BY order_id
)
SELECT o.order_id, o.grand_total, i.billed, p.paid
FROM retail_demo.silver.orders o
LEFT JOIN items i USING (order_id)
LEFT JOIN payments p USING (order_id)
WHERE NOT (o.grand_total <=> i.billed) OR NOT (o.grand_total <=> p.paid);
```

## Recovery

Keep the checkpoint and Bronze table together. A failed job may have committed Bronze already. Rerun with the same checkpoint to complete derived tables. Investigate exceptions by file hash and position. A corrected invalid order can arrive under a new file name. Two conflicting valid versions require an explicit resolution policy before publication. Never edit the landing file in place. Delta time travel depends on history and retained data files.

The bundle and Unity Catalog setup require workspace validation. Local integration tests exercise the shared transformation code and local Delta adapter only.
