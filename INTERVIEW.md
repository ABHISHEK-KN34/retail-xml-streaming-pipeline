# Retail XML reconciliation | Portfolio notes

## Resume bullets

- Built a PySpark and Delta Lake pipeline that converts nested retail XML into order, line-item, payment and daily store sales tables, with a Databricks Auto Loader ingestion job and Unity Catalog setup.
- Implemented decimal reconciliation, duplicate detection and exception tracking. Verified that replaying a five-file test dataset preserved ₹1,033.08 in collections while excluding a duplicate and an underpaid order.

## Two-minute walkthrough

Open the sample report. Start with the business question of whether a till retry changes the daily close. Follow ORD-1003 from the XML into two tenders and two line items. Joining both child tables would produce four rows. Aggregating the accepted header counts the sale once.

Show the one-paisa discrepancy in ORD-1004 and its quarantine reason. Then run the pipeline again. Point out the zero new files and unchanged daily totals. Explain why filename tracking alone fails when the store renames a retry.

Finish with the trade-off. Rebuilding a snapshot simplifies recovery and catches late conflicts. It gets expensive as history grows. An incremental version would need to invalidate previously accepted orders when conflicts arrive and recompute affected store-days.

## Evidence to keep separate

The local integration suite verifies the sample data and Delta history. Describe cloud deployment as configured until a workspace run succeeds. Add job history, a redacted screenshot and measured input volume, runtime and cluster configuration before claiming cloud performance.
