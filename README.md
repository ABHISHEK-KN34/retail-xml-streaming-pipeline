# Retail XML reconciliation with PySpark and Delta Lake

**Can a store resend yesterday’s transactions without inflating today’s sales?** This project turns nested XML receipts into daily store totals and explains every excluded record. The demo covers a retry, a split payment across card and UPI, and a payment short by ₹0.01.

[View the sample report](examples/sales.html) · [Deployment guide](DEPLOY.md) · [Interview notes](INTERVIEW.md)

```mermaid
flowchart LR
  A[XML landing volume] -->|Auto Loader| B[(Bronze documents)]
  B --> C{Validate and reconcile}
  C -->|Invalid or repeated| Q[(Quarantine)]
  C -->|Unique and balanced| O[(Orders)]
  C --> L[(Line items)]
  C --> P[(Payments)]
  O --> G[(Daily store sales)]
```

## Run the demo

Use Python 3.12 and JDK 17 with JAVA_HOME set. From the repository root in PowerShell, run

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m retail.local
```

On macOS or Linux, activate the environment with `source .venv/bin/activate`. On Windows, you can also run `.venv\Scripts\python.exe` directly. A warning about winutils may appear. The local writer uses delta-rs and needs no Hadoop executable.

The first run produces **₹587.08** across two orders. Now simulate a second arrival.

```powershell
Copy-Item examples/demo*.xml data/inbox/
Copy-Item data/inbox/retail_txn_0001.xml data/inbox/demo_retry.xml
python -m retail.local
python -m retail.local
python -m retail.report
Start-Process sales.html
```

| Verified local result | First load | Second load | Replay |
|---|---:|---:|---:|
| New XML documents | 2 | 3 | 0 |
| Accepted orders | 2 | 3 | 3 |
| Line items | 3 | 5 | 5 |
| Payments | 2 | 4 | 4 |
| Quarantined records | 0 | 2 | 2 |
| Collected including tax | ₹587.08 | ₹1,033.08 | ₹1,033.08 |

The split payment contributes ₹446 once. Its timestamp is 20:15 UTC on September 26, which falls on September 27 in India. The underpaid order and one copy of ORD-1001 are excluded. The included report is a static export of the five-file scenario. Download the HTML to view it outside GitHub.

## Design decisions

- **Bronze** stores one UTF-8 XML document per row with a SHA-256 digest and source. The local runner checks immutable file names. Databricks uses checkpointed Structured Streaming with Auto Loader in binary file mode and an AvailableNow trigger. Whole documents preserve empty and malformed envelopes for inspection.
- **Silver** parses `Transactions/Transaction` with Spark's native `from_xml`. It validates identity, timestamp with offset, positive quantities, nonnegative line amounts, INR tenders and every declared total. Amounts use fixed-point decimals, with reconciliation in integer paise. The supported example is [here](data/inbox/retail_txn_0001.xml). The older TransactionID/StoreID format lacks the required fields and goes to quarantine.
- **Replay policy** assumes globally unique order IDs. Equal business payloads keep the first source by lexical path, hash and position. The retry can sort before the original. All valid versions of a conflicting ID are withheld until investigated. Invalid rows never win. Each rejected row carries its first failure reason and a link to Bronze.
- **Gold** groups accepted order headers by store ID and Indian business date. Joining items directly to payments would multiply amounts on split tenders. Merchandise less discounts plus tax equals collected INR. Refunds, cancellations and foreign currencies are outside this contract.
- **Privacy** keeps raw customer details in restricted Bronze. Silver projects the customer ID only. Gold contains store-level metrics. Use synthetic data locally.

## Inspect and test

```powershell
python -m pytest -q
ruff check .
ruff format --check .
python -c "from deltalake import DeltaTable; print(DeltaTable('lakehouse/gold/daily_store_sales',version=0).to_pyarrow_table(engine='datafusion').to_pylist())"
```

Tests use temporary Delta tables. They cover time travel, repeat processing, changed filenames' contents, multi-order documents, invalid XML, overspecified precision, invalid quantities, mixed currencies, conflicting orders and the exported report. GitHub Actions runs these checks on pushes and pull requests.

## Operating limits

The landing step is incremental. Silver and Gold rebuild from the Bronze snapshot after ingestion, so late orders and conflicting versions can change historical dates. Replays produce equivalent rows and new Delta versions. Each table commits separately. Run one writer and consume outputs only after the job succeeds. Rerun after a partial failure.

The local adapter collects small fixtures on the driver. Databricks writes distributed DataFrames. For larger histories, track affected IDs, merge order changes and recompute affected store-days, including the old date of a corrected order. Benchmark before making throughput claims. Raw XML preserves additional fields for future schema changes. Promote new fields deliberately through the parser, tests and a Delta migration.
