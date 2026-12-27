# Retail sales | How a retry keeps one row per sale

[Project overview](README.md) · [Pipeline definition](adf/PL_Main.json) · [Delta logic](notebooks/lake.py) · [Recovery example](src/recovery.py)

**Question.** A store changes sale `S001` from 100.00 to 125.00 after the daily report has closed. The next load fails before the checkpoint is saved. What should the report show after a retry?

**Expected answer.** One sale worth 125.00 on its original business date. The complete example ends with **8 sales worth 597.23**. The numbers below come from the synthetic files. The diagram describes the Azure design.

## 1. Follow the data

Follow the numbered steps down each panel. Side branches show controls, exceptions and recovery. The architecture describes the intended deployment. Sample results use synthetic records.

### 1. Extract a bounded sales window

[![Extract a bounded sales window, steps 1 to 5](workflow-1.svg)](workflow-1.svg)

[Open full size](workflow-1.svg) · [Read the code](adf/PL_Main.json)

### 2. Validate and merge sales

[![Validate and merge sales, steps 6 to 10](workflow-2.svg)](workflow-2.svg)

[Open full size](workflow-2.svg) · [Read the code](notebooks/lake.py)

### 3. Reconcile revenue and recover

[![Reconcile revenue and recover, steps 11 to 15](workflow-3.svg)](workflow-3.svg)

[Open full size](workflow-3.svg) · [Read the code](src/recovery.py)

<details>
<summary>Read all 15 steps as text</summary>

1. **ReadCheckpoint** — Read the last successful watermark from Azure SQL. *State* — A failed batch must leave this timestamp unchanged for the next attempt.
2. **ReadUpper** — Read the maximum modification time from SQL Server through the integration runtime. *Bound* — Fix the upper bound before the copy so later changes wait for the next run.
3. **Eligible upper bound?** — Require a value above the initial sentinel and at least the saved watermark. *No • skip* — The copy branch stays idle. Investigate a source maximum that moved backwards.
4. **Select the overlap** — Read from 48 hours before the watermark through the upper bound, inclusive. *Late sales* — Equal bounds still allow a reread. Older corrections require a controlled backfill.
5. **ADF Copy to ADLS Gen2** — The self-hosted runtime lands Parquet files under a Bronze run ID. *Handoff* — Pass the input path and ADF rowsCopied to the Databricks notebook.
6. **Bronze count matches?** — Read the Parquet schema and compare the input count with ADF. *No • stop* — Check the copy logs and run path. Do not commit a partial extract.
7. **Validate sale fields** — Check IDs, category, business date, timestamp and decimal amount. *Quarantine* — Route invalid values to Delta by run ID. A bad modification time blocks checkpointing.
8. **Reconcile the input** — Verify that valid plus rejected equals raw and enforce the rejection limit. *No • stop* — Inspect malformed S005 in the first file and negative S008 in the second.
9. **Compare sale versions** — Use sale ID, modification time and row hash to detect conflicting versions. *Conflict* — Different values at the same time stop the run. Exact duplicate S006 counts once.
10. **Merge Delta Silver** — Write distinct versions to the ledger. Insert new IDs or update newer sales. *Correction* — S001 changes from 100.00 to 125.00. Its original business date stays unchanged.
11. **Aggregate daily Gold** — Group current Silver by business date and product category. *Reporting* — A late edit changes the original sales day. Avoid grouping by the modification day.
12. **Counts and sums agree?** — Check one row per sale and reconcile Silver with Gold. *No • stop* — Preserve the checkpoint. Replay the same interval and rebuild Gold from current Silver.
13. **Write the audit** — Save run metrics and return the notebook result to ADF. *Monitoring* — Compare copied, rejected and accepted counts. Review failed ADF runs and watermark age.
14. **CommitWatermark** — After notebook success, save the fixed upper bound in Azure SQL. *Recovery* — If this write fails, repeat from step 01. The version check protects already merged sales.
15. **Verify replay behavior** — The local SQLite example simulates a failure before the checkpoint. *Sample result* — Rollback preserves 5 sales. Retry produces 8 worth 597.23. A replay leaves both unchanged.

</details>

1. **Bound the extract.** [PL_Main](adf/PL_Main.json) reads the last successful timestamp and the source maximum. It includes the previous 48 hours to catch late updates. A lower source maximum needs investigation. A correction outside the overlap needs a controlled backfill.
2. **Land the input.** The integration runtime reads SQL Server and ADF writes Parquet under a new Bronze run ID. [The notebook](notebooks/etl.py) checks the copied row count and validates keys, category, date, timestamp and amount.
3. **Resolve versions.** A repeated sale ID with a newer timestamp is a correction. Equal timestamps with different payloads raise `DQ_CONFLICT`. The version ledger catches conflicts even after a newer sale arrived.
4. **Publish and checkpoint.** Rebuild daily Gold from current Silver. Compare record counts and amounts, then commit the checkpoint through [control.sql](sql/control.sql). A failed notebook leaves the old checkpoint available for retry.

## 2. Reconcile the example by hand

[Initial file](data/full.csv) · [Changes](data/incremental.csv) · [Expected Silver](examples/silver.csv)

| Event | Effect on current sales | Amount change |
|---|---:|---:|
| Initial 7 lines, including a duplicate S002 and malformed S005 | 5 | +432.24 |
| S001 changes from 100.00 to 125.00 | 0 | +25.00 |
| S006 appears twice with the same values | +1 | +30.00 |
| S007 arrives | +1 | +60.00 |
| S005 arrives with a valid amount | +1 | +49.99 |
| S008 has a negative amount | 0 | 0.00 |
| **Final snapshot** | **8** | **597.23** |

The cloud overlap may read more input lines than these two CSV files. The final unique sales and total are the controls. `business_date` determines the reporting day. `last_modified` determines which version wins.

## 3. Read the implementation

The following extract from [merge_events](notebooks/lake.py) assumes the conflict check has succeeded and `winners` contains one row per sale.

```python
(DeltaTable.forName(spark, target).alias("t")
 .merge(winners.alias("s"), "t.sale_id = s.sale_id")
 .whenMatchedUpdateAll(condition="s.last_modified > t.last_modified")
 .whenNotMatchedInsertAll()
 .execute())
```

A repeated S001 at the same timestamp cannot add another 125.00. A January 3 correction to a January 1 sale changes the January 1 total. The following Spark SQL checks the aggregate after selecting the project schema.

```sql
SELECT business_date, product_category,
       COUNT(*) AS sales, SUM(amount) AS revenue
FROM silver
GROUP BY business_date, product_category
ORDER BY business_date, product_category;
```

## 4. Failure and recovery

| Point in the [local recovery drill](src/recovery.py) | Published sales | Total | Checkpoint |
|---|---:|---:|---|
| Full load | 5 | 432.24 | Jan 2, 2025 12:00 |
| Simulated failure before commit | 5 | 432.24 | Jan 2, 2025 12:00 |
| Retry | 8 | 597.23 | Jan 3, 2025 12:00 |
| Same immutable file again | 8 | 597.23 | Unchanged |

SQLite rolls back a single transaction. Azure commits to different services separately. A Silver write can survive a later failure. Replaying the bounded input and rebuilding Gold repairs that state before the checkpoint advances.

## 5. What to inspect

- **Execution plan.** Look for the sale-key window, exchange and aggregation by day and category. Compare input bytes and shuffle volume when changing the overlap.
- **Monitoring.** Compare ADF rows copied with Bronze reads, rejection rate, Gold totals and the last successful checkpoint. [Alert design](infra/README.md) and [query benchmark](evidence/README.md) cover different layers.
- **Deletes.** The separate [CDC example](src/cdc.py) uses sequence numbers and a soft-delete flag. The timestamp query alone cannot discover a deleted source row. See [change events](data/changes.csv) and [reporting mart](sql/star.sql).

**Interview takeaway.** Re-reading a bounded interval is safe because the merge chooses the newest valid version and the report is rebuilt from current state.
