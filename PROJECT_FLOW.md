# Retail sales | How a retry keeps one row per sale

[Project overview](README.md) · [Pipeline definition](adf/PL_Main.json) · [Delta logic](notebooks/lake.py) · [Recovery example](src/recovery.py)

**Question.** A store changes sale `S001` from 100.00 to 125.00 after the daily report has closed. The next load fails before the checkpoint is saved. What should the report show after a retry?

**Expected answer.** One sale worth 125.00 on its original business date. The complete example ends with **8 sales worth 597.23**. The numbers below come from the synthetic files. The diagram describes the Azure design.

## 1. Follow the data

[![Azure Retail Data Migration flowchart with decisions and recovery paths](workflow.svg)](workflow.svg)

[Open the full-size flowchart](workflow.svg) · [adf/PL_Main.json](adf/PL_Main.json) · [notebooks/lake.py](notebooks/lake.py) · [src/recovery.py](src/recovery.py)

Diamonds show decisions, cylinders show storage and dashed arrows show retry paths. This design uses synthetic examples. Managed cloud services require separate validation.

Run `python tests/test_workflow_output.py` from the repository root to check the SQL results below against fresh synthetic data.

### Storage and consumers

The source maximum may equal the previous checkpoint. A 48-hour overlap can still capture a correction. The local recovery example uses two files and SQLite. The separate CDC example applies an additional change set to a fresh in-memory snapshot.

ADF uses a self-hosted integration runtime to reach SQL Server. A 48-hour overlap brings late corrections back into the next extract. UC means Unity Catalog. T stands for {catalog}.{schema}. The configured ADLS Gen2 root {lake_root} can be an address such as abfss://data@demo.dfs.core.windows.net/retail. Delta tables store Parquet data with a transaction log. Their physical paths depend on the catalog configuration.

| Handoff | Writer | Location and format | Reader and purpose |
|---|---|---|---|
| Source | Sales application | SQL Server dbo.sales · relational rows | ADF reads MAX(last_modified) and the previous successful upper bound to select the window. |
| Bronze | ADF Copy via SHIR | {lake_root}/bronze/{run_id}/ · ADLS Parquet | Databricks compares the file row count to rowsCopied, then parses dates and decimal amounts. |
| Rejects | Databricks validation | {lake_root}/quarantine/{run_id} · Delta | Reviewers can inspect original fields and rejection reasons. Quality gates can block publication. |
| Versions | Databricks insert-only merge | T.event_versions · Delta with key, timestamp and row hash | The next run compares hashes before merging. Conflicting values at the same version stop the load. |
| Silver | PySpark ranking and Delta MERGE | T.silver · Delta by sale_id | Databricks rereads the entire current table. A newer S001 replaces 100.00 with 125.00. Equal or older versions leave the row unchanged. |
| Gold | Databricks aggregation | T.gold_daily · Delta overwrite by business_date and product_category | A proposed BI report reads record_count and total_amount. The retry yields eight sales worth 597.23. Replay leaves those totals unchanged. |
| Audit | Databricks notebook | {lake_root}/audit/{run_id} · JSON | Operations can inspect the run metrics. ADF receives a separate notebook result. |
| Checkpoint | ADF CommitWatermark | Azure SQL dbo.watermark · last successful upper bound | ADF uses this value on the next run. A failure before commit leaves the previous bound in place. |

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

**Expected Delta effect** · Sale S001 becomes 125.00. Replaying it leaves one sale. This excerpt requires a configured Spark session and was not run in the local SQLite check.

A repeated S001 at the same timestamp cannot add another 125.00. A January 3 correction to a January 1 sale changes the January 1 total. The following SQLite query uses the local column names. In Spark, use product_category in place of category and sum the decimal amount column directly.

```sql
SELECT business_date, category AS product_category,
       COUNT(*) AS sales, SUM(amount_cents) AS revenue_cents
FROM silver
GROUP BY business_date, product_category
ORDER BY business_date, category;
```

**Observed SQLite output**

```text
business_date | product_category | sales | revenue_cents
2025-01-01 | Electronics | 1 | 12500
2025-01-01 | Grocery | 1 | 4050
2025-01-02 | Clothing | 2 | 12524
2025-01-02 | Electronics | 1 | 20000
2025-01-02 | Grocery | 1 | 1649
2025-01-03 | Clothing | 1 | 6000
2025-01-03 | Grocery | 1 | 3000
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

<!-- controls -->
## Release controls

### What if a sale arrives weeks after the watermark?

The normal path overlaps 48 hours. The local repair accepts a business-date range, a file and an expected checkpoint. It permits one optional trailing channel column and projects it away. Unknown fields or incomplete rows stop the load. An immediate SQLite transaction checks the checkpoint before applying the latest versions. A competing writer or a stale checkpoint prevents publication.

[Bounded backfill](src/backfill.py) · [Pruning benchmark](integration/benchmark.py)

```bash
python tests/test_controls.py
```

**Observed local output** · Python 3.12, synthetic data. Timing varies.

```text
test_concurrent_writer (__main__.Controls.test_concurrent_writer) ... ok
test_drift (__main__.Controls.test_drift) ... ok
test_old_window_and_additive_field (__main__.Controls.test_old_window_and_additive_field) ... ok

----------------------------------------------------------------------
Ran 3 tests in 0.169s

OK
```

The repair uses a separate demo database. December sale S010 adds 100 cents, taking the sample from 59,723 to 59,823 cents. The forward checkpoint remains January 3. Replaying the same repair skips it. The Azure notebook retains the strict six-column contract.

The Spark benchmark writes identical data to plain and month-partitioned Parquet, filters month 4 and compares both directions with EXCEPT ALL. Inspect PartitionFilters in the formatted plan artifact. Compare elapsed times only on equivalent hardware and layouts.


Create a separate sample database with `python src/local_etl.py --output late`. Run the following command twice.

```bash
python src/backfill.py late/warehouse.sqlite data/late_demo.csv 2024-12-01 2024-12-31 2025-01-03T12:00:00
```

**First run and replay**

```text
('SUCCESS', 1, '2025-01-03T12:00:00')
('SKIPPED', 1, '2025-01-03T12:00:00')
```
