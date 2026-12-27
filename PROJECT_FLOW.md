# Retail sales | How a retry keeps one row per sale

[Project overview](README.md) · [Pipeline definition](adf/PL_Main.json) · [Delta logic](notebooks/lake.py) · [Recovery example](src/recovery.py)

**Question.** A store changes sale `S001` from 100.00 to 125.00 after the daily report has closed. The next load fails before the checkpoint is saved. What should the report show after a retry?

**Expected answer.** One sale worth 125.00 on its original business date. The complete example ends with **8 sales worth 597.23**. The numbers below come from the synthetic files. The diagram describes the Azure design.

## 1. Follow the data

```mermaid
flowchart TD
    A["SQL Server sales"] --> B["ADF Copy via self-hosted runtime"]
    W["Azure SQL checkpoint"] --> B
    B --> C["ADLS Bronze Parquet by run ID"]
    C --> D{"Validate and check versions"}
    D -->|Bad value| E["Quarantine"]
    D -->|Conflicting version| F["Stop and investigate"]
    D -->|Accepted| G["Delta Silver by sale ID"]
    G --> H["Daily totals by category"]
    H --> I{"Counts and sums agree?"}
    I -->|Yes| W
    I -->|No| F
```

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
