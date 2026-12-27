# Retail sales migration and checkpoint recovery

[![Pipeline checks](https://github.com/thoratdataengineer-gif/azure-retail-data-migration/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/thoratdataengineer-gif/azure-retail-data-migration/actions/workflows/ci.yml) · [Dipak Thorat](https://www.linkedin.com/in/dipak-thorat-12aug91/)

**[Project flow and worked example](PROJECT_FLOW.md)** · Follow S001 from a corrected sale to a safe retry.

**How do you retry a failed sales load without counting a sale twice?**

The SQL Server design uses Azure Data Factory and a self-hosted integration runtime to copy a bounded window into ADLS Gen2. Databricks validates the rows and merges sales into Delta Lake before the pipeline advances its Azure SQL watermark.

<!-- controls -->
**29 local tests passed** · [Failure and recovery example](PROJECT_FLOW.md#release-controls) · [Test code](tests/test_controls.py)

What if a sale arrives weeks after the watermark? The normal path overlaps 48 hours. The local repair accepts a business-date range, a file and an expected checkpoint. It permits one optional trailing channel column and projects it away. Unknown fields or incomplete rows stop the load. An immediate SQLite transaction checks the checkpoint before applying the latest versions. A competing writer or a stale checkpoint prevents publication.

<!-- end controls -->

## Detailed workflow

[![Azure Retail Data Migration flowchart with decisions and recovery paths](workflow.svg)](workflow.svg)

[Open the full-size flowchart](workflow.svg) · [adf/PL_Main.json](adf/PL_Main.json) · [notebooks/lake.py](notebooks/lake.py) · [src/recovery.py](src/recovery.py)

Diamonds show decisions, cylinders show storage and dashed arrows show retry paths. This design uses synthetic examples. Managed cloud services require separate validation.

[Storage and consumers](PROJECT_FLOW.md#storage-and-consumers)

## Performance and operations

[100,000-row SQL comparison](evidence/README.md) · [Query plans and raw trials](evidence/benchmark.json) · [Terraform monitoring](infra/README.md)

The CI benchmark compares the results of both query plans on each trial. Open the Spark job summary for task counts and shuffle metrics. The monitoring configuration is validated separately from a live deployment.

## What the demo shows

**Follow sale `S005`.** Its first amount is invalid. The pipeline quarantines it and accepts a corrected 49.99 in the next window. An extra field stops ingestion before the checkpoint changes.

[Run the recovery drill](src/recovery.py) to inject a failure after the merge. SQLite rolls back to 5 sales worth 432.24. Retrying leaves 8 sales worth 597.23 and replaying the file returns `SKIPPED`.

Run `python src/cdc.py` for a separate update and soft-delete example. Review the [star schema](sql/star.sql) and [metadata-driven snapshot pipeline](adf/PL_ReferenceData.json).

## Checkpoint and late data policy

Start a new local warehouse with `--batch full` or the default two-batch run. A successful full-load audit entry unlocks incremental files. Each new file is scanned in full, including records older than the checkpoint. The newest version per key wins and the watermark never moves backward. If you previously loaded the files out of order, use a fresh output directory to rebuild from both inputs.

The Azure source query rereads the previous 48 hours, including the lower boundary, even if the maximum timestamp stays unchanged. The merge absorbs repeated rows. The cloud audit can count a previously seen input again. Backfill older arrivals or use change data capture for unbounded delays.

## What happens when transactions conflict?

An exact repeat is safe. Two valid records with the same key and change time but different amounts or attributes stop the batch with `DQ_CONFLICT`. SQLite rolls back the version ledger, audit, Silver rows and checkpoint together. Correct the source and replay the failed batch. The [regression suite](tests/test_batch_safety.py) covers historical conflicts, rollback and retry.

[Operations and source mapping](docs/operations.md) · [Spark transformations](notebooks/lake.py) · [Delta integration tests](integration/test_delta.py)

## Amount validation

Both implementations accept nonnegative decimal amounts with an optional leading plus sign, up to 16 integer digits excluding leading zeros and at most two fractional digits. Values such as `1e3`, `-0` and `1.000` go to quarantine.

## Input quality

In the local runner, a malformed timestamp counts toward the rejection limit. Only valid rows move a time-based checkpoint. File tracking preserves late arrivals. A structural CSV error stops the entire load. The [regression tests](tests/test_batch_safety.py) exercise these boundaries.

## Run locally

Use Python 3.10+ from the repository root. The scripts use the standard library and synthetic data.

### Check the Gold report

Run this command from the repository root. It loads the synthetic files into a fresh SQLite database, prints Gold and tests the [walkthrough queries](PROJECT_FLOW.md). It does not change saved data.

```bash
python -u tests/test_workflow_output.py
```

**Observed output**

```text
business_date | category | record_count | total_cents
2025-01-01 | Electronics | 1 | 12500
2025-01-01 | Grocery | 1 | 4050
2025-01-02 | Clothing | 2 | 12524
2025-01-02 | Electronics | 1 | 20000
2025-01-02 | Grocery | 1 | 1649
2025-01-03 | Clothing | 1 | 6000
2025-01-03 | Grocery | 1 | 3000
.
----------------------------------------------------------------------
Ran 1 test in 0.002s

OK
```

<details>
<summary>Read the SQL and its result</summary>

```sql
SELECT * FROM gold ORDER BY business_date, category;
```

```text
business_date | category | record_count | total_cents
2025-01-01 | Electronics | 1 | 12500
2025-01-01 | Grocery | 1 | 4050
2025-01-02 | Clothing | 2 | 12524
2025-01-02 | Electronics | 1 | 20000
2025-01-02 | Grocery | 1 | 1649
2025-01-03 | Clothing | 1 | 6000
2025-01-03 | Grocery | 1 | 3000
```

</details>

### Reproduce the local run

These results use a clean checkout and Python 3.12. Amounts in cents use two decimal places. Runtime varies. The JSON excerpts omit duration and timestamp. The cloud workflow above describes the deployment design.

Local command

```bash
python src/local_etl.py --batch full
```

**Observed output**

```text
{
  "batch": "full.csv",
  "status": "SUCCESS",
  "reject_rate": 0.14285714285714285,
  "raw": 7,
  "valid": 6,
  "rejected": 1,
  "duplicates": 1,
  "silver_count": 5,
  "silver_total_cents": 43224,
  "watermark": "2025-01-02T12:00:00",
  "sla_breached": false
}
```

Local command

```bash
python src/local_etl.py --batch incremental
```

**Observed output**

```text
{
  "batch": "incremental.csv",
  "status": "SUCCESS",
  "reject_rate": 0.16666666666666666,
  "raw": 6,
  "valid": 5,
  "rejected": 1,
  "duplicates": 1,
  "silver_count": 8,
  "silver_total_cents": 59723,
  "watermark": "2025-01-03T12:00:00",
  "sla_breached": false
}
```

Simulate a failure and retry

```bash
python src/recovery.py
```

**Observed output**

```text
Before failure ('2025-01-02T12:00:00', 5, 43224)
After rollback ('2025-01-02T12:00:00', 5, 43224)
After retry ('2025-01-03T12:00:00', 8, 59723)
Replay SKIPPED
```

Run the local suite, including the workflow output check

```bash
python -m unittest discover -s tests -v
```

**Observed output summary**

```text
Ran 29 tests in 0.759s

OK
```

Local command

```bash
python src/pipeline.py --environment test
```

**Observed output**

```text
{
  "batch": "full.csv",
  "status": "SUCCESS",
  "reject_rate": 0.14285714285714285,
  "raw": 7,
  "valid": 6,
  "rejected": 1,
  "duplicates": 1,
  "silver_count": 5,
  "silver_total_cents": 43224,
  "watermark": "2025-01-02T12:00:00",
  "sla_breached": false,
  "attempt": 1
}
{
  "batch": "incremental.csv",
  "status": "SUCCESS",
  "reject_rate": 0.16666666666666666,
  "raw": 6,
  "valid": 5,
  "rejected": 1,
  "duplicates": 1,
  "silver_count": 8,
  "silver_total_cents": 59723,
  "watermark": "2025-01-03T12:00:00",
  "sla_breached": false,
  "attempt": 1
}
```

Local command

```bash
python src/check_sql.py
```

**Observed output**

```text
SQL checks passed for 7 daily groups and 3 categories
```

Separate CDC scenario on a new snapshot. The tuple shows active sales and cents after the additional change file.

```bash
python src/cdc.py
```

**Observed output**

```text
(7, 57874)
```

The main script writes to `output/`. Use a fresh directory with `--output` for a clean run. Both batches must use the same directory. The scenario script runs in memory.

| Metric | Full load | Incremental load |
|---|---:|---:|
| Input rows | 7 | 6 |
| Valid before deduplication | 6 | 5 |
| Quarantined | 1 | 1 |
| Duplicates within batch | 1 | 1 |
| Cumulative Silver rows | 5 | 8 |
| Cumulative amount | 432.24 | 597.23 |

[Audit log](examples/audit.csv) · [Rejected rows](examples/rejects.csv) · [Silver records](examples/silver.csv) · [Gold totals](examples/gold.csv) · [Test results](examples/test-results.txt)

Amounts in the exported CSV files use integer cents. The table above shows decimal units.

## SQL validation

Run `python src/check_sql.py` to execute the [reports](sql/analytics.sql) and [quality checks](sql/quality_checks.sql) in SQLite. The check uses temporary tables and integer cents to compare daily totals and category breakdowns with the local warehouse. It needs no cloud account.

## Local performance

**Median 0.3467 s | 28,841 rows/s**

Run `python src/benchmark.py` to time five fresh in-memory SQLite loads of 10,000 unique keys with varying dates, entities and amounts. Timing includes CSV reading, validation, merge and reconciliation. It excludes data generation, schema creation and CSV export. [Raw timings and versions](examples/benchmark.txt) vary by machine. See the [100,000-row run](examples/scale.txt) for a larger sample. Azure throughput remains unmeasured.

## Azure reference architecture

| Component | Purpose |
|---|---|
| Azure Data Factory | Orchestration, dependencies and retries |
| SHIR / SQL Server | Secure source access |
| ADLS Gen2 | Raw data, quarantine and audit |
| Azure Databricks, PySpark, Spark SQL, Delta Lake | Data validation, MERGE and Gold aggregation |
| Azure SQL Database | Persistent watermark |
| Databricks SQL Warehouse | Business-ready data for reporting |
| Git, GitHub, Jenkins and ARM | CI/CD |

[Databricks notebook](notebooks/etl.py) · [ADF pipeline](adf/PL_Main.json) · [Quality checks](sql/quality_checks.sql) · [Azure setup and recovery guide](docs/azure.md)

The cloud configuration has not been validated against live services. The CI workflow runs the local suite and a separate Spark and Delta job. Check the latest run for execution status.
