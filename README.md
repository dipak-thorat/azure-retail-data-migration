# Retail sales migration and checkpoint recovery

[![Pipeline checks](https://github.com/thoratdataengineer-gif/azure-retail-data-migration/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/thoratdataengineer-gif/azure-retail-data-migration/actions/workflows/ci.yml) · [Dipak Thorat](https://www.linkedin.com/in/dipak-thorat-12aug91/)

**[Project flow and worked example](PROJECT_FLOW.md)** · Follow S001 from a corrected sale to a safe retry.

**How do you retry a failed sales load without counting a sale twice?**

The SQL Server design uses Azure Data Factory and a self-hosted integration runtime to copy a bounded window into ADLS Gen2. Databricks validates the rows and merges sales into Delta Lake before the pipeline advances its Azure SQL watermark.

## Detailed workflow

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

~~~bash
python src/local_etl.py --batch full
python src/local_etl.py --batch incremental
python src/recovery.py
python -m unittest discover -s tests -v
python src/pipeline.py --environment test
python src/check_sql.py
~~~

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
