# Retail sales migration and checkpoint recovery

[![Pipeline checks](https://github.com/thoratdataengineer-gif/azure-retail-data-migration/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/thoratdataengineer-gif/azure-retail-data-migration/actions/workflows/ci.yml) · [Dipak Thorat](https://www.linkedin.com/in/dipak-thorat-12aug91/)

**How do you retry a failed sales load without counting a sale twice?**

The SQL Server design uses Azure Data Factory and a self-hosted integration runtime to copy a bounded window into ADLS Gen2. Databricks validates the rows and merges sales into Delta Lake before the pipeline advances its Azure SQL watermark.

## What the demo shows

**Follow sale `S005`.** Its first amount is invalid. The pipeline quarantines it and accepts a corrected 49.99 in the next window. An extra field stops ingestion before the checkpoint changes.

[Run the recovery drill](src/recovery.py) to inject a failure after the merge. SQLite rolls back to 5 sales worth 432.24. Retrying leaves 8 sales worth 597.23 and replaying the file returns `SKIPPED`.

**Design trade-off.** The source filter uses `old < last_modified <= new`. A change recorded later with an older timestamp can escape that window. For such sources, use CDC or a lookback window with a key-based merge. Azure SQL and Delta commit separately, so the cloud design relies on safe replay.

## Run locally

Use Python 3.10+ from the repository root. The scripts use the standard library and synthetic data.

~~~bash
python src/local_etl.py --batch full
python src/local_etl.py --batch incremental
python src/recovery.py
python -m unittest discover -s tests -v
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

## Local performance

**Median 0.3177 s | 31,478 rows/s**

Run `python src/benchmark.py` to time five fresh in-memory SQLite loads of 10,000 unique keys based on one valid row. Timing includes CSV reading, validation, merge and reconciliation. It excludes data generation, schema creation and CSV export. [Raw timings and versions](examples/benchmark.txt) vary by machine. Azure throughput remains unmeasured.

## Azure reference architecture

~~~mermaid
flowchart LR
 A["Client SQL Server (read only)"] --> B["ADF + SHIR"]
 C["Azure SQL checkpoint"] --> B
 B --> D["ADLS Gen2 Bronze Parquet"]
 D --> E["Databricks PySpark"]
 E --> F["Silver Delta MERGE"]
 F --> G["Gold sales summaries"]
 G --> H["Reporting / BI"]
 E --> Q["Quarantine + audit"]
 G --> C
~~~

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

The cloud configuration has not been validated against live services. GitHub Actions runs the local suite and checks Python syntax.
