# Retail Sales Data Migration and ETL Testing

**Personal portfolio work sample by Dipak Thorat** | Azure Data Engineering

Every record is fictional. This is independent demonstration code, not a client repository or production system.

## Business requirement

Migrate retail sales from client on-premises SQL Server to Azure using a SELECT-only account. ADF runs via SHIR, extracts a bounded incremental window to Parquet, and calls Databricks. The notebook validates records, updates Silver Delta and creates daily sales totals. The checkpoint advances only after tests succeed.

## Architecture

~~~mermaid
flowchart LR
 A["Client SQL Server (read only)"] --> B["ADF + SHIR"]
 C["Own Azure SQL checkpoint"] --> B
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

## Run locally (no cloud account needed)

Python 3.10+ is sufficient; no pip install required. Open a terminal in the repository:

~~~bash
python src/local_etl.py --batch full
python src/local_etl.py --batch incremental
python -m unittest discover -s tests -v
~~~

Python + SQLite models the ETL workflow locally, with money stored as integer cents. The Azure notebook uses PySpark, decimal money, Parquet and Delta Lake. The local test does **not** deploy Azure or test the cloud network.

| Metric | Full | Incremental |
|---|---:|---:|
| Input rows | 6 | 5 |
| Valid before deduplication | 5 | 4 |
| Rejected | 1 | 1 |
| Duplicate records | 1 | 1 |
| Silver cumulative rows | 4 | 6 |
| Silver / Gold cumulative amount | 415.75 | 530.75 |

Inspect output/gold.csv, output/silver.csv, output/rejects.csv and output/audit.csv.
The examples folder contains output generated from the local demo. Re-running the same file skips it. Remove generated output/ to start again. Tests use temporary databases and check full/incremental load, replay, failure rollback, schema mismatch and changed file.

## Sample columns

| Column | Meaning |
|---|---|
| sale_id | Unique business key |
| store_id | Related store, account or customer |
| product_category | Reporting category (Electronics, Grocery, Clothing) |
| business_date | Date of activity |
| amount | Non-negative synthetic money; includes intentional invalid data |
| last_modified | UTC source change timestamp |

## Azure workflow

1. Source owner creates a SQL Server sandbox table using sql/source_full.sql. Grant ingestion user SELECT only on dbo.sales. Run source_incremental.sql separately after the first run. Never run source scripts on the actual read-only client source.
2. ADF Studio > Manage > Integration runtimes: register SHIR on a Windows host with approved connectivity to SQL Server, valid TLS trust and outbound Azure access. Do not publicly expose the source. Keep the SQL reader password in Key Vault; grant ADF secret GET.
3. Initialize own Azure SQL with sql/control.sql. ADF reads the last watermark, reads source MAX(last_modified), then copies **old < last_modified <= new**. The initial value 1900 gives a full load for demo data.
4. ADF Copy writes Parquet to bronze/<pipeline-run-id>. If no newer timestamp exists, skip the copy. Databricks receives the path and expected copied row count, updates Silver, rebuilds Gold and checks row counts and amounts.
5. ADF commits dbo.commit_watermark only after successful notebook exit. Failure leaves the old checkpoint; retry the pipeline. A new run path preserves previous raw data.
6. Run sql/quality_checks.sql and sql/analytics.sql in Databricks SQL after selecting the catalog/schema. Share Gold with the reporting group.

## Azure setup and deployment

- Provision a sandbox resource group, hierarchical namespace ADLS Gen2, Azure SQL control DB, Databricks UC-enabled workspace and compute. ARM deploys ADF and its orchestration assets, not these paid services. Stop compute when unused.
- Deploy ARM once to create the factory system-assigned managed identity. Provision identity permissions: ADF MI must be registered in Databricks, allowed workspace access and CAN ATTACH TO compute and notebook execution, with required Azure workspace IAM access. Grant ADF MI appropriate storage permissions. Validate ADF linked services in Studio.
- Configure a UC catalog/schema from parameters, Access Connector managed identity, storage credential and external location covering lake_root. Grant the job identity USE CATALOG/SCHEMA, CREATE TABLE, MODIFY and READ FILES/WRITE FILES in sandbox. Secure storage and network using approved private connectivity and ACL/RBAC. No keys in code.
- Create an Entra user for ADF MI in own Azure SQL control. Grant SELECT on control tables and EXECUTE on included procedures. Use SSMS or Azure SQL Query Editor as admin for setup. Do not grant write access on client source.
- Use Azure CLI and current Databricks CLI. Copy deployment/parameters.example.json to deployment/parameters.dev.json (ignored by Git). Replace all REPLACE values and environment settings. Use a unique factory name. Import notebooks/etl.py using workspace UI (path must match notebookPath), or use:

~~~bash
databricks workspace import-dir notebooks /Shared/azure-retail-data-migration --overwrite
az login
az account set --subscription YOUR_SUBSCRIPTION
az deployment group validate --resource-group YOUR_RG --template-file deployment/arm-template.json --parameters @deployment/parameters.dev.json
az deployment group create --resource-group YOUR_RG --mode Incremental --template-file deployment/arm-template.json --parameters @deployment/parameters.dev.json
~~~

ADF Studio > Author > PL_Main > Debug or Add trigger > Trigger now. For scheduled deployment, create a Schedule Trigger only after verifying the manual execution. The included pipeline limits concurrency to one.

## Where we write each query

| Location | Code |
|---|---|
| Source owner's SSMS or Teradata SQL client | sql/source_full.sql and source_incremental.sql (database projects only) |
| Own Azure SQL | sql/control.sql |
| ADF Studio | ADF assets via ARM; adf/PL_Main.json is readable extract |
| Databricks | notebooks/etl.py |
| Databricks SQL | sql/quality_checks.sql and sql/analytics.sql |
| Synapse SQL editor | sql/synapse.sql (finance only) |
| Local terminal / Jenkins | src/local_etl.py, tests/test_etl.py, Jenkinsfile |
| Azure CLI / Jenkins | deployment/arm-template.json and deploy.sh |

## Error handling and optimization

| Issue | Where to check | Resolution |
|---|---|---|
| Source connection or permission | ADF Monitor, SHIR logs or JDBC exception | Check private route, valid TLS trust, read-only grants and secrets |
| Missing files or schema | ADF Copy, Databricks run output | Check input path/header, correct source issue |
| Duplicate key | Silver validation | Select newest timestamp, deterministic hash tie-break, MERGE |
| Bad amount or null | Quarantine and audit | Correct through source owner, process approved correction batch |
| Warehouse publication failed | Synapse procedure/ADF Monitor | Check permissions or schema; checkpoint unchanged, retry |
| Checkpoint conflict | SQL procedure error | Avoid overlap, investigate, retry from last successful watermark |
| Slow transformation | Spark UI, SQL history, ADF metrics | Push watermark filters, select needed columns, tune file size and partitioning |

Gold rebuild and full snapshot publication suit the tiny demo. At scale rebuild only affected partitions;
evaluate Delta OPTIMIZE/clustering and JDBC partitioning based on Spark UI and source load.
Timestamp windows assume complete source batches with increasing UTC timestamps. For late/same-timestamp
changes use an agreed overlap + MERGE, composite cursor or CDC/change tracking. Deletes need explicit
tombstones or reconciliation. Agree quarantine thresholds with the business.
Delta and Azure SQL writes are not a distributed transaction; replay with the same immutable input is
idempotent for MERGE and Gold rebuild. Avoid concurrent writers.

## CI/CD with Git, GitHub, Jenkins and ARM

1. Create a Jenkins multibranch pipeline for this repository. Agent requires Python 3, Azure CLI and current Databricks CLI.
2. PR/code review: Jenkins checks out code, runs tested local unit suite and syntax check. Merge reviewed change to main.
3. In Jenkins credentials set azure-deploy-sp (username=client ID, password=secret), azure-tenant, azure-subscription, azure-resource-group and portfolio-arm-parameters (secret file: filled parameter JSON). Service principal needs scoped ARM deployment and Databricks workspace permissions. Use workload identity federation when supported.
4. Run main branch with DEPLOY_AZURE=true only for a prepared sandbox. deployment/deploy.sh imports notebook, validates and deploys ARM in Incremental mode.
5. Test linked services, full/incremental, then verify counts. Promote the reviewed commit using separate DEV/TEST/PROD parameters and credentials with release approval. No automatic production deploy. For rollback redeploy previously approved code; assess Delta/SQL recovery and watermark separately. Never blindly reset checkpoints.

## Interview summary

Migrate retail sales from client on-premises SQL Server to Azure using a SELECT-only account. ADF runs via SHIR, extracts a bounded incremental window to Parquet, and calls Databricks. The notebook validates records, updates Silver Delta and creates daily sales totals. The checkpoint advances only after tests succeed.

## Validation status

Offline tests run against fictional data. Azure assets are reference implementations requiring a configured environment;
they have not been executed against real Azure, Teradata, SQL Server or Synapse here. Validate in a sandbox first.
