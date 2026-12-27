# Retail sales migration and checkpoint recovery | Azure setup

[Back to project](../README.md)

These instructions describe a sandbox deployment. Cloud services may incur charges. The local tests cover Python and SQLite only. All paths below are relative to the repository root.

## Azure workflow

1. Source owner creates a SQL Server sandbox table using sql/source_full.sql. Grant ingestion user SELECT only on dbo.sales. Run source_incremental.sql separately after the first run. Never run source scripts on the actual read-only client source.
2. ADF Studio > Manage > Integration runtimes: register SHIR on a Windows host with approved connectivity to SQL Server, valid TLS trust and outbound Azure access. Do not publicly expose the source. Keep the SQL reader password in Key Vault; grant ADF secret GET.
3. Initialize the Azure SQL control database with sql/control.sql. ADF reads the last watermark, reads source MAX(last_modified), then copies **old − 48 hours ≤ last_modified ≤ new**. The initial value 1900 gives a full load for the sample data.
4. ADF Copy writes Parquet to bronze/<pipeline-run-id>. Repeat the overlap even if the upper timestamp is unchanged. Skip an empty source or a regressed maximum and investigate regressions. Databricks receives the path and expected copied row count, updates Silver, rebuilds Gold and checks row counts and amounts.
5. ADF commits dbo.commit_watermark only after successful notebook exit. Failure leaves the old checkpoint; retry the pipeline. A new run path preserves previous raw data.
6. Run sql/quality_checks.sql and sql/analytics.sql in Databricks SQL after selecting the catalog/schema. Share Gold with the reporting group.

## Azure setup and deployment

- Provision a sandbox resource group, hierarchical namespace ADLS Gen2, Azure SQL control DB, Databricks UC-enabled workspace and compute. ARM deploys ADF and its orchestration assets, not these paid services. Stop compute when unused.
- Deploy ARM once to create the factory system-assigned managed identity. Provision identity permissions: ADF MI must be registered in Databricks, allowed workspace access and CAN ATTACH TO compute and notebook execution, with required Azure workspace IAM access. Grant ADF MI appropriate storage permissions. Validate ADF linked services in Studio.
- Configure a UC catalog/schema from parameters, Access Connector managed identity, storage credential and external location covering lake_root. Grant the job identity USE CATALOG/SCHEMA, CREATE TABLE, MODIFY and READ FILES/WRITE FILES in sandbox. Secure storage and network using approved private connectivity and ACL/RBAC. No keys in code.
- Create an Entra user for ADF MI in the Azure SQL control database. Grant SELECT on control tables and EXECUTE on included procedures. Use SSMS or Azure SQL Query Editor as admin for setup. Do not grant write access on client source.
- Use Azure CLI and current Databricks CLI. Copy deployment/parameters.example.json to deployment/parameters.dev.json (ignored by Git). Replace all REPLACE values and environment settings. Use a unique factory name. Import notebooks/lake.py as a Python module beside notebooks/etl.py, then import notebooks/etl.py using workspace UI (path must match notebookPath), or use:

~~~bash
databricks workspace import-dir notebooks /Shared/azure-retail-data-migration --overwrite
az login
az account set --subscription YOUR_SUBSCRIPTION
az deployment group validate --resource-group YOUR_RG --template-file deployment/arm-template.json --parameters @deployment/parameters.dev.json
az deployment group create --resource-group YOUR_RG --mode Incremental --template-file deployment/arm-template.json --parameters @deployment/parameters.dev.json
~~~

ADF Studio > Author > PL_Main > Debug or Add trigger > Trigger now. For scheduled deployment, create a Schedule Trigger only after verifying the manual execution. The included pipeline limits concurrency to one.

## Implementation map

| Location | Code |
|---|---|
| Source owner's SSMS or Teradata SQL client | sql/source_full.sql and source_incremental.sql (database projects only) |
| Own Azure SQL | sql/control.sql |
| ADF Studio | ADF assets via ARM; adf/PL_Main.json is readable extract |
| Databricks | notebooks/etl.py |
| Databricks SQL | sql/quality_checks.sql and sql/analytics.sql |
| Local terminal / Jenkins | src/local_etl.py, tests/test_etl.py, Jenkinsfile |
| Azure CLI / Jenkins | deployment/arm-template.json and deploy.sh |

## Error handling and optimization

| Issue | Where to check | Resolution |
|---|---|---|
| Source connection or permission | ADF Monitor, SHIR logs or JDBC exception | Check private route, valid TLS trust, read-only grants and secrets |
| Missing files or schema | ADF Copy, Databricks run output | Check input path/header, correct source issue |
| Duplicate key | Silver validation | Reject conflicting versions, collapse exact repeats, merge newer events |
| Bad amount or null | Quarantine and audit | Correct through source owner, process approved correction batch |
| Checkpoint conflict | SQL procedure error | Avoid overlap, investigate, retry from last successful watermark |
| Slow transformation | Spark UI, SQL history, ADF metrics | Push watermark filters, select needed columns, tune file size and partitioning |

Gold rebuild and full snapshot publication suit the tiny demo. At scale rebuild only affected partitions;
evaluate Delta OPTIMIZE/clustering and JDBC partitioning based on Spark UI and source load.
The 48-hour overlap assumes UTC timestamps. Backfill changes older than this window or use CDC. Deletes need explicit
tombstones or reconciliation. Agree quarantine thresholds with the business.
Delta and Azure SQL writes are not a distributed transaction; replay with the same immutable input is
idempotent for MERGE and Gold rebuild. Avoid concurrent writers.

## CI/CD with Git, GitHub, Jenkins and ARM

1. Create a Jenkins multibranch pipeline for this repository. Agent requires Python 3, Azure CLI and current Databricks CLI.
2. PR/code review: Jenkins checks out code, runs tested local unit suite and syntax check. Merge reviewed change to main.
3. In Jenkins credentials set azure-deploy-sp (username=client ID, password=secret), azure-tenant, azure-subscription, azure-resource-group and portfolio-arm-parameters (secret file: filled parameter JSON). Service principal needs scoped ARM deployment and Databricks workspace permissions. Use workload identity federation when supported.
4. Run main branch with DEPLOY_AZURE=true only for a prepared sandbox. deployment/deploy.sh imports notebook, validates and deploys ARM in Incremental mode.
5. Test linked services, full/incremental, then verify counts. Promote the reviewed commit using separate DEV/TEST/PROD parameters and credentials with release approval. No automatic production deploy. For rollback redeploy previously approved code; assess Delta/SQL recovery and watermark separately. Never blindly reset checkpoints.
