# Operating guide

## Source contract

| Source | Target | Validation |
|---|---|---|
| sale_id | Silver business key | Required, trimmed |
| store_id | Entity identifier | Required, trimmed |
| product_category | Reporting dimension | Electronics, Grocery, Clothing |
| business_date | DATE | ISO calendar date |
| amount | DECIMAL(18,2) or local integer cents | Nonnegative, at most two decimal places |
| last_modified | UTC change time | Local CSV precision is seconds. Never truncate a higher-precision feed without a source sequence. |

New or missing columns fail the batch. Get producer approval and update the schema, test data and mappings together. An existing SQLite warehouse reconstructs version history from Bronze on first open. A pre-existing Delta table can seed only its current versions. Backfill older history from trusted raw files before relying on historical checks.

## Monitoring and recovery

Choose dev, test or prod with `python src/pipeline.py --environment test`. These are local policy profiles. Each has a separate output directory. Inspect events.jsonl for elapsed time, retry count, reject fraction, checkpoint and SLA flags. Reject rates above the configured ceiling roll back the local batch. Retry locked databases with bounded exponential backoff. For a conflict, identify the ambiguous version in restricted Bronze, request a corrected file and replay. Never edit a successfully processed file.

ADF passes the rejection ceiling and SLA through PL_Main. In a sandbox use separate dev, test and prod parameter templates, storage, credentials and catalogs. Supply real settings outside Git. Configure ADF Monitor for failures and SLA breaches. Keep one active writer. ADF advances the checkpoint only after success. Bronze and quarantine may persist after failure. Delta writes across tables are separate transactions. Retry the same input before another batch starts.

### Retail change processing

Run `python src/cdc.py`. The snapshot has eight sales worth 597.23. Two price updates and one soft delete leave seven active sales worth 578.74. Sequence numbers make replay safe. This models an update/delete feed for known keys. Insert new keys through the snapshot pipeline before applying changes. The mart is separate from the original Silver totals.

Deploy the optional PL_ReferenceData pipeline for full snapshots. Its entities array selects store and product projections and sales. Grant SELECT to the source reader. Keep reference snapshots separate from the checkpointed transaction load. Run sql/reference_tables.sql once in the source sandbox to seed store and product tables from sales. Use distinct entries from stores, products and sales.

## Reproduce the performance checks

Use `python src/benchmark.py --rows 100000 --repeats 1` or up to 1000000 rows with enough memory. Local numbers exclude source generation and export. For Spark use Python 3.11, Java 17 and `python -m pip install -r integration/requirements.txt`. Run `python -m unittest discover -s integration -v` then `python integration/benchmark.py --rows 100000`. The first run needs Maven access for Delta. Review the formatted plans and timing spread with adaptive execution off and on. The first timing warms the engine. Compare coalesced partitions and final aggregates before claiming a speedup.

## Azure evidence to collect

Attach a sanitized pipeline run ID and activity durations, notebook result, Gold reconciliation, failed-batch checkpoint and retry evidence, Spark UI stage metrics and target checks. Omit credentials and raw customer data. No cloud execution is claimed here.
