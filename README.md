# Retail Sales Lakehouse

An end-to-end data engineering portfolio project built in Databricks Free Edition. It processes synthetic retail transactions using PySpark, Delta Lake, SQL, Unity Catalog, and Lakeflow Jobs. The project demonstrates batch ingestion, Medallion architecture, incremental upserts, data quality controls, and analytics-ready aggregation.

## Architecture

```mermaid
flowchart TD
    A[Generated synthetic CSV files] --> B[Bronze Delta tables]
    B --> C[Silver typed master and transaction tables]
    I[Incremental sales batch] --> IB[Incremental Bronze Delta table]
    IB --> D[Deduplication and validation]
    C --> D
    D --> Q[Quarantine rejected records]
    D --> M[Version-aware Delta MERGE]
    M --> S[Silver sales transactions]
    S --> G[Gold daily, store, region and product tables]
    C --> G
    G --> V[Data quality and reconciliation]
    S --> V
    V --> L[Delta audit table]
```

## Technology stack

- Python and PySpark DataFrame API
- Spark SQL and Delta Lake
- Databricks Free Edition, Unity Catalog and managed volumes
- Lakeflow Jobs, serverless compute and notebook parameters

## Source data

All data is synthetic and generated for this project. No employer or customer data is used.

| Source | Initial rows |
| --- | ---: |
| Store master | 50 |
| Product master | 500 |
| Customer master | 10,000 |
| Sales transactions | 100,000 |

The initial sales data covers November 2026. The incremental fixture contains new sales dated December 1, corrections to historical transactions, older versions of incoming records and invalid store mappings.

## Processing design

### Bronze
Read CSV files from a Unity Catalog volume, retain raw columns as strings and attach file provenance and ingestion timestamps. Store the result as Delta tables.

### Silver
Standardize types and text, validate master keys, enforce referential integrity, calculate sales amount and quarantine rejected rows. For incremental batches, use a window function ordered by the source update timestamp to select the latest transaction version, followed by a Delta MERGE.

The MERGE matches by transaction ID and only updates an existing row when the source version is newer (or the target has no update timestamp). Identical batch replays do not create additional transactions or reapply corrections.

### Gold
Join transactions to their master data and produce four business aggregates.

| Table | Grain |
| --- | --- |
| gold_daily_sales | Day |
| gold_store_sales | Day and store |
| gold_region_sales | Month and region |
| gold_product_sales | Month and product |

Sales totals, quantities and transaction counts are additive across these grains. Distinct customer counts must be recomputed at the desired reporting grain.

### Data quality
Check transaction uniqueness, mandatory values, quantity and price, sales calculations, master mappings and Silver-to-Gold reconciliation. Append results to a Delta audit table with a run ID and timestamp. Fail the workflow when a validation fails. The acceptance-test notebook adds four fixture-specific checks.

## Verified results

| Metric | Observed result |
| --- | ---: |
| Initial sales transactions | 100,000 |
| Incoming batch records | 10,650 |
| Older duplicate versions removed | 100 |
| Invalid store records quarantined | 50 |
| Valid new transactions inserted | 10,000 |
| Historical transactions corrected | 500 |
| Final unique Silver transactions | 110,000 |
| Repeat MERGE inserts and updates | 0 |
| Gold reconciliation checks | 4/4 tables passed |
| Acceptance data quality checks | 20/20 passed |
| Reconciled synthetic sales amount | 12,540,207,850.00 |

## Orchestration

The job `retail_lakehouse_etl_pipeline` uses a configurable `batch_id` parameter (YYYYMMDD). The four dependent tasks run in sequence.

```mermaid
flowchart LR
    B[bronze_ingestion] --> S[silver_processing] --> G[gold_aggregation] --> Q[data_quality]
```

A manually triggered end-to-end run using batch `20261201` succeeded on December 30, 2026.

| Task | Duration | Status |
| --- | ---: | --- |
| bronze_ingestion | 1m 32s | Succeeded |
| silver_processing | 13s | Succeeded |
| gold_aggregation | 25s | Succeeded |
| data_quality | 14s | Succeeded |
| Overall job | 2m 28s | Succeeded |

## Notebook structure

The following paths refer to the Python source exports from the Databricks workspace.

```text
retail-sales-lakehouse/
├── README.md
├── notebooks/
│   ├── 01_environment_setup.py
│   ├── 02_source_data_generation.py
│   ├── 03_bronze_ingestion.py
│   ├── 04_silver_transformation.py
│   ├── 05_incremental_loading.py
│   ├── 06_gold_aggregation.py
│   ├── 07_data_quality_monitoring.py
│   ├── 08_bronze_incremental_job.py
│   ├── 09_silver_incremental_job.py
│   └── 10_data_quality_job.py
└── screenshots/
    └── workflow-success.png
```

## Reproduce the project

1. Import the notebooks into a personal Databricks workspace with access to Spark and Delta Lake.
2. Run notebooks 01–04 to create the initial synthetic dataset, volume, Bronze tables and Silver tables. The sample catalog is `workspace` and schema is `retail_lakehouse`. Adapt these names if needed.
3. Run notebook 05 once from a fresh baseline to generate and persist the incremental fixture and test MERGE behavior. Keep the saved source batch unchanged on replays.
4. Run notebook 06 to build Gold aggregates and notebook 07 to execute the acceptance tests.
5. Configure a Lakeflow Job with notebook 08 followed by 09, 06 and 10. Set `batch_id` to `20261201`.
6. Run the job. Confirm all four tasks succeed, the Silver count remains 110,000 and the audit checks pass.

Do not put the initial source generation or full Bronze/Silver initialization into the recurring incremental job. They are designed for initial setup and overwrite sample tables.

## Scope and limitations

- This is a batch-processing portfolio project using deterministic synthetic data.
- Gold tables currently undergo a full refresh. A possible improvement is an affected-date incremental refresh.
- The incremental source is a simulated change batch rather than a connection to a live CDC source.
- The workflow was verified by a manual job run. Continuous daily source delivery and scheduled execution have not been demonstrated.
- Batch-specific Bronze and quarantine tables simplify this demonstration. A larger pipeline could consolidate them with a batch control table and support late arrivals, conflicting timestamps and replay management.

