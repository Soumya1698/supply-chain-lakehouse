# Supply Chain Lakehouse
![CI](https://github.com/Soumya1698/supply-chain-lakehouse/actions/workflows/ci.yml/badge.svg)

A medallion (Bronze, Silver, Gold) data pipeline in PySpark and Delta Lake for synthetic supply chain data. The same code runs locally and on Databricks, where it writes Unity Catalog tables and runs as a Databricks Job.

## Architecture

```mermaid
flowchart LR
    A["Landing files<br/>CSV + JSON Lines"] --> B["Bronze<br/>raw strings + audit columns"]
    B --> C["Silver<br/>typed, deduplicated, validated"]
    C --> D["Gold<br/>business KPIs"]
    C -. rejected rows .-> Q["Quarantine<br/>with reject_reason"]
```

| Layer | Tables | What happens |
|---|---|---|
| Bronze | suppliers, products, purchase_orders, shipments | Raw copy, every column a string, plus `_ingested_at`, `_source_file`, `_batch_id`. Append-only. |
| Silver | the same four | Types applied, text standardised, duplicates removed (latest ingest wins), invalid rows moved to quarantine. |
| Quarantine | purchase_orders | Rows rejected by validation, each with a `reject_reason`. |
| Gold | supplier_performance, monthly_spend_by_category | Supplier on-time rate and spend, and monthly spend by product category. |

## Lineage

Unity Catalog lineage for `gold.supplier_performance`, captured from the Databricks run:

![Lineage graph](docs/lineage.png)

## Data

`src/generate_data.py` creates reproducible synthetic data (fixed seed): 200 suppliers, 500 products, about 50,000 purchase orders and their shipments. About 8% of orders are deliberately dirty (negative quantity, blank order date, inconsistent status casing) and about 1% are duplicated, so the cleaning logic has real work to do.

## Results

- 50,500 raw purchase orders become 47,508 valid orders and 2,492 quarantined (500 duplicates removed).
- Gold: 200 supplier rows and 120 month-by-category rows.
- Local and Databricks runs produce identical counts.

## Design decisions

- **Bronze keeps everything as strings.** Raw ingestion should never fail or lose data because of a bad value. Typing happens in Silver.
- **`try_cast` in Silver.** Spark 4 runs in ANSI mode by default, where a plain cast of bad data stops the whole job. `try_cast` returns NULL instead, and those rows are quarantined.
- **Quarantine instead of deleting.** Invalid rows stay auditable with a reason.
- **Safe re-runs.** Bronze appends, and Silver keeps only the latest copy of each key, so running the pipeline again does not change Silver or Gold.
- **Transformations are plain functions** that take and return DataFrames, with Spark session setup kept separate. That makes them unit-testable.
- **Tests and CI.** 9 pytest tests cover the cleaning and KPI logic. GitHub Actions runs them on Python 3.12 and 3.14 with Java 17.

## dbt analytics layer

On top of Silver, a dbt project (`dbt/`) builds an analytics layer in `workspace.analytics` on a Databricks SQL warehouse:

- **Staging views** (`stg_*`) select the business columns from the Silver tables.
- **Marts** (`mart_supplier_performance`, `mart_monthly_spend_by_category`) rebuild the Gold KPIs in SQL.
- **15 dbt tests** cover unique and not-null keys, accepted order statuses, and supplier and product relationships.
- **Reconciliation:** a row-by-row comparison shows 0 differences between the dbt marts and the PySpark Gold tables.

```bash
pip install -r requirements-dbt.txt
export DATABRICKS_TOKEN=...   # personal access token, never committed
cd dbt && dbt build
```

The connection profile lives in `~/.dbt/profiles.yml`, outside the repo.

## Run locally

Requires Java 17 and Python 3.10 or newer.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python src/generate_data.py
PYTHONPATH=src python src/lakehouse/bronze.py
PYTHONPATH=src python src/lakehouse/silver.py
PYTHONPATH=src python src/lakehouse/gold.py
pytest
```

## Run on Databricks (Unity Catalog)

1. Create the schemas `landing`, `bronze`, `silver`, `gold` and `quarantine` in a catalog, and a volume `landing.raw`.
2. Upload the four generated files to the volume.
3. Add this repo as a Git folder.
4. Run `notebooks/run_pipeline.py`, directly or as a Databricks Job.

`src/lakehouse/databricks_pipeline.py` reads the volume and writes managed Unity Catalog tables (`workspace.bronze.*`, `workspace.silver.*`, `workspace.gold.*`).

## Mapping to Azure

This project was built and run on Databricks Free Edition (serverless compute, managed storage). On Azure Databricks the same pipeline would use an ADLS Gen2 account for storage, an access connector (managed identity) with a Unity Catalog storage credential and external location, and the landing volume pointed at an ADLS container. This part is a design note and has not been built here.

## Limitations

- Data is synthetic, so metrics such as on-time rate reflect the generator, not real suppliers.
- Free Edition has daily compute quotas and serverless-only compute.
- Batch only: no streaming and no incremental (MERGE) loads yet.
- Bronze reloads every landing file on each run (tracked by `_batch_id`). Incremental file ingestion, for example with Auto Loader, is future work.
