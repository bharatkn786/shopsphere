# ShopSphere E-Commerce Data Engineering Project

ShopSphere is a small end-to-end e-commerce data engineering project built to learn how data moves from raw files to clean and useful tables in Databricks.

The project uses the **medallion architecture**:

```text
Generated CSV files
        ↓
Auto Loader ingestion
        ↓
Bronze (raw Delta tables)
        ↓
Silver pipeline (cleaned tables)
        ↓
Validation job (checks Silver)
        ↓
Gold pipeline (business summaries)
```

## Technologies used

| Technology | How this project uses it |
| --- | --- |
| Databricks | Runs ingestion jobs, pipelines, and transformations. |
| Python | Generates sample data and contains job and pipeline code. |
| PySpark | Reads, filters, joins, and aggregates data. |
| Auto Loader | Incrementally discovers CSV files and loads them into Bronze. |
| Delta Lake | Stores Bronze, Silver, and Gold tables. |
| Unity Catalog | Organizes the tables in the `workspace` catalog. |
| Spark Declarative Pipelines | Defines Silver and Gold tables with Python decorators. |
| Databricks Asset Bundles (DAB) | Deploys jobs and pipelines from YAML files. |
| VS Code | Local project development and Databricks CLI commands. |

## Data in the project

The generator creates six CSV datasets in `data/batch_01/`:

| Dataset | Main identifier | Important fields |
| --- | --- | --- |
| Customers | `customer_id` | Name, city, registration date |
| Products | `product_id` | Product name, category, price |
| Orders | `order_id` | Customer, order date, status |
| Order items | `order_item_id` | Order, product, quantity, unit price |
| Payments | `payment_id` | Order, amount, payment status |
| Returns | `return_id` | Order, reason, refund amount |

Run the generator from the project root with:

```powershell
python scripts/generate_data.py
```

The sample generator deliberately gives the first product a price of `-500`. This is useful for seeing Silver remove an invalid product, but it is test data rather than a realistic product price.

## Medallion layers

### Bronze: raw ingested data

Bronze tables are stored in the `workspace.bronze` schema:

```text
workspace.bronze.customers
workspace.bronze.products
workspace.bronze.orders
workspace.bronze.order_items
workspace.bronze.payments
workspace.bronze.returns
```

`src/ingestion/ingest_dataset.py` is a reusable Auto Loader script. It takes a dataset name, reads CSV files from the ShopSphere Volume, and writes to the matching Bronze Delta table. Each dataset uses its own schema and checkpoint folders so Auto Loader can track discovered files and support incremental ingestion.

`resources/jobs/ingestion_job.yml` defines six tasks, one per dataset. The Bronze layer keeps source data for traceability; cleaning happens downstream.

### Silver: cleaned and related data

`src/pipelines/silver/silver_pipeline.py` defines six materialized views in the `workspace.silver` schema. The `@dp.materialized_view` decorator tells Databricks to create a managed pipeline table from the function's returned DataFrame.

The Silver transformations:

- Remove rows that are missing their main ID.
- Remove duplicate IDs with `dropDuplicates`.
- Remove products with a missing ID or a price that is not positive.
- Remove order items with a non-positive quantity or unit price.
- Keep orders, payments, returns, and order items only when their referenced customer, order, or product exists in Silver.

The six output tables are `customers`, `products`, `orders`, `order_items`, `payments`, and `returns` under `workspace.silver`.

For example, the generated product priced at `-500` remains in Bronze but is filtered out of Silver. `dropDuplicates` keeps one row per ID, but it does not choose the newest record. If latest-record handling is needed, add an update timestamp and define a clear ordering rule.

### Validation: check cleaned Silver tables

`src/jobs/validate_data.py` checks the six Silver tables for missing or duplicate IDs, invalid prices, quantities and amounts, allowed order and payment statuses, and broken relationships. Duplicate checks count every extra row after the first, and the report shows the number of affected rows for each rule. The job stores the overall failure count and status as Databricks task values.

`resources/jobs/validation_job.yml` uses those task values in an If/Else condition. If errors remain, the failure branch intentionally fails the validation job. If there are no errors, the passed branch runs.

Validation is placed **after Silver** in the main workflow. This allows Silver to filter known bad rows before validation checks the cleaned output. The raw values remain available in Bronze.

### Gold: business summaries

`src/pipelines/gold/gold_pipeline.py` reads the Silver tables and creates two materialized views in `workspace.gold`:

| Gold table | What it contains |
| --- | --- |
| `order_summary` | One row per order, including customer, date, status, item total, payment total, and refund total. |
| `product_sales` | One row per product, including category, units sold, and gross sales. |

Gold reads its inputs using fully qualified names such as `workspace.silver.orders`, because the Silver tables are produced by a separate pipeline.

## Jobs and pipelines

| Resource | File | Purpose |
| --- | --- | --- |
| Ingestion job | `resources/jobs/ingestion_job.yml` | Loads the six CSV datasets into Bronze. |
| Validation job | `resources/jobs/validation_job.yml` | Checks Silver and branches based on the result. |
| Silver pipeline | `resources/pipelines/silver_pipeline.yml` | Publishes cleaned tables to `workspace.silver`. |
| Gold pipeline | `resources/pipelines/gold_pipeline.yml` | Publishes summary tables to `workspace.gold`. |
| Main job | `resources/jobs/main_job.yml` | Runs ingestion, Silver, validation, and Gold in order. |

The main workflow is:

1. **Ingestion** runs the ingestion job.
2. **Silver** cleans and relates the Bronze tables.
3. **Validation** checks the Silver tables. If validation fails, the main workflow stops before Gold.
4. **Gold** refreshes the two business summary tables.

## Deploy and run

The bundle configuration is in `databricks.yml`. From the project root, use a terminal where the Databricks CLI is installed and configured:

```powershell
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

To run one part at a time for learning, open Databricks **Workflows** and run the ingestion job or the `shopsphere_silver` and `shopsphere_gold` pipelines.

To run everything, open **Workflows**, select `shopsphere_main_job`, and start a run. Review each task's status and open its logs if a step fails. Confirm that these tables exist and contain rows:

```text
workspace.silver.customers
workspace.silver.products
workspace.silver.orders
workspace.silver.order_items
workspace.silver.payments
workspace.silver.returns
workspace.gold.order_summary
workspace.gold.product_sales
```

## Project layout

```text
data/batch_01/           Generated CSV files
resources/jobs/          Databricks job YAML definitions
resources/pipelines/     Silver and Gold pipeline YAML definitions
scripts/generate_data.py Sample data generator
src/ingestion/           Auto Loader ingestion code
src/jobs/                Validation and job helper code
src/pipelines/silver/    Silver transformations
src/pipelines/gold/      Gold aggregations
databricks.yml           Databricks Asset Bundle configuration
```

## Current scope and next improvements

This is a learning project with a small generated dataset. A useful next step is to record a source/update timestamp and keep the latest version of duplicate business IDs. Capture a successful main-job run with sample row counts here after deploying to Databricks.

The full workflow should be considered verified only after `shopsphere_main_job` completes successfully in your Databricks workspace.
