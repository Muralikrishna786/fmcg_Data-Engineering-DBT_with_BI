# fmcg_Data-Engineering-DBT_with_BI


# FMCG Data Engineering Pipelin

An end-to-end FMCG data engineering project built with **Databricks, PySpark, Delta Lake, and SQL**. The pipeline ingests customer, product, gross-price, and order data; applies cleaning and standardization; publishes dimension and fact tables across Bronze, Silver, and Gold layers; and exposes an enriched Gold view to a Databricks SQL dashboard.

> **Project status:** This README is based on the notebooks and dashboard definition in the supplied `consolidated_pipeline.zip`. The daily 11:00 PM job schedule is included because it was reported by the project owner; the actual Job configuration/export was not present in the ZIP, so its task graph, timezone, retries, and compute settings could not be verified.

---

## 1. Project objectives

- Organize source data into a Medallion-style Bronze, Silver, and Gold architecture.
- Ingest customer, product, pricing, and order datasets.
- Clean and standardize dimension and fact data with PySpark.
- Store intermediate and curated data as Delta tables.
- Use Delta Lake `MERGE` operations to synchronize child data with parent/company tables.
- Support both full-load and incremental-load processing for order facts.
- Create an enriched SQL view for analytics and a Databricks dashboard for business reporting.
- Run the pipeline on a daily schedule (reported as 11:00 PM).

## 2. Technology stack

| Technology | Use in this project |
|---|---|
| Databricks Free Edition | Notebook development and job scheduling (as reported) |
| Apache Spark / PySpark | Data ingestion, transformation, joins, aggregations |
| Delta Lake | Bronze/Silver/Gold storage and `MERGE` operations |
| Unity Catalog | Catalog and schema organization |
| Amazon S3 | Source landing and processed-file locations |
| SQL | Enriched analytical view |
| Databricks AI/BI dashboard | Revenue, quantity, product, and channel reporting |

## 3. Repository structure

```text
consolidated_pipeline/
│
├── 1_setup/
│   ├── setup_catalog.py
│   ├── dim_date_table_creation.py
│   └── utilities.py
│
├── 2_dimension_data_processing/
│   ├── 1_customer_data_processing.py
│   ├── 2_products_data_processing.py
│   └── 3_pricing_data_processing.py
│
├── 3_fact_data_processing/
│   ├── 1_full_load_fact.py
│   └── 2_incremental_load_fact.py
│
├── AtliQon BI 360.lvdash.json
└── Normalized View.dbquery.ipynb
```

The Python files are Databricks notebook source exports (they contain Databricks cell markers and `%run` / `%sql` magic commands); they are intended to be imported or used as Databricks notebooks, not necessarily executed as ordinary standalone Python scripts.

## 4. Architecture and data flow

```text
                         Amazon S3
              ┌──────────────────────────┐
              │ customers / products /   │
              │ gross_price / orders     │
              └────────────┬─────────────┘
                           │
                 Landing / source files
                           │
                           ▼
                  BRONZE - Raw Delta
             Source columns + ingestion metadata
                           │
                           ▼
                SILVER - Cleaned Delta
       Type handling, deduplication, standardization,
             validation, joins and enrichment
                           │
                           ▼
                  GOLD - Curated Delta
          Child dimensions and child fact tables
                           │
               Delta MERGE to parent tables
                           │
                           ▼
             fmcg.gold analytical tables
                           │
                           ▼
           vw_fact_orders_enriched (SQL view)
                           │
                           ▼
                AtliQon BI 360 dashboard
```

### Catalog and schemas

`1_setup/setup_catalog.py` creates the `fmcg` catalog and these schemas:

- `fmcg.bronze`
- `fmcg.silver`
- `fmcg.gold`

`1_setup/utilities.py` defines the schema-name variables `bronze_schema`, `silver_schema`, and `gold_schema`.

The processing notebooks use widgets for `catalog` and `data_source`. The default catalog is `fmcg`; the default data source depends on the notebook (`customers`, `products`, `gross_price`, or `orders`).

## 5. Setup notebooks

### `1_setup/setup_catalog.py`

Creates the catalog and the Bronze, Silver, and Gold schemas if they do not already exist.

### `1_setup/utilities.py`

Defines reusable schema variables:

```python
bronze_schema = "bronze"
silver_schema = "silver"
gold_schema = "gold"
```

Other notebooks load this file using `%run`. The current exported notebooks contain a user-specific absolute Workspace path in that `%run` statement. Update it to the actual location in your Databricks workspace if the project is imported under a different user or folder.

### `1_setup/dim_date_table_creation.py`

Generates a monthly date dimension from `2024-01-01` through `2025-12-01`. It derives:

- `date_key` (`yyyyMM`)
- `year`
- `month_name`
- `month_short_name`
- `quarter`
- `year_quarter`

The output is saved as `fmcg.gold.dim_date`.

**Note:** This is a month-grain date dimension: it creates one row per month start, not one row per calendar day.

## 6. Dimension processing

### 6.1 Customer dimension — `1_customer_data_processing.py`

**Source:** S3 path constructed as `s3://sports-dbase/{data_source}/*.csv` (default `data_source=customers`).

**Bronze**
- Reads CSV with header and schema inference.
- Adds `read_timestamp`, source `file_name`, and `file_size`.
- Writes to `{catalog}.bronze.{data_source}` using overwrite mode.

**Silver**
- Reads the Bronze table.
- Removes duplicate rows by `customer_id`.
- Trims `customer_name`.
- Standardizes city spelling, including `Bengalore` → `Bengaluru`, `Hyderabadd` → `Hyderabad`, and variants of `New Delhi`.
- Restricts city values to `Bengaluru`, `Hyderabad`, and `New Delhi`; other values are set to NULL.
- Applies a customer-ID-to-city correction mapping for six customer IDs in the notebook.
- Builds `customer` as `customer_name-city` (using `Unknown` when city is NULL).
- Adds constant attributes: `market=India`, `platform=Sports Bar`, and `channel=Acquisition`.
- Writes the Silver table using overwrite mode and enables Delta Change Data Feed.

**Gold**
- Selects customer attributes into `{catalog}.gold.sb_dim_customers`.
- Merges the child records into the parent table `fmcg.gold.dim_customers` using `customer_code` as the match key.

### 6.2 Product dimension — `2_products_data_processing.py`

**Source:** `s3://sports-dbase/{data_source}/*.csv` (default `products`).

**Bronze**
- Reads CSV with header and inferred schema.
- Adds ingestion timestamp, file name, and file size.
- Writes `{catalog}.bronze.{data_source}` using overwrite mode.

**Silver**
- Deduplicates on `product_id`.
- Converts category names to title case.
- Corrects the spelling `Protien` to `Protein` in product and category text.
- Derives `division` from `category`.
- Extracts text inside parentheses in `product_name` as `variant`.
- Generates `product_code` as SHA-256 of `product_name`.
- Keeps numeric `product_id` values; replaces invalid values with `999999`.
- Renames `product_name` to `product`.
- Writes selected product attributes to `{catalog}.silver.{data_source}`.

**Gold**
- Writes curated attributes to `{catalog}.gold.sb_dim_products`.
- Merges into `fmcg.gold.dim_products` using `product_code`.

### 6.3 Gross-price dimension — `3_pricing_data_processing.py`

**Source:** `s3://sports-dbase/{data_source}/*.csv` (default `gross_price`).

**Bronze**
- Reads CSV with header and inferred schema.
- Adds ingestion timestamp, file name, and file size.
- Writes `{catalog}.bronze.{data_source}` using overwrite mode.

**Silver**
- Parses `month` from multiple date formats.
- Validates `gross_price` as numeric.
- Converts negative prices to positive values.
- Replaces non-numeric price values with `0`.
- Inner joins with `fmcg.silver.products` to obtain `product_code`.
- Writes the enriched result to `{catalog}.silver.{data_source}`.

**Gold**
- Selects `product_code`, `month`, and `gross_price`.
- Derives year and ranks each product/year by non-zero price first and latest month second.
- Selects one price per product/year and renames `gross_price` to `price_inr`.
- Merges into `fmcg.gold.dim_gross_price`.

## 7. Fact processing

### 7.1 Full load — `1_full_load_fact.py`

The full-load notebook defaults to `data_source=orders`.

**Bronze**
- Reads CSV files from `s3://sports-dbase/orders/landing/*.csv`.
- Adds ingestion timestamp, file name, and file size.
- Appends rows to `{catalog}.bronze.orders`.
- Moves files from the Landing folder to the Processed folder.

**Silver**
- Reads the Bronze table.
- Removes rows where `order_qty` is NULL.
- Normalizes `customer_id` to numeric text; invalid values are replaced with `999999`.
- Removes weekday text from `order_placement_date`.
- Parses several date formats.
- Deduplicates on `order_id`, `order_placement_date`, `customer_id`, `product_id`, and `order_qty`.
- Casts `product_id` to string.
- Inner joins with `fmcg.silver.products` to add `product_code`.
- Creates or merges `{catalog}.silver.orders`.

**Gold**
- Selects order ID, date, customer code, product code, product ID, and sold quantity into `{catalog}.gold.sb_fact_orders`.
- Creates or merges the child fact table.
- Aggregates child daily facts to month start by `date`, `product_code`, and `customer_code`.
- Merges the monthly aggregates into `fmcg.gold.fact_orders`.

### 7.2 Incremental load — `2_incremental_load_fact.py`

The incremental notebook follows the same initial CSV ingestion and order-cleaning steps, with important differences:

- Appends newly read rows to the Bronze orders table.
- Overwrites a Bronze staging table (`{catalog}.bronze.staging_orders`) with the current batch.
- Moves Landing files to Processed.
- Uses the Bronze staging table as the current input batch.
- Merges the cleaned batch into the Silver orders table.
- Writes the current joined batch to `{catalog}.silver.staging_orders`.
- Creates or merges the child Gold fact table from the Silver staging batch.
- Finds the months affected by the incremental batch.
- Recalculates monthly totals from the child Gold fact table for those months.
- Merges the recalculated monthly totals into `fmcg.gold.fact_orders`.
- Drops the Bronze and Silver staging tables at the end.

The intent is to avoid rebuilding every historical month when only a subset of months receives new order data.

## 8. Analytics view and dashboard

### SQL view — `Normalized View.dbquery.ipynb`

Creates:

```sql
fmcg.gold.vw_fact_orders_enriched
```

The view combines:
- `fmcg.gold.fact_orders`
- `fmcg.gold.dim_date`
- `fmcg.gold.dim_customers`
- `fmcg.gold.dim_products`
- `fmcg.gold.dim_gross_price`

It exposes date attributes, customer and market attributes, product attributes, sold quantity, gross price, and a derived `amount_inr`:

```sql
fo.sold_quantity * gp.price_inr AS amount_inr
```

### Dashboard — `AtliQon BI 360.lvdash.json`

The dashboard definition uses `fmcg.gold.vw_fact_orders_enriched` as its dataset. The supplied JSON includes:
- Total Revenue counter (`SUM(amount_inr)`)
- Total Quantity counter (`SUM(sold_quantity)`)
- Top 10 Products by Total Revenue bar chart
- Revenue by Channel pie chart
- Filters for year, quarter, channel, month, and category

The ZIP contains the dashboard definition, not a screenshot or proof that the dashboard was successfully deployed or refreshed in a live workspace.

## 9. Running the project

A practical dependency-aware order, based on the notebook references, is:

1. Import the `consolidated_pipeline` folder into the Databricks Workspace.
2. Update the `%run` path in notebooks so it points to the imported `1_setup/utilities` notebook.
3. Run `1_setup/setup_catalog.py`.
4. Run `1_setup/dim_date_table_creation.py`.
5. Run `2_dimension_data_processing/2_products_data_processing.py` to create the product dimension needed by pricing and fact processing.
6. Run `2_dimension_data_processing/1_customer_data_processing.py`.
7. Run `2_dimension_data_processing/3_pricing_data_processing.py`.
8. Run either `3_fact_data_processing/1_full_load_fact.py` for an initial historical load, or `3_fact_data_processing/2_incremental_load_fact.py` for a new batch after the required tables exist.
9. Run `Normalized View.dbquery.ipynb`.
10. Open or deploy `AtliQon BI 360.lvdash.json` as a Databricks AI/BI dashboard and validate its dataset.

The full-load and incremental-load notebooks are separate processing strategies; do not schedule both against the same Landing batch unless that is intentional and the ingestion logic is designed to prevent double processing.

## 10. Job scheduling

The project owner reports that a Databricks Job has been created and scheduled to run every day at **11:00 PM**.

The uploaded ZIP does not include a Databricks Job export or configuration. Therefore, the following details are not confirmed by the project files:
- Which notebooks are configured as job tasks.
- Task dependency order.
- Whether the job uses full-load or incremental-load processing.
- The job timezone.
- Cluster/compute configuration.
- Retry policy, timeout, notifications, and failure handling.

Before relying on the schedule, verify that the Job task graph runs the required dimension notebooks before the fact notebook, and that it invokes the incremental-load notebook for routine daily arrivals if that is the intended operating model. Confirm the timezone in the Job schedule; 11:00 PM should be explicitly set to the intended local timezone (for example, `Asia/Kolkata`) rather than assumed.

## 11. Data quality and operational checks

Run checks before publishing or merging data.

### Check duplicate business keys

```python
from pyspark.sql import functions as F

df.groupBy("customer_id") \
  .count() \
  .filter(F.col("count") > 1) \
  .show(truncate=False)
```

Use the appropriate key for each dataset. For orders, validate the complete business key used by the MERGE condition, not only one individual column.

### Check NULLs

```python
df.filter(F.col("city").isNull()).show(truncate=False)
```

### Check uniqueness of a MERGE source

A Delta MERGE source must not contain multiple rows that match the same target row. Before each MERGE, group by the source-side match key(s) and confirm there is at most one source row for each target key. If the source contains multiple valid versions, choose the correct one using a deterministic rule such as a trusted update timestamp and `row_number()`; do not arbitrarily discard conflicting records.

### Check Landing and Processed folders

The fact notebooks move files from Landing to Processed after ingestion. Verify the file move and successful Delta write before considering a batch complete. Keep Processed files for traceability and replay.

## 12. Important implementation notes and items to review

These are observations from the supplied code, not claims that the live pipeline has already failed.

1. **Repeated file uploads and Bronze append:** The fact notebooks append each Landing batch to Bronze. Re-uploading the same CSV can append its records again. The current code does not show a persistent file-processing ledger or file-level idempotency check.
2. **Full-load reads all Bronze history:** The full-load notebook reads the entire Bronze orders table after appending the current batch. Reprocessing an already ingested file can therefore reintroduce repeated business records unless the deduplication key and source data resolve them.
3. **MERGE source uniqueness:** The order Silver and Gold MERGE operations require uniqueness for their composite match conditions. The parent monthly fact MERGE requires one source row per `(date, product_code, customer_code)`. Validate these keys before each MERGE.
4. **Customer deduplication:** The customer notebook uses `dropDuplicates(["customer_id"])`. If duplicate IDs have conflicting names or cities, Spark may retain an arbitrary row. Apply a documented deterministic survivorship rule if conflicting records are possible.
5. **Customer correction mapping:** The customer city corrections are hard-coded in the notebook. Keep these mappings in a controlled reference table or configuration if they will change over time.
6. **Product fallback IDs:** Invalid product IDs are replaced with `999999`. Multiple invalid IDs can collapse to the same fallback ID. Consider retaining invalid rows in a quarantine dataset rather than treating them as one real product.
7. **Gross-price MERGE key:** The pricing notebook chooses one record per `(product_code, year)`, but the parent merge condition shown in the file matches only on `product_code`. If the target is intended to store multiple years per product, the merge key should include `year`, and the target should enforce uniqueness at `(product_code, year)`. Otherwise, multiple yearly source rows can match one target row and trigger `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`.
8. **Hard-coded catalog/table references:** Several notebooks use literal `fmcg` table names even though they also define a `catalog` widget. This can cause inconsistency when the catalog widget is changed.
9. **Hard-coded S3 bucket and source paths:** The notebooks use `s3://sports-dbase/`. Ensure the bucket, permissions, and path are correct for the deployed environment.
10. **Date dimension grain and view join:** `dim_date` contains month-start dates, while the fact data is daily. The view joins `fo.date = dd.month_start_date`; daily fact rows not on the first of a month will not match the date dimension. If monthly attributes are intended, join on month truncation; if daily date analysis is intended, generate a daily date dimension and join on the actual date.
11. **Price selection logic:** The pricing notebook prioritizes non-zero prices and then the latest month within each year. Confirm that this is the intended business rule for annual product pricing.
12. **Inner joins:** Pricing and order processing use inner joins to the product dimension. Records with product IDs that do not match the product table are excluded. Consider an exception/quarantine output and row-count reconciliation.
13. **Staging table cleanup:** The incremental notebook drops staging tables with hard-coded `fmcg` and `orders` names rather than using the widget variables. This should be made consistent if the notebook is intended to support other catalogs or data sources.
14. **Widget behavior:** Widgets provide notebook parameters; they do not automatically make a notebook run with new values unless the relevant cells or job parameters are executed with those values. For scheduled Jobs, configure task parameters explicitly.
15. **Date parsing and invalid data:** Invalid order dates can become NULL after `try_to_date`. Add a validation/quarantine step before writing Silver or Gold.
16. **Customer and product parent tables:** The code assumes parent tables such as `fmcg.gold.dim_customers`, `fmcg.gold.dim_products`, `fmcg.gold.dim_gross_price`, and `fmcg.gold.fact_orders` already exist with compatible schemas. The ZIP does not include scripts that create all these parent tables.

## 13. Suggested production-readiness improvements

- Add a file manifest/control table with file path, size, modification time, ingestion status, row count, and processed timestamp.
- Make ingestion idempotent so the same file cannot be appended twice accidentally.
- Define and document primary/business keys and grain for every table.
- Validate source uniqueness before every Delta MERGE.
- Use deterministic deduplication based on source update time or an agreed business priority.
- Quarantine invalid dates, invalid IDs, unmatched product IDs, and invalid prices rather than silently replacing all values.
- Replace hard-coded table names, paths, and correction mappings with parameters or configuration.
- Use a daily date dimension if daily reporting is required.
- Add row-count reconciliation and data-quality checks after each layer.
- Configure Job task dependencies, timezone, retries, notifications, and failure alerts.
- Add a run audit table to record batch ID, start/end time, input files, row counts, and task status.

## 14. Troubleshooting

| Symptom | Likely area to inspect |
|---|---|
| `%run` notebook not found | Update the absolute Workspace path to `utilities` |
| Widgets not visible | Check notebook widget display area and run widget-creation cell; for Jobs, set task parameters |
| `city` is NULL | Inspect raw CSV, Bronze values, city standardization, and correction mapping |
| Ambiguous `city` after join | Rename one side (for example, `fixed_city`) and use qualified columns |
| `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` | Check duplicate source keys against the exact MERGE condition |
| Re-uploaded file duplicates records | Inspect Bronze append history and add file-level idempotency |
| Missing fact rows | Check inner join to products and unmatched product IDs |
| Date dimension attributes are NULL | Check month-grain date dimension versus daily fact-date join |
| Job fails at night | Inspect task order, parameters, permissions, S3 access, compute availability, and task logs |

## 15. Key output tables and view

The following names are visible in the supplied code. Some parent tables are assumed to exist before the notebooks run.

| Layer | Object | Purpose |
|---|---|---|
| Gold | `fmcg.gold.dim_date` | Monthly date dimension |
| Bronze/Silver | `fmcg.{bronze,silver}.customers` | Customer source and cleaned data |
| Gold | `fmcg.gold.sb_dim_customers` | Child customer dimension |
| Gold | `fmcg.gold.dim_customers` | Parent customer dimension |
| Bronze/Silver | `fmcg.{bronze,silver}.products` | Product source and cleaned data |
| Gold | `fmcg.gold.sb_dim_products` | Child product dimension |
| Gold | `fmcg.gold.dim_products` | Parent product dimension |
| Bronze/Silver | `fmcg.{bronze,silver}.gross_price` | Price source and enriched data |
| Gold | `fmcg.gold.sb_dim_gross_price` | Child price data |
| Gold | `fmcg.gold.dim_gross_price` | Parent price dimension |
| Bronze/Silver | `fmcg.{bronze,silver}.orders` | Order source and cleaned data |
| Gold | `fmcg.gold.sb_fact_orders` | Child daily fact |
| Gold | `fmcg.gold.fact_orders` | Parent monthly fact |
| Gold | `fmcg.gold.vw_fact_orders_enriched` | Analytics view for dashboard |

---

## 16. Project summary

This project implements a Databricks-based FMCG analytics pipeline using a Bronze/Silver/Gold architecture. It processes customer, product, gross-price, and order data with PySpark and Delta Lake, creates curated dimensions and fact tables, supports full and incremental order processing, and provides an enriched SQL view for dashboard reporting.

The supplied project also includes a Databricks AI/BI dashboard definition with revenue, quantity, product, channel, and time/category filtering. A daily 11:00 PM Job schedule has been reported by the project owner; the live Job configuration should be checked in Databricks to confirm its exact tasks and operational settings.
