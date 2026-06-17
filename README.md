# HEMA Retail Sales Pipeline

ETL pipeline for the Retail Sales service that publishes data into the AWS Glue
Data Catalog following a medallion architecture (bronze, silver, gold).

## Overview

The pipeline ingests the Superstore sales dataset, cleans and conforms it, and
produces two curated gold datasets:

- **Sales** — order-level facts (Order ID, Order Date, Shipment Date, Shipment Mode, City)
- **Customer** — customer dimension with rolling order metrics (last month,
  last 6 months and all-time order counts, relative to the dataset's latest
  date)

Silver and gold are partitioned by order date (`year` / `month` / `day`) and
registered in the Glue Data Catalog so they are discoverable across the data mesh.

## Layers

| Layer  | Format  | Description                                                          |
| ------ | ------- | ------------------------------------------------------------------- |
| Bronze | Parquet     | Immutable arrival log, raw files appended as-is, partitioned by `ingest_date` |
| Silver | Parquet | Cleaned, typed data, partitioned by order date                      |
| Gold   | Parquet | Business-ready Sales and Customer datasets                          |

## Schema evolution

The silver and gold writes use the Glue sink with `enableUpdateCatalog` and
`updateBehavior=UPDATE_IN_DATABASE`. New attributes flowing in from upstream are
added to the Glue Data Catalog table schema automatically, and new partitions are
registered on every run, so downstream consumers see schema changes transparently
without a separate in bronze layer.

## Incremental processing

The file-driven jobs use **Glue job bookmarks** so each run only processes data it
has not seen before:

- `bronze_ingest` reads only new added files, appends them to the immutable arrival
  log, and `job.commit()` advances the bookmark. Empty batches exit early with
  `status=success_empty`.
- `silver_transform` reads only new bronze files. Because bookmarks process each
  file exactly once, appending to silver never duplicates rows.
- `gold_sales` reads only new silver rows (bookmark on the silver catalog table),
  collapses them to one row per order, and appends to its date partitions (merge).
- `gold_customer` reads all of silver with a full `overwrite`. This is required    because the all-time totals need the full history and the rolling windows shift daily.