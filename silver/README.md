# Silver Layer — Streaming Data Transformation

## Overview

The Silver layer transforms the incoming Bronze retail event data into structured,
typed, deduplicated, and quality-checked Delta data using **PySpark Structured
Streaming in Microsoft Fabric**.

The notebook `transformationLayer.ipynb` reads the Bronze Delta stream from the
`bronze/retailStream` table, expands the event array, selects and casts the
retail fields, applies duplicate and data-quality handling, and writes the
processed stream into Silver Delta storage.

The notebook also maintains two additional Silver outputs:

- `silver_retail_quarantine` — records that fail the defined Silver data-quality
  checks.
- `silver_order_line_current` — latest order-line state maintained using CDC
  logic on `order_line_id`.

## Processing Architecture

```text
Bronze Delta table
bronze/retailStream
        |
        v
Read as a Spark Structured Streaming DataFrame
        |
        v
Explode the events array
        |
        v
Select fields and cast data types
        |
        v
Watermark + event deduplication
        |
        v
Silver data-quality validation
       / \
      /   \
     v     v
Valid   Invalid
 data    data
  |       |
  v       v
silver   silver_retail_quarantine
Delta    (Delta append via foreachBatch)
  |
  +--> Idempotent MERGE into silver_retail_obt
  |
  +--> Order-line CDC into silver_order_line_current
  |
  +--> Daily event_date partitioned Delta stream
       at silver/silverRetailStream
```

## 1. Read Bronze Streaming Data

The notebook reads the Bronze Delta table as a streaming DataFrame using
` spark.readStream `:

```python
silver_df = (
    spark.readStream
    .format("delta")
    .load(BRONZE_TABLE_PATH)
)
```

The Bronze table contains an `events` array. Each array element represents an
individual retail event.

## 2. Explode the Events Array

The nested `events` array is expanded so that each event becomes an individual
row:

```python
silver_df = silver_df.select(
    explode("events").alias("events")
)
```

This makes the event attributes available for column-level selection and
transformation.

## 3. Select Columns and Cast Data Types

The notebook extracts the event attributes from the nested `events` structure
and creates a flat Silver schema.

The selected data covers:

| Data domain | Representative columns |
|---|---|
| Event and transaction | `event_id`, `event_type`, `event_timestamp`, `transaction_id` |
| Orders | `order_id`, `order_line_id`, `order_number`, `order_status`, `order_date` |
| Customer | `customer_id`, `customer_name`, `customer_email`, `customer_country`, `customer_segment` |
| Product | `product_id`, `sku`, `product_name`, `category_id`, `product_category`, `brand` |
| Supplier | `supplier_id`, `supplier_name`, `supplier_country`, `supplier_rating`, `supplier_lead_time_days` |
| Store and warehouse | `store_id`, `store_name`, `warehouse_id`, `warehouse_name`, location fields |
| Inventory | `opening_stock`, `received_quantity`, `sold_quantity`, `returned_quantity`, `damaged_quantity`, `reserved_quantity`, `available_stock` |
| Purchasing | `purchase_order_id`, `purchase_order_quantity`, `purchase_received_quantity` |
| Sales and payment | `order_quantity`, `unit_price`, `gross_amount`, `discount_amount`, `tax_amount`, `total_amount`, payment fields |
| Shipment | `shipment_id`, `tracking_number`, `shipping_carrier`, `shipping_distance_km`, `shipping_emissions_kg` |
| Returns | `return_id`, `is_returned`, `return_reason`, `refund_amount` |
| Forecast | `forecast_demand`, `actual_demand`, `forecast_error`, `forecast_accuracy_percentage` |
| Quality and metadata | `quality_check_status`, `temperature_celsius`, `source_system`, `source_region`, `schema_version` |

The notebook explicitly casts timestamps, numeric values, integers, and Boolean
attributes to Spark data types. This produces a consistent, queryable schema
rather than leaving all incoming event values in their original JSON types.

## 4. Watermarking and Deduplication

The stream uses a one-day event-time watermark and removes duplicate events
using the combination of `event_id` and `event_timestamp`:

```python
silver_df = (
    silver_df
    .withWatermark("event_timestamp", "1 day")
    .dropDuplicates(["event_id", "event_timestamp"])
)
```

The watermark bounds the amount of event-time state Spark retains for
streaming deduplication.

## 5. Data Quality Validation

The notebook defines invalid records using these conditions:

- `event_id` is null.
- `record_updated_at` is null.
- `event_timestamp` is null.
- `order_quantity` is negative.
- `sold_quantity` is negative.
- `unit_price` is negative.

Valid and invalid records are separated:

```python
all_df = silver_df

silver_df = all_df.filter(~invalid_condition)
error_df = all_df.filter(invalid_condition)
```

Invalid records receive the error reason:

```text
Failed Silver data quality validation
```

## 6. Quarantine Invalid Records

Invalid records are written separately to the Delta table
`silver_retail_quarantine` using `foreachBatch` and append mode.

A dedicated checkpoint location is configured for the quarantine streaming
query. This keeps rejected records available for inspection instead of silently
discarding them.

## 7. Idempotent Silver Upsert

The notebook writes valid records to `silver_retail_obt` using a
`foreachBatch` function.

Within each micro-batch:

1. Empty batches are skipped.
2. Rows are ranked by `event_id`.
3. The row with the latest `record_updated_at` is retained for each event.
4. If the target table does not exist, it is created.
5. Otherwise, a Delta Lake `MERGE` is performed using `event_id`.

The merge behavior is:

- Update a matched target row only when the incoming
  `record_updated_at` is newer.
- Insert a row when its `event_id` does not already exist.

This makes repeated processing of the same event safer and prevents an older
version from overwriting a newer target version.

## 8. Order-Line CDC

The notebook maintains `silver_order_line_current` as the latest state of each
order line, using `order_line_id` as the merge key.

For every micro-batch:

1. Empty batches are skipped.
2. Rows with null `order_line_id` are filtered out.
3. The latest row is selected using `record_updated_at` descending, followed
   by `event_timestamp` descending.
4. If the target does not exist, non-deleted rows initialize the table.
5. Otherwise, a Delta `MERGE` applies the incoming changes.

CDC behavior:

- A newer record with `is_deleted = true` deletes the matching target row.
- A newer non-deleted record updates the matching target row.
- A non-deleted record with no target match is inserted.

This table represents the current order-line state rather than the full event
history.

## 9. Daily Partitioning and Silver Delta Output

The notebook derives `event_date` from `event_timestamp`:

```python
silver_df = silver_df.withColumn(
    "event_date",
    to_date(col("event_timestamp"))
)
```

It then writes the valid streaming records in append mode to the Silver Delta
location, partitioned by `event_date`.

The output table is:

```text
silver.silverRetailStream
```

The configured storage path is the `silver/silverRetailStream` Delta table in
the `DataStorage` Lakehouse.

Daily partitioning organizes the output by event date and supports
date-oriented reads and maintenance.

## 10. Checkpoints

The notebook configures separate checkpoint locations for the streaming
outputs:

- Quarantine stream.
- Idempotent OBT stream.
- Order-line CDC stream.
- Partitioned Silver Delta stream.

Checkpoints allow Structured Streaming to track progress and recover its
streaming state. Keep checkpoint locations stable between restarts of the same
streaming query; changing or deleting them can affect recovery and replay
behavior.

## Outputs

| Output | Purpose | Write behavior |
|---|---|---|
| `silver.silverRetailStream` | Structured Silver event stream | Delta append, partitioned by `event_date` |
| `silver_retail_quarantine` | Invalid records and their error reason | Delta append using `foreachBatch` |
| `silver_retail_obt` | Idempotent event-level upsert table | Delta `MERGE` on `event_id` |
| `silver_order_line_current` | Latest order-line state | CDC `MERGE` on `order_line_id` |

## Technologies Used

- Microsoft Fabric
- OneLake
- PySpark
- Spark Structured Streaming
- Delta Lake
- Delta `MERGE`
- Watermarking and streaming deduplication
- `foreachBatch`
- Change Data Capture (CDC)

## Important Implementation Notes

- The one-day watermark is the event-time deduplication state threshold; it is
  not a general-purpose data-retention policy.
- The notebook uses separate streaming queries and checkpoint locations for
  its different outputs.
- The Silver quality rules are the specific checks listed in this document;
  they do not imply that every business attribute has been validated.
- The `silver_retail_obt` event-level table, the order-line current-state table,
  and the partitioned `silverRetailStream` output serve different purposes.
- Review the notebook's streaming-query lifecycle and start/stop behavior when
  operationalizing the workload in Fabric.

---

**Part of the Global Retail Supply Chain & Inventory Intelligence Platform.**
