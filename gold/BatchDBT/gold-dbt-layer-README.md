# Gold Layer — dbt Transformation

## Overview

This directory documents the **dbt transformation layer** of the Global Retail
Supply Chain & Inventory Intelligence Platform.

The dbt layer transforms the Silver source data into a dimensional model for
analytics and executive reporting. It builds five historized dimensions using
dbt snapshots and reusable macros, then creates the `fact_retail` fact table
with dimension surrogate keys and event-time-aware joins.

> **Scope:** This README covers the dbt Gold layer only. It does not document
> the streaming/operational processing layer.

## Architecture

```text
Silver source
silver.silverRetailStream
        |
        v
      dbt
        |
        +-----------------------------+
        |                             |
        v                             v
  dbt Snapshots                 Baseline models
  (SCD Type 2)                  (initial history)
        |                             |
        +-------------+---------------+
                      |
                      v
             Gold dimensions
       +--------------+--------------+
       |              |              |
       v              v              v
  dim_customer   dim_product   dim_supplier
       |              |              |
       +--------------+--------------+
                      |
             +--------+--------+
             |                 |
             v                 v
         dim_store        dim_warehouse
             |                 |
             +--------+--------+
                      |
                      v
                 fact_retail
                      |
                      v
           Power BI / executive analytics
```

## 1. Source

The dbt models use the Silver table declared in the dbt source configuration:

```yaml
version: 2

sources:
  - name: silver
    description: Source data from silver
    tables:
      - name: silverRetailStream
```

The source is referenced in dbt using:

```sql
{{ source('silver', 'silverRetailStream') }}
```

The project also uses `ref()` to define dependencies between dbt models,
snapshots, and macros.

## 2. SCD Type 2 Snapshots

Five dbt snapshots track changes to entity attributes:

| Snapshot | Natural key | Strategy |
|---|---|---|
| `dim_customer_snapshot` | `customer_id` | `check` |
| `dim_product_snapshot` | `product_id` | `check` |
| `dim_supplier_snapshot` | `supplier_id` | `check` |
| `dim_store_snapshot` | `store_id` | `check` |
| `dim_warehouse_snapshot` | `warehouse_id` | `check` |

The snapshots use `record_updated_at` as the update timestamp and check
configured business attributes for changes.

The snapshot history provides SCD Type 2 validity metadata:

- `dbt_valid_from`
- `dbt_valid_to`

A NULL `dbt_valid_to` represents the current snapshot version.

## 3. Baseline Models

The project includes one baseline model for each dimension:

- `dim_customer_baseline`
- `dim_product_baseline`
- `dim_supplier_baseline`
- `dim_store_baseline`
- `dim_warehouse_baseline`

The baseline models capture the earliest available source event for each
entity before its snapshot history begins. They provide an initial historical
version where snapshot tracking started after source events were already
available.

The baseline history is combined with snapshot history to build the complete
dimension output available from the retained source data.

**Historical limitation:** baseline records use the earliest available source
event. They cannot reconstruct changes that occurred before the available
source-event history.

## 4. Reusable SCD Type 2 Dimension Macro

The macro `generate_scd2_dimension` is used to build the five dimension models
from their baseline and snapshot inputs.

It accepts configuration for:

- Snapshot model name.
- Baseline model name.
- Natural-key column.
- Selected business columns.
- Surrogate-key column name.

The macro creates a surrogate key from the natural key and validity start
timestamp, selects the configured attributes, standardizes the validity
columns, and combines baseline and snapshot records using `UNION ALL`.

Each dimension model calls the macro with its own configuration rather than
repeating the SCD Type 2 SQL.

## 5. Dimension Configuration

The reusable settings are maintained in `dimension_config` in
`dbt_project.yml`.

Each dimension defines:

| Configuration | Purpose |
|---|---|
| `source_model` | Configured source model name |
| `snapshot_name` | dbt snapshot used for history |
| `baseline_model` | Initial baseline model |
| `pk_column` | Natural-key column |
| `selected_columns` | Business attributes included in the dimension |
| `surrogate_key_column` | Dimension surrogate-key column |
| `order_by_column` | Configured ordering column |

The surrogate-key names are explicitly configured:

| Dimension | Surrogate key |
|---|---|
| `dim_customer` | `customer_key` |
| `dim_product` | `product_key` |
| `dim_supplier` | `supplier_key` |
| `dim_store` | `store_key` |
| `dim_warehouse` | `warehouse_key` |

## 6. Gold Dimension Models

The five dimension models are:

| Model | Natural key | Surrogate key |
|---|---|---|
| `dim_customer` | `customer_id` | `customer_key` |
| `dim_product` | `product_id` | `product_key` |
| `dim_supplier` | `supplier_id` | `supplier_key` |
| `dim_store` | `store_id` | `store_key` |
| `dim_warehouse` | `warehouse_id` | `warehouse_key` |

Each dimension contains the selected business attributes and SCD Type 2
tracking columns:

- `valid_from`
- `valid_to`
- `is_current`

The surrogate key identifies a particular historical version of an entity,
while the natural key identifies the entity across versions.

## 7. Fact Table — `fact_retail`

The `fact_retail` model builds the Gold fact table from the Silver source events.

It includes:

- Event and transaction identifiers.
- Order and purchase-order attributes.
- Shipment and return attributes.
- Sales, inventory, purchase, shipment, and forecast measures.
- Payment, quality, and source metadata.
- Five dimension surrogate keys.
- `date_key` from `dim_date`.

### SCD Type 2 dimension joins

The fact model dynamically generates joins using `dimension_config`.

Each dimension join matches the source natural key and checks whether the
event timestamp falls within the dimension version's validity interval:

```sql
source.event_timestamp >= dimension.valid_from
AND (
    source.event_timestamp < dimension.valid_to
    OR dimension.valid_to IS NULL
)
```

This ensures that each fact event is associated with the dimension version
that was valid at the event time.

### Date dimension

The fact model joins `dim_date` using the source event date and the date
dimension's `full_date`, producing `date_key`.

## 8. Other Macros

### `generate_dimension`

A separate reusable macro for generating a latest-record dimension from a
source model. It selects the latest row per natural key using `ROW_NUMBER()`
and creates a surrogate key.

### `generate_schema_name`

Customizes dbt schema naming. It uses the target schema when no custom schema
is supplied, otherwise it uses the explicitly configured custom schema.

## 9. dbt Data Tests

The model-level tests are defined in `models/schema.yml`.

The YAML covers all six Gold models:

- `dim_customer`
- `dim_product`
- `dim_supplier`
- `dim_store`
- `dim_warehouse`
- `fact_retail`

Configured tests include:

| Test | Purpose |
|---|---|
| `unique` | Checks surrogate-key or event-ID uniqueness |
| `not_null` | Checks required identifiers and SCD fields |
| `relationships` | Checks fact foreign keys against their dimension tables |

The fact table's five dimension keys are tested against the corresponding
dimension surrogate-key columns.

Additional SQL validation was performed separately for SCD Type 2 validity
ranges, multiple current versions, historical overlaps, baseline/snapshot
overlaps, fact foreign keys, and business-measure reconciliation. Those checks
are documented separately in the Gold validation folder.

## 10. Running the dbt Layer in Microsoft Fabric

This project is executed through the **Microsoft Fabric dbt Job item**.

Use the Fabric dbt Job interface to run the required dbt operations in
dependency order:

1. Run snapshots to capture entity changes.
2. Build baseline and dimension models.
3. Build `dim_date` and `fact_retail`.
4. Run the dbt data tests.

The project should be tested after model changes. Review the job output and
test results for compilation errors, model failures, and failed data tests.

## Project Components

| Component | Responsibility |
|---|---|
| Source YAML | Declares the Silver source table |
| `dbt_project.yml` | Project settings and dimension configuration |
| Snapshot SQL files | Capture SCD Type 2 history |
| Baseline SQL models | Establish initial available entity history |
| Dimension SQL models | Build Gold dimensions |
| `fact_retail.sql` | Build the dimensional fact table |
| `dim_date.sql` | Provide the date dimension |
| `generate_scd2_dimension.sql` | Reusable SCD Type 2 dimension generation |
| `generate_dimension.sql` | Reusable latest-record dimension generation |
| `generate_schema.sql` | Custom schema naming |
| `schema.yml` | dbt model data tests |

## Outcome

The dbt Gold layer provides a historized dimensional model and a fact table
that associates retail events with the correct SCD Type 2 dimension versions.
It is designed to support consistent reporting, Power BI semantic modeling,
and executive analytics.

---

**Part of the Global Retail Supply Chain & Inventory Intelligence Platform.**
