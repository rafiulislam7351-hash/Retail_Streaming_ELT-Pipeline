# Gold Layer Validation & Testing

## Overview

This folder documents the validation performed against the Gold layer of the
**Global Retail Supply Chain & Inventory Intelligence Platform**.

The validation focused on the five SCD Type 2 dimensions and the `fact_retail`
fact table. The objective was to check dimensional integrity, historical
validity, referential integrity, financial calculations, inventory logic,
purchasing, shipments, returns, forecasting, and general data quality before
using the Gold layer for executive analytics.

## Gold models covered

- `dim_customer`
- `dim_product`
- `dim_supplier`
- `dim_store`
- `dim_warehouse`
- `fact_retail`

## Validation areas

### 1. Dimension integrity

Checked dimension row counts, surrogate-key uniqueness, and natural-key
coverage for the five dimensions.

### 2. SCD Type 2 history

Validated:
- Invalid validity intervals (`valid_from` / `valid_to`).
- More than one current version for an entity.
- Overlapping historical validity intervals.
- Overlap between baseline records and snapshot history.

The baseline records represent the earliest source event available before the
snapshot history begins. They do not claim to reconstruct changes that
occurred before the available source-event history.

### 3. Fact-table integrity

Checked:
- Event count and distinct `event_id` count.
- Event-type distribution.
- Missing dimension foreign keys.
- Dimension-key relationships and event-time validity.
- Date dimension key coverage.

### 4. Sales reconciliation

Validated the calculation:

```sql
total_amount =
    gross_amount
    - discount_amount
    + tax_amount
    + shipping_cost
```

The reported reconciliation found **0 inconsistent sales events**.

### 5. Inventory reconciliation

The first inventory check omitted reserved stock and reported 7,909 mismatches.
After inspecting sample rows, the correct calculation was identified:

```sql
available_stock =
    opening_stock
    + received_quantity
    - sold_quantity
    - damaged_quantity
    + returned_quantity
    - reserved_quantity
```

The corrected check reported **0 inconsistent inventory events**.

### 6. Inventory status

Compared `available_stock` with `reorder_point` by `stock_status`.

Reported results:

| Stock status | Events | At or below reorder point |
|---|---:|---:|
| Healthy | 7,935 | 0 |
| Reorder Required | 28 | 28 |
| Low Stock | 12 | 12 |

### 7. Date dimension

Checked missing `date_key` values. The 7,975 fact records were associated with
one distinct date key (`20261206`), corresponding to the available event date
in this dataset.

### 8. Purchase validation

Checked total ordered and received quantities and identified over-received
purchase events. The reported over-received event count was **0**.

### 9. Shipment validation

Checked shipping distance and emissions totals and searched for negative
distance or emissions values. The reported invalid shipment count was **0**.

### 10. Return validation

Checked for negative return quantities and refund amounts. The reported
invalid-record count was **0**.

### 11. Forecast and critical-column checks

Forecast-error and critical-column-null checks were prepared in the validation
sequence. Their final result values were not captured in the available
conversation history, so they are not reported here as passed.

### 12. dbt schema tests

A `models/schema.yml` file was prepared with tests for all six Gold models.
The definitions include `unique`, `not_null`, and `relationships` tests.
The final full-project `dbt test` result must be recorded after execution.

## Key reported results

| Check | Reported result |
|---|---:|
| Fact rows | 7,975 |
| Distinct event IDs | 7,975 |
| Duplicate event IDs | 0 |
| Missing dimension keys | 0 |
| Invalid SCD2 date ranges | 0 |
| Multiple current versions | 0 |
| Historical overlaps | 0 |
| Baseline/snapshot overlaps | 0 |
| Sales reconciliation mismatches | 0 |
| Corrected inventory mismatches | 0 |
| Over-received purchase events | 0 |
| Invalid shipment events | 0 |
| Invalid return records | 0 |

## Files

- `README.md` — explains the Gold-layer validation scope and reported results.
- `gold_validation.py` — stores the 26-step SQL validation sequence.

## Notes on the Python query file

The SQL was reconstructed from the available conversation history. Some of
the original query text was not present in the recovered history; those steps
are explicitly marked in the Python file as reconstructed or requiring
confirmation. Review those marked queries against the original Fabric SQL
before treating the file as a verbatim record of the queries executed.
