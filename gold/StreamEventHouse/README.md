# Retail Eventhouse — KQL Dashboard Queries

This directory contains the KQL queries used to build the **Retail Real-Time Operations Dashboard** for the Global Retail Supply Chain & Inventory Intelligence Platform.

The queries read from the `silverRetailStream` external table in the Eventhouse database.

## Directory Contents

- `retail_eventhouse_dashboard.kql` — All nine dashboard queries, organized with comments and section headings.
- `README.md` — Setup instructions, dashboard mapping, and data-grain considerations.
- `images/` — Dashboard screenshots.

## Dashboard Preview

### Dashboard — Overview

![Retail Real-Time Operations Dashboard - Overview](images/retail_eventhouse_dashboard_01.png)

### Dashboard — Operations & Performance

![Retail Real-Time Operations Dashboard - Operations](images/retail_eventhouse_dashboard_02.png)

## Prerequisites

1. A Microsoft Fabric workspace with the project Eventhouse/KQL database available.
2. The external table `silverRetailStream` registered and queryable in that database.
3. Permission to query the database and create or edit a dashboard.

These scripts use **KQL (Kusto Query Language)**, not T-SQL.

## Execution Instructions

1. Open your Microsoft Fabric workspace.
2. Open the project Eventhouse and its KQL database.
3. Open or create a KQL Queryset.
4. Set the query context to the database containing `silverRetailStream`.
5. Open `retail_eventhouse_dashboard.kql`.
6. Execute one numbered query section at a time.
7. Verify the output and select the appropriate visualization.
8. Pin the results to your Retail Real-Time Operations Dashboard.

**Important:** The file contains nine independent queries. Do not execute the entire file as one query.

## Dashboard Tiles

| # | Dashboard Tile | Visualization |
|---|---|---|
| 1 | Total Events | KPI |
| 2 | Inventory by Stock Status | Donut Chart |
| 3 | Critical Stock Alerts | Table |
| 4 | Warehouse Inventory | Bar Chart |
| 5 | Order Status | Donut Chart |
| 6 | Sales by Channel | Column Chart |
| 7 | Delayed Shipments | Table |
| 8 | Supplier Performance | Bar Chart |
| 9 | Shipping Emissions | Column Chart |

## Query Overview

1. **Total Events:** Counts all records exposed by the external table.
2. **Inventory by Stock Status:** Selects the latest record per product and location, then counts products by stock status.
3. **Critical Stock Alerts:** Identifies inventory records at or below safety stock.
4. **Warehouse Inventory:** Aggregates latest available-stock records by warehouse.
5. **Order Status:** Selects the latest event per order and counts orders by their latest status.
6. **Sales by Channel:** Aggregates revenue and order counts by channel and currency using the latest record per order.
7. **Delayed Shipments:** Identifies shipments past their expected delivery date without an actual delivery date.
8. **Supplier Performance:** Calculates average supplier rating and lead time using the latest record per supplier/product pair.
9. **Shipping Emissions:** Aggregates emissions and distance by shipping carrier.

## Data-Grain & Metric Considerations

The source is an event stream. Business entities can appear in multiple records as their states change.

The queries use `arg_max(event_timestamp, *)` for selected latest-state metrics.

Important considerations:

- **Inventory:** The assumed grain is `product_id + warehouse_id + store_id`.
- **Event ordering:** Validate whether `event_timestamp` correctly represents event order, particularly for late-arriving events.
- **Sales:** Confirm whether `total_amount` is order-level or order-line-level before aggregating.
- **Currency:** Revenue is grouped by currency. Use `fx_rate_to_usd` for normalized USD reporting only after validating its semantics.
- **Supplier performance:** Average rating and lead time do not independently establish delivery reliability.
- **Delayed shipments:** Confirm how cancelled, returned, and otherwise closed shipments should be handled.
- **Total Events:** Represents the lifetime record count visible in the external table, not necessarily unique transactions or events per second.

## Notes

- All queries are read-only.
- Source: `external_table('silverRetailStream')`.
- Dashboard visualizations and pinning are configured through the Microsoft Fabric UI.
- Review the queries whenever the source schema or event-generation logic changes.

---

**Project:** Global Retail Supply Chain & Inventory Intelligence Platform  
**Layer:** Gold — StreamEventHouse  
**Platform:** Microsoft Fabric Eventhouse  
**Query Language:** KQL
