# Retail Eventhouse — KQL Dashboard Queries

This folder contains the KQL queries used to build the **Retail Real-Time Operations Dashboard** for the **Global Retail Supply Chain & Inventory Intelligence Platform**.

The queries read from the `silverRetailStream` external table in the Eventhouse database.

## Files

- `retail_eventhouse_dashboard.kql` — all nine dashboard queries, with comments and section headings.
- `README.md` — setup instructions, dashboard mapping, and important data-grain considerations.

## Prerequisites

1. A Microsoft Fabric workspace with the project Eventhouse/KQL database available.
2. The external table `silverRetailStream` registered and queryable in that database.
3. Permission to query the database and create or edit a dashboard.

These scripts use **KQL (Kusto Query Language)**. They are not T-SQL scripts, even though the file contains SQL-like query syntax.

## How to run the queries

1. Open your Fabric workspace.
2. Open the Eventhouse and its KQL database.
3. Open or create a KQL Queryset.
4. Set the query context to the database containing `silverRetailStream`.
5. Open `retail_eventhouse_dashboard.kql` in an editor, or copy one numbered query section at a time into the KQL Queryset.
6. Run each query and verify its output.
7. For chart queries, select the matching visualization.
8. Pin the result to your Retail Real-Time Operations Dashboard.

The file contains multiple independent queries. Run each section separately; do not submit the entire file as one query.

## Dashboard tiles

| # | Dashboard tile | Visualization | Main output |
|---|---|---|---|
| 1 | Total Events | KPI | `Total_Events` |
| 2 | Inventory by Stock Status | Donut chart | `stock_status`, `Total_Products` |
| 3 | Critical Stock Alerts | Table | Product, location, and stock details |
| 4 | Warehouse Inventory | Bar chart | `warehouse_name`, `Total_Available_Stock` |
| 5 | Order Status | Donut chart | `order_status`, `Total_Orders` |
| 6 | Sales by Channel | Column chart | `sales_channel`, `Total_Revenue` |
| 7 | Delayed Shipments | Table | Shipment and expected-delivery details |
| 8 | Supplier Performance | Bar chart | `supplier_name`, `Average_Supplier_Rating` |
| 9 | Shipping Emissions | Column chart | `shipping_carrier`, `Total_Emissions_KG` |

## Query overview

1. **Total Events:** counts all records exposed by the external table.
2. **Inventory by Stock Status:** selects the latest record per product and location, then counts products by stock status.
3. **Critical Stock Alerts:** selects the latest inventory record per product/location and returns records at or below safety stock.
4. **Warehouse Inventory:** aggregates latest available-stock records by warehouse.
5. **Order Status:** selects the latest event per order and counts orders by their latest status.
6. **Sales by Channel:** selects the latest record per order and aggregates revenue and order counts by channel and currency.
7. **Delayed Shipments:** selects the latest event per shipment and identifies shipments past their expected delivery date that have no actual delivery date.
8. **Supplier Performance:** calculates average supplier rating and lead time using the latest record per supplier/product pair.
9. **Shipping Emissions:** selects the latest event per shipment and aggregates emissions and distance by carrier.

## Important data-grain and metric considerations

The source is an event stream. A product, order, or shipment can appear in multiple records as its state changes. Summing every row can therefore double-count state-like values.

The queries use `arg_max(event_timestamp, *)` for selected latest-state metrics. Before treating the results as production KPIs, validate the following:

- **Inventory key:** the queries assume the inventory grain is `product_id + warehouse_id + store_id`. Adjust the key if your actual inventory grain differs.
- **Event ordering:** `event_timestamp` must correctly represent event order. If late-arriving events are possible, assess whether `record_updated_at` or another sequence field is more reliable.
- **Sales grain:** the sales query assumes the latest record per `order_id` contains the final order-level `total_amount`. If amounts are recorded per order line, use `order_line_id` as the appropriate key and confirm whether `total_amount` is line-level or order-level.
- **Currency:** sales are grouped by `currency`; amounts in different currencies must not be added together as if they were one currency. Use `fx_rate_to_usd` if you want a normalized USD metric, after validating the rate semantics.
- **Supplier performance:** average rating and lead time are descriptive measures, not proof of delivery reliability. A true on-time delivery metric should be calculated from purchase-order or shipment milestones.
- **Delayed shipments:** the query identifies shipments with no actual delivery date whose expected date has passed. Confirm how cancelled, returned, or otherwise closed shipments should be treated.
- **Total Events:** this is a lifetime count of records visible in the external table, not a count of unique business transactions or necessarily a live events-per-second measure.

## Suggested repository location

```text
Global Retail Supply Chain & Inventory Intelligence Platform/
└── Eventhouse/
    ├── retail_eventhouse_dashboard.kql
    └── README.md
```

## Notes

- The queries are read-only and use `external_table('silverRetailStream')`.
- Dashboard pinning and visualization choices are performed in the Fabric UI.
- Review query results after changes to the source schema or event-generation logic.
