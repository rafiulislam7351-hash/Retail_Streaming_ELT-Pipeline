"""
Gold Layer Validation — 26-step SQL query collection

Project:
Global Retail Supply Chain & Inventory Intelligence Platform

Purpose:
Keep the SQL validation sequence used to test the Gold layer.

Execution environment:
The SQL is written for Spark SQL / Microsoft Fabric Lakehouse SQL semantics.
This file stores and prints the queries; it does not connect to Fabric or
execute SQL automatically.

IMPORTANT:
The available conversation history did not retain the verbatim text of every
original query. Queries marked RECONSTRUCTED were recreated from the known
validation objective and project schema. Review those statements in Fabric
before treating this file as an exact transcript.
"""

from textwrap import dedent

DIMENSIONS = {
    "customer": ("gold.dim_customer", "customer_id", "customer_key"),
    "product": ("gold.dim_product", "product_id", "product_key"),
    "supplier": ("gold.dim_supplier", "supplier_id", "supplier_key"),
    "store": ("gold.dim_store", "store_id", "store_key"),
    "warehouse": ("gold.dim_warehouse", "warehouse_id", "warehouse_key"),
}

FACT = "gold.fact_retail"


def clean(sql: str) -> str:
    return dedent(sql).strip()


QUERIES = {
    1: {
        "name": "Dimension row counts and surrogate-key uniqueness",
        "status": "RECONSTRUCTED",
        "sql": clean("""
            SELECT 'dim_customer' AS dimension_name,
                   COUNT(*) AS total_rows,
                   COUNT(DISTINCT customer_key) AS unique_surrogate_keys,
                   COUNT(DISTINCT customer_id) AS unique_natural_keys
            FROM gold.dim_customer
            UNION ALL
            SELECT 'dim_product', COUNT(*),
                   COUNT(DISTINCT product_key), COUNT(DISTINCT product_id)
            FROM gold.dim_product
            UNION ALL
            SELECT 'dim_supplier', COUNT(*),
                   COUNT(DISTINCT supplier_key), COUNT(DISTINCT supplier_id)
            FROM gold.dim_supplier
            UNION ALL
            SELECT 'dim_store', COUNT(*),
                   COUNT(DISTINCT store_key), COUNT(DISTINCT store_id)
            FROM gold.dim_store
            UNION ALL
            SELECT 'dim_warehouse', COUNT(*),
                   COUNT(DISTINCT warehouse_key), COUNT(DISTINCT warehouse_id)
            FROM gold.dim_warehouse
        """),
    },

    2: {
        "name": "Invalid SCD Type 2 validity ranges",
        "status": "RECONSTRUCTED",
        "sql": clean("""
            SELECT 'customer' AS dimension_name, COUNT(*) AS invalid_rows
            FROM gold.dim_customer
            WHERE valid_to IS NOT NULL AND valid_to <= valid_from
            UNION ALL
            SELECT 'product', COUNT(*)
            FROM gold.dim_product
            WHERE valid_to IS NOT NULL AND valid_to <= valid_from
            UNION ALL
            SELECT 'supplier', COUNT(*)
            FROM gold.dim_supplier
            WHERE valid_to IS NOT NULL AND valid_to <= valid_from
            UNION ALL
            SELECT 'store', COUNT(*)
            FROM gold.dim_store
            WHERE valid_to IS NOT NULL AND valid_to <= valid_from
            UNION ALL
            SELECT 'warehouse', COUNT(*)
            FROM gold.dim_warehouse
            WHERE valid_to IS NOT NULL AND valid_to <= valid_from
        """),
    },

    3: {
        "name": "More than one current version per natural key",
        "status": "RECONSTRUCTED",
        "sql": clean("""
            SELECT 'customer' AS dimension_name, COUNT(*) AS entities_with_multiple_current
            FROM (
                SELECT customer_id
                FROM gold.dim_customer
                WHERE is_current = TRUE
                GROUP BY customer_id
                HAVING COUNT(*) > 1
            ) q
            UNION ALL
            SELECT 'product', COUNT(*)
            FROM (
                SELECT product_id
                FROM gold.dim_product
                WHERE is_current = TRUE
                GROUP BY product_id
                HAVING COUNT(*) > 1
            ) q
            UNION ALL
            SELECT 'supplier', COUNT(*)
            FROM (
                SELECT supplier_id
                FROM gold.dim_supplier
                WHERE is_current = TRUE
                GROUP BY supplier_id
                HAVING COUNT(*) > 1
            ) q
            UNION ALL
            SELECT 'store', COUNT(*)
            FROM (
                SELECT store_id
                FROM gold.dim_store
                WHERE is_current = TRUE
                GROUP BY store_id
                HAVING COUNT(*) > 1
            ) q
            UNION ALL
            SELECT 'warehouse', COUNT(*)
            FROM (
                SELECT warehouse_id
                FROM gold.dim_warehouse
                WHERE is_current = TRUE
                GROUP BY warehouse_id
                HAVING COUNT(*) > 1
            ) q
        """),
    },

    4: {
        "name": "Overlapping SCD Type 2 historical intervals",
        "status": "RECONSTRUCTED",
        "sql": clean("""
            WITH all_dimensions AS (
                SELECT 'customer' AS dimension_name, customer_id AS entity_id,
                       valid_from, valid_to
                FROM gold.dim_customer
                UNION ALL
                SELECT 'product', product_id, valid_from, valid_to
                FROM gold.dim_product
                UNION ALL
                SELECT 'supplier', supplier_id, valid_from, valid_to
                FROM gold.dim_supplier
                UNION ALL
                SELECT 'store', store_id, valid_from, valid_to
                FROM gold.dim_store
                UNION ALL
                SELECT 'warehouse', warehouse_id, valid_from, valid_to
                FROM gold.dim_warehouse
            ),
            ordered_versions AS (
                SELECT *,
                       LEAD(valid_from) OVER (
                           PARTITION BY dimension_name, entity_id
                           ORDER BY valid_from
                       ) AS next_valid_from
                FROM all_dimensions
            )
            SELECT dimension_name, COUNT(*) AS overlapping_rows
            FROM ordered_versions
            WHERE next_valid_from IS NOT NULL
              AND (valid_to IS NULL OR valid_to > next_valid_from)
            GROUP BY dimension_name
        """),
    },

    5: {
        "name": "Baseline-to-snapshot overlap",
        "status": "RECONSTRUCTED",
        "sql": clean("""
            WITH all_baselines AS (
                SELECT 'customer' AS dimension_name, customer_id AS entity_id,
                       valid_from, valid_to
                FROM gold.dim_customer_baseline
                UNION ALL
                SELECT 'product', product_id, valid_from, valid_to
                FROM gold.dim_product_baseline
                UNION ALL
                SELECT 'supplier', supplier_id, valid_from, valid_to
                FROM gold.dim_supplier_baseline
                UNION ALL
                SELECT 'store', store_id, valid_from, valid_to
                FROM gold.dim_store_baseline
                UNION ALL
                SELECT 'warehouse', warehouse_id, valid_from, valid_to
                FROM gold.dim_warehouse_baseline
            ),
            all_snapshots AS (
                SELECT 'customer' AS dimension_name, customer_id AS entity_id,
                       CAST(dbt_valid_from AS TIMESTAMP) AS valid_from,
                       CAST(dbt_valid_to AS TIMESTAMP) AS valid_to
                FROM gold.dim_customer_snapshot
                UNION ALL
                SELECT 'product', product_id,
                       CAST(dbt_valid_from AS TIMESTAMP),
                       CAST(dbt_valid_to AS TIMESTAMP)
                FROM gold.dim_product_snapshot
                UNION ALL
                SELECT 'supplier', supplier_id,
                       CAST(dbt_valid_from AS TIMESTAMP),
                       CAST(dbt_valid_to AS TIMESTAMP)
                FROM gold.dim_supplier_snapshot
                UNION ALL
                SELECT 'store', store_id,
                       CAST(dbt_valid_from AS TIMESTAMP),
                       CAST(dbt_valid_to AS TIMESTAMP)
                FROM gold.dim_store_snapshot
                UNION ALL
                SELECT 'warehouse', warehouse_id,
                       CAST(dbt_valid_from AS TIMESTAMP),
                       CAST(dbt_valid_to AS TIMESTAMP)
                FROM gold.dim_warehouse_snapshot
            )
            SELECT b.dimension_name, COUNT(*) AS overlapping_pairs
            FROM all_baselines b
            INNER JOIN all_snapshots s
              ON b.dimension_name = s.dimension_name
             AND b.entity_id = s.entity_id
             AND b.valid_from < COALESCE(s.valid_to, TIMESTAMP'9999-12-31 00:00:00')
             AND s.valid_from < COALESCE(b.valid_to, TIMESTAMP'9999-12-31 00:00:00')
            GROUP BY b.dimension_name
        """),
    },

    6: {
        "name": "Missing fact foreign keys",
        "status": "RECONSTRUCTED",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_events,
                SUM(CASE WHEN customer_key IS NULL THEN 1 ELSE 0 END) AS missing_customer_key,
                SUM(CASE WHEN product_key IS NULL THEN 1 ELSE 0 END) AS missing_product_key,
                SUM(CASE WHEN supplier_key IS NULL THEN 1 ELSE 0 END) AS missing_supplier_key,
                SUM(CASE WHEN store_key IS NULL THEN 1 ELSE 0 END) AS missing_store_key,
                SUM(CASE WHEN warehouse_key IS NULL THEN 1 ELSE 0 END) AS missing_warehouse_key
            FROM gold.fact_retail
        """),
    },

    7: {
        "name": "Fact event uniqueness",
        "status": "RECONSTRUCTED",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_events,
                COUNT(DISTINCT event_id) AS unique_event_ids,
                COUNT(*) - COUNT(DISTINCT event_id) AS duplicate_events
            FROM gold.fact_retail
        """),
    },

    8: {
        "name": "Event-type distribution",
        "status": "RECOVERED QUERY",
        "sql": clean("""
            SELECT
                event_type,
                COUNT(*) AS total_events,
                COUNT(DISTINCT event_id) AS unique_events
            FROM gold.fact_retail
            GROUP BY event_type
            ORDER BY total_events DESC
        """),
    },

    9: {
        "name": "Sales totals",
        "status": "RECOVERED QUERY",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_events,
                SUM(order_quantity) AS total_quantity,
                SUM(gross_amount) AS total_gross_amount,
                SUM(discount_amount) AS total_discount,
                SUM(tax_amount) AS total_tax,
                SUM(shipping_cost) AS total_shipping_cost,
                SUM(total_amount) AS total_sales_amount
            FROM gold.fact_retail
        """),
    },

    10: {
        "name": "Sales amount reconciliation",
        "status": "RECOVERED QUERY",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_events,
                SUM(
                    CASE
                        WHEN ABS(
                            total_amount -
                            (gross_amount - discount_amount + tax_amount + shipping_cost)
                        ) > 0.01
                        THEN 1 ELSE 0
                    END
                ) AS inconsistent_sales_events
            FROM gold.fact_retail
        """),
    },

    11: {
        "name": "Initial inventory reconciliation (before reserved quantity)",
        "status": "RECOVERED QUERY — intentionally retained as the first attempt",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_events,
                SUM(
                    CASE
                        WHEN available_stock <>
                             opening_stock
                             + received_quantity
                             - sold_quantity
                             - damaged_quantity
                             + returned_quantity
                        THEN 1 ELSE 0
                    END
                ) AS inconsistent_inventory_events
            FROM gold.fact_retail
        """),
    },

    12: {
        "name": "Inspect inventory mismatches",
        "status": "RECOVERED QUERY — inspect sample rows",
        "sql": clean("""
            SELECT
                event_id,
                event_type,
                opening_stock,
                received_quantity,
                sold_quantity,
                damaged_quantity,
                returned_quantity,
                reserved_quantity,
                available_stock,
                safety_stock,
                reorder_point
            FROM gold.fact_retail
            WHERE available_stock <>
                  opening_stock
                  + received_quantity
                  - sold_quantity
                  - damaged_quantity
                  + returned_quantity
            LIMIT 20
        """),
    },

    13: {
        "name": "Corrected inventory reconciliation including reserved quantity",
        "status": "RECOVERED QUERY",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_events,
                SUM(
                    CASE
                        WHEN available_stock <>
                             opening_stock
                             + received_quantity
                             - sold_quantity
                             - damaged_quantity
                             + returned_quantity
                             - reserved_quantity
                        THEN 1 ELSE 0
                    END
                ) AS inconsistent_inventory_events
            FROM gold.fact_retail
        """),
    },

    14: {
        "name": "Inventory status versus reorder point",
        "status": "RECOVERED QUERY",
        "sql": clean("""
            SELECT
                stock_status,
                COUNT(*) AS total_events,
                SUM(
                    CASE
                        WHEN available_stock <= reorder_point THEN 1
                        ELSE 0
                    END
                ) AS at_or_below_reorder_point
            FROM gold.fact_retail
            GROUP BY stock_status
            ORDER BY total_events DESC
        """),
    },

    15: {
        "name": "Date dimension key null check",
        "status": "RECONSTRUCTED",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_events,
                SUM(CASE WHEN date_key IS NULL THEN 1 ELSE 0 END) AS missing_date_keys
            FROM gold.fact_retail
        """),
    },

    16: {
        "name": "Event count, unique IDs, and distinct date keys",
        "status": "RECOVERED QUERY",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_events,
                COUNT(DISTINCT event_id) AS unique_events,
                COUNT(DISTINCT date_key) AS distinct_date_keys
            FROM gold.fact_retail
        """),
    },

    17: {
        "name": "Purchase quantity totals and over-received events",
        "status": "RECOVERED QUERY",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_events,
                SUM(purchase_order_quantity) AS total_purchase_quantity,
                SUM(purchase_received_quantity) AS total_received_quantity,
                SUM(
                    CASE
                        WHEN purchase_received_quantity > purchase_order_quantity
                        THEN 1 ELSE 0
                    END
                ) AS over_received_events
            FROM gold.fact_retail
        """),
    },

    18: {
        "name": "Shipment distance, emissions, and invalid values",
        "status": "RECOVERED QUERY",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_events,
                SUM(shipping_distance_km) AS total_shipping_distance,
                SUM(shipping_emissions_kg) AS total_shipping_emissions,
                SUM(
                    CASE
                        WHEN shipping_distance_km < 0
                          OR shipping_emissions_kg < 0
                        THEN 1 ELSE 0
                    END
                ) AS invalid_shipment_events
            FROM gold.fact_retail
        """),
    },

    19: {
        "name": "Return quantity and refund validation",
        "status": "RECONSTRUCTED",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_events,
                SUM(CASE WHEN returned_quantity < 0 THEN 1 ELSE 0 END)
                    AS negative_return_quantity_events,
                SUM(CASE WHEN refund_amount < 0 THEN 1 ELSE 0 END)
                    AS negative_refund_events
            FROM gold.fact_retail
        """),
    },

    20: {
        "name": "Forecast error validation",
        "status": "RECONSTRUCTED — final result was not captured",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_events,
                SUM(
                    CASE
                        WHEN forecast_error IS NULL
                          OR ABS(forecast_error - (actual_demand - forecast_demand)) > 0.01
                        THEN 1 ELSE 0
                    END
                ) AS invalid_forecast_error_events
            FROM gold.fact_retail
            WHERE actual_demand IS NOT NULL
              AND forecast_demand IS NOT NULL
        """),
    },

    21: {
        "name": "Critical-column null validation",
        "status": "RECONSTRUCTED — final result was not captured",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_events,
                SUM(CASE WHEN event_id IS NULL THEN 1 ELSE 0 END) AS null_event_id,
                SUM(CASE WHEN event_timestamp IS NULL THEN 1 ELSE 0 END) AS null_event_timestamp,
                SUM(CASE WHEN event_type IS NULL THEN 1 ELSE 0 END) AS null_event_type,
                SUM(CASE WHEN transaction_id IS NULL THEN 1 ELSE 0 END) AS null_transaction_id
            FROM gold.fact_retail
        """),
    },

    22: {
        "name": "Customer SCD2 foreign-key and event-time match validation",
        "status": "RECONSTRUCTED",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_events,
                SUM(
                    CASE WHEN d.customer_key IS NULL THEN 1 ELSE 0 END
                ) AS unmatched_customer_events
            FROM gold.fact_retail f
            LEFT JOIN gold.dim_customer d
              ON f.customer_key = d.customer_key
             AND f.customer_id = d.customer_id
             AND f.event_timestamp >= d.valid_from
             AND (f.event_timestamp < d.valid_to OR d.valid_to IS NULL)
        """),
    },

    23: {
        "name": "Remaining dimension SCD2 foreign-key and event-time matches",
        "status": "RECONSTRUCTED",
        "sql": clean("""
            SELECT 'product' AS dimension_name,
                   SUM(CASE WHEN d.product_key IS NULL THEN 1 ELSE 0 END) AS unmatched_events
            FROM gold.fact_retail f
            LEFT JOIN gold.dim_product d
              ON f.product_key = d.product_key
             AND f.product_id = d.product_id
             AND f.event_timestamp >= d.valid_from
             AND (f.event_timestamp < d.valid_to OR d.valid_to IS NULL)
            UNION ALL
            SELECT 'supplier',
                   SUM(CASE WHEN d.supplier_key IS NULL THEN 1 ELSE 0 END)
            FROM gold.fact_retail f
            LEFT JOIN gold.dim_supplier d
              ON f.supplier_key = d.supplier_key
             AND f.supplier_id = d.supplier_id
             AND f.event_timestamp >= d.valid_from
             AND (f.event_timestamp < d.valid_to OR d.valid_to IS NULL)
            UNION ALL
            SELECT 'store',
                   SUM(CASE WHEN d.store_key IS NULL THEN 1 ELSE 0 END)
            FROM gold.fact_retail f
            LEFT JOIN gold.dim_store d
              ON f.store_key = d.store_key
             AND f.store_id = d.store_id
             AND f.event_timestamp >= d.valid_from
             AND (f.event_timestamp < d.valid_to OR d.valid_to IS NULL)
            UNION ALL
            SELECT 'warehouse',
                   SUM(CASE WHEN d.warehouse_key IS NULL THEN 1 ELSE 0 END)
            FROM gold.fact_retail f
            LEFT JOIN gold.dim_warehouse d
              ON f.warehouse_key = d.warehouse_key
             AND f.warehouse_id = d.warehouse_id
             AND f.event_timestamp >= d.valid_from
             AND (f.event_timestamp < d.valid_to OR d.valid_to IS NULL)
        """),
    },

    24: {
        "name": "Product, supplier, store, and warehouse FK/time validation (combined check)",
        "status": "RECOVERED SUMMARY — combined query reconstructed",
        "sql": clean("""
            SELECT
                SUM(CASE WHEN p.product_key IS NULL THEN 1 ELSE 0 END) AS invalid_product_keys,
                SUM(CASE WHEN s.supplier_key IS NULL THEN 1 ELSE 0 END) AS invalid_supplier_keys,
                SUM(CASE WHEN st.store_key IS NULL THEN 1 ELSE 0 END) AS invalid_store_keys,
                SUM(CASE WHEN w.warehouse_key IS NULL THEN 1 ELSE 0 END) AS invalid_warehouse_keys
            FROM gold.fact_retail f
            LEFT JOIN gold.dim_product p
              ON f.product_key = p.product_key
             AND f.event_timestamp >= p.valid_from
             AND (f.event_timestamp < p.valid_to OR p.valid_to IS NULL)
            LEFT JOIN gold.dim_supplier s
              ON f.supplier_key = s.supplier_key
             AND f.event_timestamp >= s.valid_from
             AND (f.event_timestamp < s.valid_to OR s.valid_to IS NULL)
            LEFT JOIN gold.dim_store st
              ON f.store_key = st.store_key
             AND f.event_timestamp >= st.valid_from
             AND (f.event_timestamp < st.valid_to OR st.valid_to IS NULL)
            LEFT JOIN gold.dim_warehouse w
              ON f.warehouse_key = w.warehouse_key
             AND f.event_timestamp >= w.valid_from
             AND (f.event_timestamp < w.valid_to OR w.valid_to IS NULL)
        """),
    },

    25: {
        "name": "All five dimension foreign keys and SCD2 timestamp validity",
        "status": "RECOVERED SUMMARY — combined query reconstructed",
        "sql": clean("""
            SELECT 'customer' AS dimension_name,
                   COUNT(*) AS invalid_events
            FROM gold.fact_retail f
            LEFT JOIN gold.dim_customer d
              ON f.customer_key = d.customer_key
             AND f.customer_id = d.customer_id
             AND f.event_timestamp >= d.valid_from
             AND (f.event_timestamp < d.valid_to OR d.valid_to IS NULL)
            WHERE d.customer_key IS NULL
            UNION ALL
            SELECT 'product', COUNT(*)
            FROM gold.fact_retail f
            LEFT JOIN gold.dim_product d
              ON f.product_key = d.product_key
             AND f.product_id = d.product_id
             AND f.event_timestamp >= d.valid_from
             AND (f.event_timestamp < d.valid_to OR d.valid_to IS NULL)
            WHERE d.product_key IS NULL
            UNION ALL
            SELECT 'supplier', COUNT(*)
            FROM gold.fact_retail f
            LEFT JOIN gold.dim_supplier d
              ON f.supplier_key = d.supplier_key
             AND f.supplier_id = d.supplier_id
             AND f.event_timestamp >= d.valid_from
             AND (f.event_timestamp < d.valid_to OR d.valid_to IS NULL)
            WHERE d.supplier_key IS NULL
            UNION ALL
            SELECT 'store', COUNT(*)
            FROM gold.fact_retail f
            LEFT JOIN gold.dim_store d
              ON f.store_key = d.store_key
             AND f.store_id = d.store_id
             AND f.event_timestamp >= d.valid_from
             AND (f.event_timestamp < d.valid_to OR d.valid_to IS NULL)
            WHERE d.store_key IS NULL
            UNION ALL
            SELECT 'warehouse', COUNT(*)
            FROM gold.fact_retail f
            LEFT JOIN gold.dim_warehouse d
              ON f.warehouse_key = d.warehouse_key
             AND f.warehouse_id = d.warehouse_id
             AND f.event_timestamp >= d.valid_from
             AND (f.event_timestamp < d.valid_to OR d.valid_to IS NULL)
            WHERE d.warehouse_key IS NULL
        """),
    },

    26: {
        "name": "Final Gold fact-table row-count and event uniqueness summary",
        "status": "RECONSTRUCTED",
        "sql": clean("""
            SELECT
                COUNT(*) AS total_rows,
                COUNT(DISTINCT event_id) AS distinct_event_ids,
                COUNT(*) - COUNT(DISTINCT event_id) AS duplicate_event_ids,
                MIN(event_timestamp) AS first_event_timestamp,
                MAX(event_timestamp) AS last_event_timestamp
            FROM gold.fact_retail
        """),
    },
}


def print_queries() -> None:
    """Print all 26 SQL statements in sequence."""
    for step in range(1, 27):
        item = QUERIES[step]
        print("=" * 88)
        print(f"STEP {step}: {item['name']}")
        print(f"Status: {item['status']}")
        print("-" * 88)
        print(item["sql"])
        print()


if __name__ == "__main__":
    print_queries()
