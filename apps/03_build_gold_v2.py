"""
DS8003 Final Project - Group 6
apps/03_build_gold_v2.py

Reads the 4 validated Silver Iceberg tables in `lakehouse.silver_v2`:
  - lakehouse.silver_v2.customer (25,000 rows)
  - lakehouse.silver_v2.sales    (138,116 rows)
  - lakehouse.silver_v2.orders   (397,569 rows)
  - lakehouse.silver_v2.products (1,175 rows)

Creates the 7 Gold analytical Iceberg tables in `lakehouse.gold_aligned_v2`:
  1. product_performance           (1,175 rows)
  2. customer_value                (24,911 rows)
  3. product_customer_segment      (4,700 rows)
  4. delivery_performance          (238,294 rows)
  5. supplier_exposure             (1,175 rows)
  6. product_pairs                 (369,814 rows)
  7. marketing_channel_performance (45,151 rows)

Also exports CSVs to `/opt/spark/outputs/gold_aligned_v2_exports/` and writes
`gold_alignment_counts.csv` and `gold_alignment_summary.json`.
"""

import csv
import json
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


EXPECTED_GOLD_COUNTS = {
    "product_performance": 1175,
    "customer_value": 24911,
    "product_customer_segment": 4700,
    "delivery_performance": 238294,
    "supplier_exposure": 1175,
    "product_pairs": 369814,
    "marketing_channel_performance": 45151,
}


def write_gold_table_and_export(df, table_short_name: str, export_base_dir: str):
    """Writes DataFrame to Iceberg lakehouse.gold_aligned_v2 and exports CSV."""
    full_table_name = f"lakehouse.gold_aligned_v2.{table_short_name}"
    df.writeTo(full_table_name).using("iceberg").createOrReplace()

    if os.path.isdir(os.path.dirname(export_base_dir)):
        csv_out_path = os.path.join(export_base_dir, table_short_name)
        (
            df.coalesce(1)
            .write.mode("overwrite")
            .option("header", "true")
            .csv(csv_out_path)
        )


def main():
    spark = (
        SparkSession.builder
        .appName("DS8003_03_Build_Gold")
        .config("spark.sql.iceberg.vectorization.enabled", "false")
        .config("spark.sql.parquet.enableVectorizedReader", "false")
        .getOrCreate()
    )

    # 1. Ensure Gold namespace exists
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold_aligned_v2")

    # 2. Load validated Silver tables
    customer_df = spark.table("lakehouse.silver_v2.customer")
    sales_df = spark.table("lakehouse.silver_v2.sales")
    orders_df = spark.table("lakehouse.silver_v2.orders")
    products_df = spark.table("lakehouse.silver_v2.products")

    # Enrich order line-items (orders) with order-header context (sales)
    items_with_headers = (
        orders_df.alias("o")
        .join(
            sales_df.select(
                "order_id",
                "order_date",
                "order_status",
                "sales_channel",
                "customer_id",
                "customer_segment",
                "region",
                "currency",
                "shipping_method",
                "warehouse",
                "delivery_days",
                "estimated_delivery_days",
                "delivery_status",
                "delivery_delay_days",
                "late_delivery_flag",
                "return_status",
                "return_reason",
                "customer_rating",
                "review_sentiment",
                "marketing_channel",
                "campaign_name",
                "coupon_code",
                "repeat_customer_flag",
            ).alias("s"),
            on="order_id",
            how="inner",
        )
    )

    out_root = "/opt/spark/outputs"
    export_dir = os.path.join(out_root, "gold_aligned_v2_exports")
    if os.path.isdir(out_root):
        os.makedirs(export_dir, exist_ok=True)

    # =========================================================================
    # GOLD 1: product_performance (1,175 rows - Item-level accounting basis)
    # =========================================================================
    product_perf_agg = items_with_headers.groupBy("product_id").agg(
        F.count("*").alias("item_line_count"),
        F.countDistinct("order_id").alias("distinct_orders"),
        F.countDistinct("customer_id").alias("distinct_customers"),
        F.countDistinct(
            F.when(F.col("repeat_customer_flag"), F.col("customer_id"))
        ).alias("repeat_customers"),
        F.sum("quantity").cast("long").alias("total_units_sold"),
        F.round(F.sum("gross_sales"), 2).alias("item_gross_sales"),
        F.round(F.sum("discount_amount"), 2).alias("item_discount_amount"),
        F.round(F.sum("shipping_cost"), 2).alias("item_shipping_cost"),
        F.round(F.sum("net_sales"), 2).alias("item_net_sales"),
        F.round(F.sum("product_cost"), 2).alias("item_product_cost"),
        F.round(F.sum("profit"), 2).alias("item_profit"),
        F.round(F.avg("discount_percentage"), 4).alias("avg_discount_percentage"),
        F.round(F.avg("customer_rating"), 4).alias("avg_order_rating"),
        F.sum(F.when(F.col("order_status") == "Completed", 1).otherwise(0)).alias("completed_lines"),
        F.sum(F.when(F.col("order_status") == "Cancelled", 1).otherwise(0)).alias("cancelled_lines"),
        F.sum(F.when(F.col("return_status") == "Returned", 1).otherwise(0)).alias("returned_lines"),
        F.sum(F.when(F.col("late_delivery_flag"), 1).otherwise(0)).alias("late_delivery_lines"),
    )

    product_performance_df = (
        products_df.join(product_perf_agg, on="product_id", how="left")
        .na.fill(
            0,
            subset=[
                "item_line_count",
                "distinct_orders",
                "distinct_customers",
                "repeat_customers",
                "total_units_sold",
                "item_gross_sales",
                "item_discount_amount",
                "item_shipping_cost",
                "item_net_sales",
                "item_product_cost",
                "item_profit",
                "completed_lines",
                "cancelled_lines",
                "returned_lines",
                "late_delivery_lines",
            ],
        )
        .withColumn(
            "profit_margin_pct",
            F.when(
                F.col("item_net_sales") > 0,
                F.round((F.col("item_profit") / F.col("item_net_sales")) * 100.0, 2),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "return_rate_pct",
            F.when(
                F.col("item_line_count") > 0,
                F.round((F.col("returned_lines") / F.col("item_line_count")) * 100.0, 2),
            ).otherwise(F.lit(0.0)),
        )
    )
    write_gold_table_and_export(product_performance_df, "product_performance", export_dir)

    # =========================================================================
    # GOLD 2: customer_value (24,911 rows - Purchasing customers, Header basis)
    # =========================================================================
    customer_sales_agg = sales_df.groupBy("customer_id").agg(
        F.countDistinct("order_id").cast("int").alias("order_count"),
        F.max("observed_order_count").cast("int").alias("observed_order_count"),
        F.max("customer_order_count").cast("int").alias("source_customer_order_count"),
        F.max("repeat_customer_flag").alias("repeat_customer_flag"),
        F.max("source_repeat_flag").alias("source_repeat_flag"),
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date"),
        F.sum("quantity").cast("long").alias("header_quantity_total"),
        F.sum("item_quantity_total").cast("long").alias("item_quantity_total"),
        F.round(F.sum("gross_sales"), 2).alias("gross_sales"),
        F.round(F.sum("discount_amount"), 2).alias("discount_amount"),
        F.round(F.sum("shipping_cost"), 2).alias("shipping_cost"),
        F.round(F.sum("net_sales"), 2).alias("net_sales"),
        F.round(F.sum("profit"), 2).alias("profit"),
        F.round(F.sum("item_net_sales_total"), 2).alias("item_net_sales_total"),
        F.round(F.sum("item_profit_total"), 2).alias("item_profit_total"),
        F.round(F.avg("customer_rating"), 2).alias("avg_customer_rating"),
        F.sum(F.when(F.col("return_status") == "Returned", 1).otherwise(0)).alias("returned_orders"),
        F.sum(F.when(F.col("order_status") == "Cancelled", 1).otherwise(0)).alias("cancelled_orders"),
    )

    customer_value_df = customer_sales_agg.join(
        customer_df, on="customer_id", how="left"
    ).withColumn(
        "net_profit_less_cac",
        F.round(F.col("profit") - F.coalesce(F.col("customer_acquisition_cost"), F.lit(0.0)), 2),
    )
    write_gold_table_and_export(customer_value_df, "customer_value", export_dir)

    # =========================================================================
    # GOLD 3: product_customer_segment (4,700 rows = 1,175 products x 4 segments)
    # =========================================================================
    distinct_segments = customer_df.select("customer_segment").distinct()
    product_segment_grid = products_df.select(
        "product_id", "product_name", "product_category", "product_subcategory", "supplier"
    ).crossJoin(distinct_segments)

    prod_seg_metrics = items_with_headers.groupBy("product_id", "customer_segment").agg(
        F.count("*").alias("item_line_count"),
        F.countDistinct("order_id").alias("distinct_orders"),
        F.countDistinct("customer_id").alias("distinct_customers"),
        F.countDistinct(
            F.when(F.col("repeat_customer_flag"), F.col("customer_id"))
        ).alias("repeat_customers"),
        F.sum("quantity").cast("long").alias("total_units_sold"),
        F.round(F.sum("gross_sales"), 2).alias("item_gross_sales"),
        F.round(F.sum("net_sales"), 2).alias("item_net_sales"),
        F.round(F.sum("profit"), 2).alias("item_profit"),
    )

    product_customer_segment_df = product_segment_grid.join(
        prod_seg_metrics, on=["product_id", "customer_segment"], how="left"
    ).na.fill(
        0,
        subset=[
            "item_line_count",
            "distinct_orders",
            "distinct_customers",
            "repeat_customers",
            "total_units_sold",
            "item_gross_sales",
            "item_net_sales",
            "item_profit",
        ],
    )
    write_gold_table_and_export(
        product_customer_segment_df, "product_customer_segment", export_dir
    )

    # =========================================================================
    # GOLD 4: delivery_performance (238,294 rows)
    # Grain: product_id x region x warehouse x shipping_method
    # =========================================================================
    delivery_performance_df = (
        items_with_headers.join(
            products_df.select("product_id", "product_name", "product_category", "supplier"),
            on="product_id",
            how="left",
        )
        .groupBy(
            "product_id",
            "product_name",
            "product_category",
            "supplier",
            "region",
            "warehouse",
            "shipping_method",
        )
        .agg(
            F.count("*").alias("item_line_count"),
            F.countDistinct("order_id").alias("distinct_orders"),
            F.sum("quantity").cast("long").alias("total_units"),
            F.round(F.sum("shipping_cost"), 2).alias("item_shipping_cost"),
            F.round(F.sum("net_sales"), 2).alias("item_net_sales"),
            F.round(F.sum("profit"), 2).alias("item_profit"),
            F.round(F.avg("delivery_days"), 2).alias("avg_delivery_days"),
            F.round(F.avg("estimated_delivery_days"), 2).alias("avg_estimated_delivery_days"),
            F.round(F.avg("delivery_delay_days"), 2).alias("avg_delivery_delay_days"),
            F.sum(F.when(F.col("order_status") == "Completed", 1).otherwise(0)).alias("completed_lines"),
            F.sum(F.when(F.col("order_status") == "Cancelled", 1).otherwise(0)).alias("cancelled_lines"),
            F.sum(F.when(F.col("return_status") == "Returned", 1).otherwise(0)).alias("returned_lines"),
            F.sum(F.when(F.col("late_delivery_flag"), 1).otherwise(0)).alias("late_delivery_lines"),
        )
    )
    write_gold_table_and_export(delivery_performance_df, "delivery_performance", export_dir)

    # =========================================================================
    # GOLD 5: supplier_exposure (1,175 rows - One supplier-product association)
    # Uses numeric late_delivery_flag rather than textual Early/On Time labels
    # =========================================================================
    supplier_exposure_df = (
        products_df.join(items_with_headers, on="product_id", how="left")
        .groupBy(
            "supplier",
            "product_id",
            "product_name",
            "product_category",
            "product_subcategory",
            "brand",
            "unit_price",
            "product_cost",
            "product_rating",
        )
        .agg(
            F.count("order_id").alias("item_line_count"),
            F.countDistinct("order_id").alias("distinct_orders"),
            F.coalesce(F.sum("quantity"), F.lit(0)).cast("long").alias("total_units_sold"),
            F.round(F.coalesce(F.sum("gross_sales"), F.lit(0.0)), 2).alias("item_gross_sales"),
            F.round(F.coalesce(F.sum("net_sales"), F.lit(0.0)), 2).alias("item_net_sales"),
            F.round(F.coalesce(F.sum("profit"), F.lit(0.0)), 2).alias("item_profit"),
            F.round(F.avg("delivery_delay_days"), 2).alias("avg_delivery_delay_days"),
            F.sum(F.when(F.col("order_status") == "Completed", 1).otherwise(0)).alias("completed_lines"),
            F.sum(F.when(F.col("late_delivery_flag"), 1).otherwise(0)).alias("late_delivery_lines"),
            F.sum(F.when(F.col("return_status") == "Returned", 1).otherwise(0)).alias("returned_lines"),
            F.sum(F.when(F.col("order_status") == "Cancelled", 1).otherwise(0)).alias("cancelled_lines"),
        )
        .withColumn(
            "late_delivery_rate_pct",
            F.when(
                F.col("completed_lines") > 0,
                F.round((F.col("late_delivery_lines") / F.col("completed_lines")) * 100.0, 2),
            ).otherwise(F.lit(0.0)),
        )
    )
    write_gold_table_and_export(supplier_exposure_df, "supplier_exposure", export_dir)

    # =========================================================================
    # GOLD 6: product_pairs (369,814 rows - Unordered co-purchased product pairs)
    # Explicitly deduplicates (order_id, product_id) first to handle the 87
    # repeated product lines within the same order.
    # =========================================================================
    dedup_order_products = (
        orders_df.groupBy("order_id", "product_id")
        .agg(
            F.sum("quantity").cast("long").alias("product_order_units"),
            F.round(F.sum("net_sales"), 2).alias("product_order_net_sales"),
            F.round(F.sum("profit"), 2).alias("product_order_profit"),
        )
    )

    product_pairs_df = (
        dedup_order_products.alias("a")
        .join(
            dedup_order_products.alias("b"),
            (F.col("a.order_id") == F.col("b.order_id"))
            & (F.col("a.product_id") < F.col("b.product_id")),
            how="inner",
        )
        .groupBy(
            F.col("a.product_id").alias("product_a"),
            F.col("b.product_id").alias("product_b"),
        )
        .agg(
            F.countDistinct("a.order_id").alias("co_purchase_orders"),
            F.sum(F.col("a.product_order_units") + F.col("b.product_order_units")).alias("combined_pair_units"),
            F.round(
                F.sum(F.col("a.product_order_net_sales") + F.col("b.product_order_net_sales")), 2
            ).alias("combined_pair_net_sales"),
            F.round(
                F.sum(F.col("a.product_order_profit") + F.col("b.product_order_profit")), 2
            ).alias("combined_pair_profit"),
        )
    )
    write_gold_table_and_export(product_pairs_df, "product_pairs", export_dir)

    # =========================================================================
    # GOLD 7: marketing_channel_performance (45,151 rows)
    # Grain: product_id x marketing_channel x sales_channel
    # =========================================================================
    marketing_channel_performance_df = (
        items_with_headers.join(
            products_df.select("product_id", "product_name", "product_category", "supplier"),
            on="product_id",
            how="left",
        )
        .groupBy(
            "product_id",
            "product_name",
            "product_category",
            "supplier",
            "marketing_channel",
            "sales_channel",
        )
        .agg(
            F.count("*").alias("item_line_count"),
            F.countDistinct("order_id").alias("distinct_orders"),
            F.countDistinct("customer_id").alias("distinct_customers"),
            F.countDistinct(
                F.when(F.col("repeat_customer_flag"), F.col("customer_id"))
            ).alias("repeat_customers"),
            F.sum("quantity").cast("long").alias("total_units_sold"),
            F.round(F.avg("discount_percentage"), 2).alias("avg_discount_percentage"),
            F.round(F.sum("discount_amount"), 2).alias("item_discount_amount"),
            F.round(F.sum("gross_sales"), 2).alias("item_gross_sales"),
            F.round(F.sum("net_sales"), 2).alias("item_net_sales"),
            F.round(F.sum("profit"), 2).alias("item_profit"),
        )
    )
    write_gold_table_and_export(
        marketing_channel_performance_df, "marketing_channel_performance", export_dir
    )

    # =========================================================================
    # AUDIT & INVENTORY CHECK (gold_alignment_counts.csv & summary.json)
    # =========================================================================
    print("\n" + "=" * 80)
    print("GOLD LAYER ALIGNMENT & ROW COUNT VERIFICATION (lakehouse.gold_aligned_v2)")
    print("=" * 80)

    audit_rows = []
    for tbl_name, expected_cnt in EXPECTED_GOLD_COUNTS.items():
        actual_cnt = spark.table(f"lakehouse.gold_aligned_v2.{tbl_name}").count()
        status = "MATCH" if actual_cnt == expected_cnt else "MISMATCH"
        print(
            f"  lakehouse.gold_aligned_v2.{tbl_name:30s} | Expected: {expected_cnt:>7,d} | Actual: {actual_cnt:>7,d} | {status}"
        )
        audit_rows.append(
            {
                "table_name": f"lakehouse.gold_aligned_v2.{tbl_name}",
                "expected_rows": expected_cnt,
                "actual_rows": actual_cnt,
                "status": status,
            }
        )
    print("=" * 80 + "\n")

    if os.path.isdir(out_root):
        counts_csv_path = os.path.join(out_root, "gold_alignment_counts.csv")
        with open(counts_csv_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(
                f, fieldnames=["table_name", "expected_rows", "actual_rows", "status"]
            )
            writer.writeheader()
            writer.writerows(audit_rows)

        summary_json_path = os.path.join(out_root, "gold_alignment_summary.json")
        with open(summary_json_path, "w", encoding="utf-8") as f:
            json.dump({"gold_tables": audit_rows}, f, indent=2)


if __name__ == "__main__":
    main()