"""
DS8003 Final Project - Group 6
apps/02_build_silver.py

Reads the 4 Bronze Iceberg tables in `lakehouse.ecomm`:
  - lakehouse.ecomm.customer (25,000 rows)
  - lakehouse.ecomm.sales    (138,116 rows)
  - lakehouse.ecomm.orders   (397,569 rows)
  - lakehouse.ecomm.products (1,175 rows)

Creates the 4 Silver Iceberg tables in `lakehouse.silver_v2`:
  - lakehouse.silver_v2.customer
  - lakehouse.silver_v2.sales (enriched with item reconciliations & quality flags)
  - lakehouse.silver_v2.orders
  - lakehouse.silver_v2.products
"""

import json
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    spark = (
        SparkSession.builder
        .appName("DS8003_02_Build_Silver")
        .config("spark.sql.iceberg.vectorization.enabled", "false")
        .config("spark.sql.parquet.enableVectorizedReader", "false")
        .getOrCreate()
    )

    # 1. Ensure Silver namespace exists
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver_v2")

    # 2. Load Bronze Iceberg tables
    customer_df = spark.table("lakehouse.ecomm.customer")
    sales_df = spark.table("lakehouse.ecomm.sales")
    orders_df = spark.table("lakehouse.ecomm.orders")
    products_df = spark.table("lakehouse.ecomm.products")

    # 3. Copy customer, orders, and products to Silver with source attributes preserved
    customer_df.writeTo("lakehouse.silver_v2.customer").using("iceberg").createOrReplace()
    orders_df.writeTo("lakehouse.silver_v2.orders").using("iceberg").createOrReplace()
    products_df.writeTo("lakehouse.silver_v2.products").using("iceberg").createOrReplace()

    # 4. Aggregate order line-items (orders) by order_id to reconcile with order headers (sales)
    item_rollups = orders_df.groupBy("order_id").agg(
        F.sum("quantity").cast("int").alias("item_quantity_total"),
        F.countDistinct("product_id").cast("int").alias("distinct_products"),
        F.round(F.sum("net_sales"), 2).alias("item_net_sales_total"),
        F.round(F.sum("profit"), 2).alias("item_profit_total"),
    )

    # 5. Calculate observed distinct order count per customer across the 2021-2025 dataset
    customer_observed = sales_df.groupBy("customer_id").agg(
        F.countDistinct("order_id").cast("int").alias("observed_order_count")
    )

    # 6. Build enriched lakehouse.silver_v2.sales with all validation & derived fields
    silver_sales_df = (
        sales_df.join(item_rollups, on="order_id", how="left")
        .join(customer_observed, on="customer_id", how="left")
        # Check 1: Quantity mismatch between header and sum of line items
        .withColumn(
            "quantity_mismatch_flag",
            F.col("quantity") != F.col("item_quantity_total"),
        )
        # Check 2: Financial mismatches (> $0.01 tolerance)
        .withColumn(
            "net_sales_mismatch_flag",
            F.abs(F.col("net_sales") - F.col("item_net_sales_total")) > 0.01,
        )
        .withColumn(
            "profit_mismatch_flag",
            F.abs(F.col("profit") - F.col("item_profit_total")) > 0.01,
        )
        # Check 3: Customer order count mismatch (source vs observed in dataset)
        .withColumn(
            "order_count_mismatch_flag",
            F.col("customer_order_count") != F.col("observed_order_count"),
        )
        # Check 4: Repeat customer status mismatch
        .withColumn(
            "source_repeat_flag",
            F.lower(F.trim(F.col("is_repeat_customer").cast("string"))).isin("true", "1", "yes"),
        )
        .withColumn(
            "repeat_customer_flag",
            F.col("observed_order_count") > 1,
        )
        .withColumn(
            "repeat_mismatch_flag",
            F.col("source_repeat_flag") != F.col("repeat_customer_flag"),
        )
        # Check 5: Delivery timing metrics (for Completed orders with valid day counts)
        .withColumn(
            "delivery_delay_days",
            F.when(
                (F.col("order_status") == "Completed")
                & F.col("delivery_days").isNotNull()
                & F.col("estimated_delivery_days").isNotNull(),
                (F.col("delivery_days") - F.col("estimated_delivery_days")).cast("int"),
            ).otherwise(F.lit(None).cast("int")),
        )
        .withColumn(
            "late_delivery_flag",
            F.when(
                (F.col("order_status") == "Completed")
                & F.col("delivery_days").isNotNull()
                & F.col("estimated_delivery_days").isNotNull(),
                F.col("delivery_days") > F.col("estimated_delivery_days"),
            ).otherwise(F.lit(None).cast("boolean")),
        )
    )

    silver_sales_df.writeTo("lakehouse.silver_v2.sales").using("iceberg").createOrReplace()

    # 7. Compute and print the validation summary
    summary_row = silver_sales_df.select(
        F.count("*").alias("total_orders"),
        F.sum(F.when(F.col("quantity_mismatch_flag"), 1).otherwise(0)).alias("quantity_mismatch_orders"),
        F.sum(F.when(F.col("net_sales_mismatch_flag"), 1).otherwise(0)).alias("net_sales_mismatch_orders"),
        F.sum(F.when(F.col("profit_mismatch_flag"), 1).otherwise(0)).alias("profit_mismatch_orders"),
        F.sum(F.when(F.col("order_count_mismatch_flag"), 1).otherwise(0)).alias("order_count_mismatch_rows"),
        F.countDistinct(
            F.when(F.col("order_count_mismatch_flag"), F.col("customer_id"))
        ).alias("order_count_mismatch_customers"),
        F.sum(F.when(F.col("repeat_mismatch_flag"), 1).otherwise(0)).alias("repeat_mismatch_rows"),
    ).collect()[0].asDict()

    print("\n" + "=" * 75)
    print("SILVER LAYER VALIDATION SUMMARY (lakehouse.silver_v2.sales)")
    print("=" * 75)
    for k, v in summary_row.items():
        print(f"  {k:35s}: {v:,}")
    print("=" * 75 + "\n")

    # Save validation JSON to /opt/spark/outputs if mounted
    out_dir = "/opt/spark/outputs"
    if os.path.isdir(out_dir):
        with open(os.path.join(out_dir, "silver_validation.json"), "w", encoding="utf-8") as f:
            json.dump(summary_row, f, indent=2)


if __name__ == "__main__":
    main()