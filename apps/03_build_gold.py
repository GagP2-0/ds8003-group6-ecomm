# DS8003 V2: V1-exact analytical Gold definitions, mapped onto Spencer's naming.
# Input tables (read only): lakehouse.silver_v2.customer, sales, orders, products.
# Output tables ONLY: lakehouse.gold_aligned_v2.*
# The existing lakehouse.gold_v2 and all V1 tables are never written here.
# All monetary values preserve V1's currency-mixed calculation definition.
# Cross-currency sums are NOT economically comparable; see README.
import os
import csv
import json
from pathlib import Path

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("DS8003_Ecommerce_Build_Gold")
    .getOrCreate()
)


spark.sql('CREATE NAMESPACE IF NOT EXISTS lakehouse.gold_aligned_v2')

# Safety: prevent accidental replacement of tables created by teammates.
import sys as _sys
_allow_gold_rebuild = '--overwrite-derived' in _sys.argv
_gold_names = [
    'product_performance', 'customer_value', 'product_customer_segment',
    'delivery_performance', 'supplier_exposure', 'product_pairs',
    'marketing_channel_performance',
]
_existing_gold = [name for name in _gold_names if spark.catalog.tableExists(
    'lakehouse.gold_aligned_v2.' + name)]
if _existing_gold and not _allow_gold_rebuild:
    raise RuntimeError('Gold tables already exist; will not overwrite: ' +
                       ', '.join(_existing_gold) +
                       '. Use --overwrite-derived only when your team authorizes replacement.')

# V2 source naming follows Spencer's tables:
# sales = order headers; orders = order-item detail.
customers = spark.table("lakehouse.silver_v2.customer")
orders = spark.table("lakehouse.silver_v2.sales")
items = spark.table("lakehouse.silver_v2.orders").withColumnRenamed(
    "product_cost", "extended_product_cost"
)
products = spark.table("lakehouse.silver_v2.products")

# Match V1's completed-order eligibility rule without changing Silver V2.
from pyspark.sql import functions as _F
orders = orders.withColumn(
    "late_delivery_flag",
    _F.when(
        (_F.col("order_status") == "Completed")
        & _F.col("delivery_days").isNotNull()
        & _F.col("estimated_delivery_days").isNotNull(),
        _F.col("delivery_days") > _F.col("estimated_delivery_days")
    )
)


print("Silver Iceberg tables loaded successfully")

print("Customers:", customers.count())
print("Orders:", orders.count())
print("Order Items:", items.count())
print("Products:", products.count())

from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    sum as spark_sum,
    min as spark_min,
    max as spark_max,
    avg,
    when,
    lit
)

product_base = (
    items
    .join(
        products,
        on="product_id",
        how="left"
    )
    .join(
        orders.select(
            "order_id",
            "customer_id",
            "order_status",
            "return_status",
            "late_delivery_flag",
            "repeat_customer_flag"
        ),
        on="order_id",
        how="left"
    )
)

gold_product_performance = (
    product_base
    .groupBy(
        "product_id",
        "product_name",
        "product_category",
        "product_subcategory",
        "brand",
        "supplier"
    )
    .agg(
        countDistinct("order_id").alias("order_count"),
        countDistinct("customer_id").alias("customer_count"),
        spark_sum("quantity").alias("units_sold"),
        spark_sum("gross_sales").alias("gross_sales"),
        spark_sum("discount_amount").alias("discount_amount"),
        spark_sum("net_sales").alias("net_sales"),
        spark_sum("extended_product_cost").alias("extended_product_cost"),
        spark_sum("profit").alias("profit"),
        countDistinct(
            when(
                col("return_status") == "Returned",
                col("order_id")
            )
        ).alias("returned_order_count"),
        countDistinct(
            when(
               (col("order_status") == "Completed")
                & col("late_delivery_flag").isNotNull(),
                col("order_id")
            )
        ).alias("eligible_delivery_order_count"),
        countDistinct(
            when(
                col("late_delivery_flag") == True,
                col("order_id")
            )
        ).alias("late_delivery_count")
    )
)

print("gold_product_performance base created")
print(
    "gold_product_performance row count:",
    gold_product_performance.count()
)

gold_product_performance.printSchema()

gold_product_performance = (
    gold_product_performance
    .withColumn(
        "profit_margin_pct",
        when(
            col("net_sales") != 0,
            col("profit") / col("net_sales") * 100
        )
    )
    .withColumn(
        "return_rate",
        when(
            col("order_count") != 0,
            col("returned_order_count") / col("order_count") * 100
        )
    )
    .withColumn(
        "late_delivery_rate",
        when(
            col("eligible_delivery_order_count") != 0,
            col("late_delivery_count")
            / col("eligible_delivery_order_count")* 100
        )
    )
)

print("Derived product metrics added")

gold_product_performance.select(
    "product_id",
    "order_count",
    "customer_count",
    "units_sold",
    "net_sales",
    "profit",
    "profit_margin_pct",
    "returned_order_count",
    "return_rate",
    "eligible_delivery_order_count",
    "late_delivery_count",
    "late_delivery_rate"
).printSchema()

gold_product_performance = (
    gold_product_performance
    .withColumn(
        "average_order_value",
        when(
            col("order_count") != 0,
            col("net_sales") / col("order_count")
        )
    )
    .withColumn(
        "sales_weighted_discount_pct",
        when(
            col("gross_sales") != 0,
            col("discount_amount") / col("gross_sales") * 100
        )
    )
)

print("Additional product metrics added")

gold_product_performance.select(
    "average_order_value",
    "sales_weighted_discount_pct"
).printSchema()

product_repeat_metrics = (
    product_base
    .groupBy("product_id")
    .agg(
        countDistinct(
            when(
                col("repeat_customer_flag") == True,
                col("customer_id")
            )
        ).alias("repeat_customer_count")
    )
)

gold_product_performance = (
    gold_product_performance
    .join(
        product_repeat_metrics,
        on="product_id",
        how="left"
    )
    .withColumn(
        "repeat_customer_rate",
        when(
            col("customer_count") != 0,
            col("repeat_customer_count") / col("customer_count") * 100
        )
    )
)

print("Product repeat-customer metrics added")

gold_product_performance.select(
    "repeat_customer_count",
    "repeat_customer_rate"
).printSchema()

print("\n====================")
print("GOLD PRODUCT PERFORMANCE SAMPLE")
print("====================")

gold_product_performance.select(
    "product_id",
    "product_name",
    "order_count",
    "customer_count",
    "units_sold",
    "net_sales",
    "profit",
    "profit_margin_pct",
    "repeat_customer_count",
    "repeat_customer_rate",
    "returned_order_count",
    "return_rate",
    "eligible_delivery_order_count",
    "late_delivery_count",
    "late_delivery_rate"
).orderBy(
    col("net_sales").desc()
).show(10, truncate=False)

print("\n====================")
print("GOLD PRODUCT TOTAL RECONCILIATION")
print("====================")

gold_totals = gold_product_performance.agg(
    spark_sum("units_sold").alias("gold_units_sold"),
    spark_sum("gross_sales").alias("gold_gross_sales"),
    spark_sum("discount_amount").alias("gold_discount_amount"),
    spark_sum("net_sales").alias("gold_net_sales"),
    spark_sum("extended_product_cost").alias("gold_extended_product_cost"),
    spark_sum("profit").alias("gold_profit")
)

silver_item_totals = items.agg(
    spark_sum("quantity").alias("silver_units_sold"),
    spark_sum("gross_sales").alias("silver_gross_sales"),
    spark_sum("discount_amount").alias("silver_discount_amount"),
    spark_sum("net_sales").alias("silver_net_sales"),
    spark_sum("extended_product_cost").alias("silver_extended_product_cost"),
    spark_sum("profit").alias("silver_profit")
)

print("GOLD TOTALS")
gold_totals.show(truncate=False)

print("SILVER ITEM TOTALS")
silver_item_totals.show(truncate=False)

print("\n====================")
print("WRITE GOLD PRODUCT PERFORMANCE TO ICEBERG")
print("====================")

spark.sql("""
CREATE NAMESPACE IF NOT EXISTS lakehouse.gold_aligned_v2
""")

gold_product_performance.writeTo(
    "lakehouse.gold_aligned_v2.product_performance"
).using("iceberg").createOrReplace()

print("gold_product_performance written to Iceberg")



# ============================================================
# 1. GOLD CUSTOMER VALUE
# Grain: one row per active customer
# ============================================================

customer_orders = (
    orders
    .groupBy("customer_id")
    .agg(
        countDistinct("order_id").alias("order_count"),
        spark_min("order_date").alias("first_order_date"),
        spark_max("order_date").alias("last_order_date"),
        spark_sum("net_sales").alias("net_sales"),
        spark_sum("profit").alias("profit")
    )
    .withColumn(
        "repeat_customer_flag",
        col("order_count") > 1
    )
    .withColumn(
        "average_order_value",
        when(
            col("order_count") != 0,
            col("net_sales") / col("order_count")
        )
    )
)

gold_customer_value = (
    customer_orders
    .join(
        customers,
        on="customer_id",
        how="left"
    )
)

gold_customer_value.writeTo(
    "lakehouse.gold_aligned_v2.customer_value"
).using("iceberg").createOrReplace()

print("gold_customer_value written")


# ============================================================
# 2. GOLD PRODUCT CUSTOMER SEGMENT
# Grain: product_id x customer_segment
# ============================================================

product_customer_base = (
    items
    .join(
        orders.select(
            "order_id",
            "customer_id",
            "customer_segment",
            "repeat_customer_flag"
        ),
        on="order_id",
        how="left"
    )
)

gold_product_customer_segment = (
    product_customer_base
    .groupBy(
        "product_id",
        "customer_segment"
    )
    .agg(
        countDistinct("order_id").alias("order_count"),
        countDistinct("customer_id").alias("customer_count"),

        countDistinct(
            when(
                col("repeat_customer_flag") == True,
                col("customer_id")
            )
        ).alias("repeat_customer_count"),

        spark_sum("quantity").alias("units_sold"),
        spark_sum("net_sales").alias("net_sales"),
        spark_sum("profit").alias("profit")
    )
    .withColumn(
        "repeat_customer_rate",
        when(
            col("customer_count") != 0,
            col("repeat_customer_count")
            / col("customer_count") * 100
        )
    )
    .withColumn(
        "profit_margin_pct",
        when(
            col("net_sales") != 0,
            col("profit") / col("net_sales") * 100
        )
    )
)

gold_product_customer_segment.writeTo(
    "lakehouse.gold_aligned_v2.product_customer_segment"
).using("iceberg").createOrReplace()

print("gold_product_customer_segment written")


# ============================================================
# 3. GOLD DELIVERY PERFORMANCE
# Grain: product x region x warehouse x shipping method
# ============================================================

# Distinct order-product prevents repeated item lines from
# duplicating order-level delivery metrics.
order_product = (
    items
    .select(
        "order_id",
        "product_id"
    )
    .distinct()
)

delivery_base = (
    order_product
    .join(
        orders.select(
            "order_id",
            "region",
            "warehouse",
            "shipping_method",
            "order_status",
            "return_status",
            "customer_rating",
            "late_delivery_flag"
        ),
        on="order_id",
        how="left"
    )
)

gold_delivery_performance = (
    delivery_base
    .groupBy(
        "product_id",
        "region",
        "warehouse",
        "shipping_method"
    )
    .agg(
        countDistinct("order_id").alias("order_count"),

        countDistinct(
            when(
                (col("order_status") == "Completed")
                & col("late_delivery_flag").isNotNull(),
                col("order_id")
            )
        ).alias("eligible_delivery_order_count"),

        countDistinct(
            when(
                col("late_delivery_flag") == True,
                col("order_id")
            )
        ).alias("late_delivery_count"),

        countDistinct(
            when(
                col("return_status") == "Returned",
                col("order_id")
            )
        ).alias("returned_order_count"),

        countDistinct(
            when(
                col("order_status") == "Cancelled",
                col("order_id")
            )
        ).alias("cancelled_order_count"),

        avg("customer_rating").alias("avg_customer_rating")
    )
    .withColumn(
        "late_delivery_rate",
        when(
            col("eligible_delivery_order_count") != 0,
            col("late_delivery_count")
            / col("eligible_delivery_order_count") * 100
        )
    )
    .withColumn(
        "return_rate",
        when(
            col("order_count") != 0,
            col("returned_order_count")
            / col("order_count") * 100
        )
    )
    .withColumn(
        "cancellation_rate",
        when(
            col("order_count") != 0,
            col("cancelled_order_count")
            / col("order_count") * 100
        )
    )
)

gold_delivery_performance.writeTo(
    "lakehouse.gold_aligned_v2.delivery_performance"
).using("iceberg").createOrReplace()

print("gold_delivery_performance written")


# ============================================================
# 4. GOLD SUPPLIER EXPOSURE
# Grain: supplier x product_id
# ============================================================

supplier_base = (
    items
    .join(
        products.select(
            "product_id",
            "supplier",
            "product_category",
            "product_subcategory"
        ),
        on="product_id",
        how="left"
    )
    .join(
        orders.select(
            "order_id",
            "customer_id",
            "return_status",
            "late_delivery_flag",
            "order_status"
        ),
        on="order_id",
        how="left"
    )
)

gold_supplier_exposure = (
    supplier_base
    .groupBy(
        "supplier",
        "product_id",
        "product_category",
        "product_subcategory"
    )
    .agg(
        countDistinct("order_id").alias("order_count"),
        countDistinct("customer_id").alias("customer_count"),
        spark_sum("net_sales").alias("supplier_sales_exposure"),
        spark_sum("profit").alias("supplier_profit_exposure"),

        countDistinct(
            when(
                col("return_status") == "Returned",
                col("order_id")
            )
        ).alias("returned_order_count"),

        countDistinct(
            when(
                (col("order_status") == "Completed")
                & col("late_delivery_flag").isNotNull(),
                col("order_id")
            )
        ).alias("eligible_delivery_order_count"),

        countDistinct(
            when(
                col("late_delivery_flag") == True,
                col("order_id")
            )
        ).alias("late_delivery_count")
    )
    .withColumn(
        "return_rate",
        when(
            col("order_count") != 0,
            col("returned_order_count") / col("order_count") * 100
        )
    )
    .withColumn(
        "late_delivery_rate",
        when(
            col("eligible_delivery_order_count") != 0,
            col("late_delivery_count")
            / col("eligible_delivery_order_count") * 100
        )
    )

    # Matching rule still requires team approval.
    # Keep field in contract but do not invent a definition.
    .withColumn(
        "supplier_alternative_count",
        lit(None).cast("int")
    )
)

supplier_totals = (
    gold_supplier_exposure
    .agg(
        spark_sum("supplier_sales_exposure").alias("all_supplier_sales"),
        spark_sum("supplier_profit_exposure").alias("all_supplier_profit")
    )
    .collect()[0]
)

total_supplier_sales = supplier_totals["all_supplier_sales"]
total_supplier_profit = supplier_totals["all_supplier_profit"]

gold_supplier_exposure = (
    gold_supplier_exposure
    .withColumn(
        "supplier_sales_share_pct",
        when(
            lit(total_supplier_sales) != 0,
            col("supplier_sales_exposure")
            / lit(total_supplier_sales) * 100
        )
    )
    .withColumn(
        "supplier_profit_share_pct",
        when(
            lit(total_supplier_profit) != 0,
            col("supplier_profit_exposure")
            / lit(total_supplier_profit) * 100
        )
    )
)

gold_supplier_exposure.writeTo(
    "lakehouse.gold_aligned_v2.supplier_exposure"
).using("iceberg").createOrReplace()

print("gold_supplier_exposure written")


# ============================================================
# 5. GOLD PRODUCT PAIRS
# Grain: canonical product_a x product_b
# ============================================================

basket = (
    items
    .select(
        "order_id",
        "product_id"
    )
    .distinct()
)

eligible_basket_orders = (
    basket
    .groupBy("order_id")
    .agg(
        countDistinct("product_id").alias("distinct_products")
    )
    .filter(
        col("distinct_products") >= 2
    )
)

eligible_basket_order_count = eligible_basket_orders.count()

order_pairs = (
    basket.alias("a")
    .join(
        basket.alias("b"),
        (
            col("a.order_id") == col("b.order_id")
        )
        & (
            col("a.product_id") < col("b.product_id")
        ),
        how="inner"
    )
    .select(
        col("a.order_id").alias("order_id"),
        col("a.product_id").alias("product_a"),
        col("b.product_id").alias("product_b")
    )
)

pair_order_counts = (
    order_pairs
    .groupBy(
        "product_a",
        "product_b"
    )
    .agg(
        countDistinct("order_id").alias("co_purchase_count")
    )
)

product_order_counts = (
    basket
    .groupBy("product_id")
    .agg(
        countDistinct("order_id").alias("product_order_count")
    )
)

pair_order_counts = (
    pair_order_counts
    .join(
        product_order_counts
        .withColumnRenamed("product_id", "product_a")
        .withColumnRenamed(
            "product_order_count",
            "product_a_order_count"
        ),
        on="product_a",
        how="left"
    )
    .join(
        product_order_counts
        .withColumnRenamed("product_id", "product_b")
        .withColumnRenamed(
            "product_order_count",
            "product_b_order_count"
        ),
        on="product_b",
        how="left"
    )
)

customer_product = (
    orders
    .select(
        "order_id",
        "customer_id"
    )
    .join(
        basket,
        on="order_id",
        how="inner"
    )
    .select(
        "customer_id",
        "product_id"
    )
    .distinct()
)

customer_pairs = (
    customer_product.alias("a")
    .join(
        customer_product.alias("b"),
        (
            col("a.customer_id") == col("b.customer_id")
        )
        & (
            col("a.product_id") < col("b.product_id")
        ),
        how="inner"
    )
    .groupBy(
        col("a.product_id").alias("product_a"),
        col("b.product_id").alias("product_b")
    )
    .agg(
        countDistinct(
            col("a.customer_id")
        ).alias("shared_customer_count")
    )
)

gold_product_pairs = (
    pair_order_counts
    .join(
        customer_pairs,
        on=["product_a", "product_b"],
        how="left"
    )
    .withColumn(
        "co_purchase_support",
        when(
            lit(eligible_basket_order_count) != 0,
            col("co_purchase_count")
            / lit(eligible_basket_order_count) * 100
        )
    )
    .withColumn(
        "confidence_a_to_b",
        when(
            col("product_a_order_count") != 0,
            col("co_purchase_count")
            / col("product_a_order_count") * 100
        )
    )
    .withColumn(
        "confidence_b_to_a",
        when(
            col("product_b_order_count") != 0,
            col("co_purchase_count")
            / col("product_b_order_count") * 100
        )
    )
)

gold_product_pairs.writeTo(
    "lakehouse.gold_aligned_v2.product_pairs"
).using("iceberg").createOrReplace()

print("gold_product_pairs written")


# ============================================================
# 6. GOLD MARKETING CHANNEL PERFORMANCE
# Grain: product_id x marketing_channel x sales_channel
# ============================================================

marketing_base = (
    items
    .join(
        orders.select(
            "order_id",
            "customer_id",
            "marketing_channel",
            "sales_channel",
            "repeat_customer_flag"
        ),
        on="order_id",
        how="left"
    )
)

gold_marketing_channel_performance = (
    marketing_base
    .groupBy(
        "product_id",
        "marketing_channel",
        "sales_channel"
    )
    .agg(
        countDistinct("order_id").alias("channel_order_count"),
        countDistinct("customer_id").alias("channel_customer_count"),

        countDistinct(
            when(
                col("repeat_customer_flag") == True,
                col("customer_id")
            )
        ).alias("channel_repeat_customer_count"),

        spark_sum("gross_sales").alias("gross_sales"),
        spark_sum("discount_amount").alias("discount_amount"),
        spark_sum("net_sales").alias("net_sales"),
        spark_sum("profit").alias("profit")
    )
    .withColumn(
        "channel_repeat_customer_rate",
        when(
            col("channel_customer_count") != 0,
            col("channel_repeat_customer_count")
            / col("channel_customer_count") * 100
        )
    )
    .withColumn(
        "profit_margin_pct",
        when(
            col("net_sales") != 0,
            col("profit") / col("net_sales") * 100
        )
    )
    .withColumn(
        "sales_weighted_discount_pct",
        when(
            col("gross_sales") != 0,
            col("discount_amount")
            / col("gross_sales") * 100
        )
    )
)

gold_marketing_channel_performance.writeTo(
    "lakehouse.gold_aligned_v2.marketing_channel_performance"
).using("iceberg").createOrReplace()

print("gold_marketing_channel_performance written")


# ============================================================
# VALIDATION
# ============================================================

print("\n======================================")
print("GOLD TABLE ROW COUNTS")
print("======================================")

gold_counts = [
    (
        "product_performance",
        spark.table(
            "lakehouse.gold_aligned_v2.product_performance"
        ).count()
    ),
    (
        "customer_value",
        spark.table(
            "lakehouse.gold_aligned_v2.customer_value"
        ).count()
    ),
    (
        "product_customer_segment",
        spark.table(
            "lakehouse.gold_aligned_v2.product_customer_segment"
        ).count()
    ),
    (
        "delivery_performance",
        spark.table(
            "lakehouse.gold_aligned_v2.delivery_performance"
        ).count()
    ),
    (
        "supplier_exposure",
        spark.table(
            "lakehouse.gold_aligned_v2.supplier_exposure"
        ).count()
    ),
    (
        "product_pairs",
        spark.table(
            "lakehouse.gold_aligned_v2.product_pairs"
        ).count()
    ),
    (
        "marketing_channel_performance",
        spark.table(
            "lakehouse.gold_aligned_v2.marketing_channel_performance"
        ).count()
    )
]

for table_name, row_count in gold_counts:
    print(f"{table_name}: {row_count}")


# ============================================================
# RECONCILIATION CHECKS
# ============================================================

print("\n======================================")
print("GOLD RECONCILIATION CHECKS")
print("======================================")

# Customer value should equal active customers.
active_customers = (
    orders
    .select("customer_id")
    .distinct()
    .count()
)

gold_customer_count = spark.table(
    "lakehouse.gold_aligned_v2.customer_value"
).count()

print(
    "Customer value rows vs active customers:",
    gold_customer_count,
    active_customers
)


# Supplier financial totals should reconcile to Silver items.
supplier_check = (
    spark.table("lakehouse.gold_aligned_v2.supplier_exposure")
    .agg(
        spark_sum(
            "supplier_sales_exposure"
        ).alias("supplier_sales"),
        spark_sum(
            "supplier_profit_exposure"
        ).alias("supplier_profit")
    )
    .collect()[0]
)

item_check = (
    items
    .agg(
        spark_sum("net_sales").alias("item_sales"),
        spark_sum("profit").alias("item_profit")
    )
    .collect()[0]
)

print(
    "Supplier sales vs Silver item sales:",
    supplier_check["supplier_sales"],
    item_check["item_sales"]
)

print(
    "Supplier profit vs Silver item profit:",
    supplier_check["supplier_profit"],
    item_check["item_profit"]
)


# Marketing financial totals should reconcile to Silver items.
marketing_check = (
    spark.table(
        "lakehouse.gold_aligned_v2.marketing_channel_performance"
    )
    .agg(
        spark_sum("net_sales").alias("marketing_sales"),
        spark_sum("profit").alias("marketing_profit")
    )
    .collect()[0]
)

print(
    "Marketing sales vs Silver item sales:",
    marketing_check["marketing_sales"],
    item_check["item_sales"]
)

print(
    "Marketing profit vs Silver item profit:",
    marketing_check["marketing_profit"],
    item_check["item_profit"]
)


# Product-customer-segment financials should reconcile.
segment_check = (
    spark.table(
        "lakehouse.gold_aligned_v2.product_customer_segment"
    )
    .agg(
        spark_sum("net_sales").alias("segment_sales"),
        spark_sum("profit").alias("segment_profit")
    )
    .collect()[0]
)

print(
    "Segment sales vs Silver item sales:",
    segment_check["segment_sales"],
    item_check["item_sales"]
)

print(
    "Segment profit vs Silver item profit:",
    segment_check["segment_profit"],
    item_check["item_profit"]
)


# Known global delivery result.
global_late_count = (
    orders
    .filter(col("late_delivery_flag") == True)
    .count()
)

print(
    "Global late completed orders:",
    global_late_count
)


# Known quantity DQ result remains unchanged.
quantity_mismatch_count = (
    orders
    .filter(col("quantity_mismatch_flag") == True)
    .count()
)

print(
    "Quantity mismatch orders:",
    quantity_mismatch_count
)


print("\nALL REMAINING GOLD TABLES BUILT AND VALIDATED")


# === Alignment verification and team exports ===
expected_counts = {
    "product_performance": 1175,
    "customer_value": 24911,
    "product_customer_segment": 4700,
    "delivery_performance": 238294,
    "supplier_exposure": 1175,
    "product_pairs": 369814,
    "marketing_channel_performance": 45151,
}
out_root = Path(os.environ.get("DS8003_OUTPUT_DIR", "/opt/spark/group_outputs"))
out_root.mkdir(parents=True, exist_ok=True)
actual_counts = {}
comparison = []
for name, expected in expected_counts.items():
    actual = spark.table("lakehouse.gold_aligned_v2." + name).count()
    actual_counts[name] = actual
    state = "MATCH" if expected == actual else "INVESTIGATE"
    comparison.append((name, expected, actual, state))
    print(f"[ALIGNMENT] {name}: V1={expected:,}; V2={actual:,}; {state}", flush=True)

# Verify the original V1 aggregation behaviour using V2 Silver rows.
from pyspark.sql.functions import sum as _sum
item_totals = items.agg(_sum("net_sales").alias("sales"), _sum("profit").alias("profit")).first()
financial_checks = {}
for name, sales_col, profit_col in [
    ("product_performance", "net_sales", "profit"),
    ("product_customer_segment", "net_sales", "profit"),
    ("supplier_exposure", "supplier_sales_exposure", "supplier_profit_exposure"),
    ("marketing_channel_performance", "net_sales", "profit"),
]:
    row = spark.table("lakehouse.gold_aligned_v2." + name).agg(
        _sum(sales_col).alias("sales"), _sum(profit_col).alias("profit")
    ).first()
    financial_checks[name] = {
        "sales_sum": row["sales"], "profit_sum": row["profit"],
        "sales_diff_from_items": row["sales"] - item_totals["sales"],
        "profit_diff_from_items": row["profit"] - item_totals["profit"],
    }
    print(f"[FINANCE] {name}: " + str(financial_checks[name]), flush=True)

with (out_root / "gold_alignment_counts.csv").open("w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["gold_table", "v1_reference_rows", "v2_aligned_rows", "status"])
    writer.writerows(comparison)
with (out_root / "gold_alignment_summary.json").open("w", encoding="utf-8") as f:
    json.dump({"counts": actual_counts, "financial_checks": financial_checks,
               "silver_item_sales": item_totals["sales"],
               "silver_item_profit": item_totals["profit"],
               "notes": [
                   "Original V1 Gold grain and formula definitions preserved.",
                   "V2 source tables use Spencer names: sales=orders headers; orders=items.",
                   "Aggregated money mixes currencies exactly as in V1 and must not be reported as converted currency.",
                   "Matching row counts alone do not prove record-level numeric equivalence.",
                   "Existing V2 Gold and Silver tables are unchanged."
               ]}, f, indent=2)

# Export once after all seven tables have been created. CSV is not an Iceberg snapshot.
for name in expected_counts:
    target = "file://" + str(out_root / "gold_aligned_v2_exports" / name)
    spark.table("lakehouse.gold_aligned_v2." + name).coalesce(1).write.mode("overwrite") \
        .option("header", "true").csv(target)
    print("[CSV EXPORT] " + name + " -> " + target, flush=True)

if any(status != "MATCH" for _, _, _, status in comparison):
    print("[WARNING] Some V2 Gold row counts differ from the V1 reference. See gold_alignment_counts.csv.", flush=True)
else:
    print("[SUCCESS] All seven aligned Gold table row counts match V1 reference.", flush=True)
print("[DONE] Existing Gold V2 tables were not overwritten.", flush=True)
spark.stop()
