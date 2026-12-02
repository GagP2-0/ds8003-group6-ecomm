"""
DS8003 Final Project - Group 6
apps/insights/01_products_insight.py

Products Domain Insight (aligned to `local.silver.*` and `local.gold.*`):
  1. Currency Sanity Check across the 7 source currencies
  2. Realized Net Profit (accounting for returns, cancellations, shipping, discounts & COGS)
     + newly corrected late_delivery_rate
  3. Same-Product Replenishment Rate vs. First-Order Gateway Retention Rate
  4. Market Basket Lift & Cross-Category Bundles (extending local.gold.product_pairs)
  5. 4-Quadrant Strategic Portfolio Matrix (Expand vs. Bundle Anchor vs. Discontinue)

Writes:
  - Iceberg Table: local.gold.product_strategic_matrix (1,175 rows)
  - Iceberg Table: local.gold.product_top_bundles (Top 2,000 high-lift pairs)
  - CSV Exports:   /opt/spark/outputs/products_insight/ (ready for Neo4j import)
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def export_single_csv(df, folder_path: str):
    (
        df.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(folder_path)
    )


def main():
    spark = (
        SparkSession.builder
        .appName("DS8003_Products_Insight")
        .config("spark.sql.iceberg.vectorization.enabled", "false")
        .config("spark.sql.parquet.enableVectorizedReader", "false")
        .getOrCreate()
    )

    out_dir = "/opt/spark/outputs/products_insight"
    os.makedirs(out_dir, exist_ok=True)

    # =========================================================================
    # 0. CURRENCY SANITY CHECK
    # This code joins local.silver.order (which has item pricese and profit, but no currency)
    # to local.silver.sales (which carries currency) and group by currencies to inspect
    # order counts, average item unit proce, total net sales and average margin %
    # =========================================================================
    print("\n" + "=" * 90)
    print("CHECK 0: CURRENCY SCALE & MARGIN CHECK (local.silver.orders + local.silver.sales)")
    print("=" * 90)
    currency_check_df = spark.sql("""
        SELECT
            s.currency,
            COUNT(DISTINCT s.order_id) AS orders,
            COUNT(*) AS item_lines,
            ROUND(AVG(CAST(o.unit_price AS DOUBLE)), 2) AS avg_item_unit_price,
            ROUND(SUM(CAST(o.net_sales AS DOUBLE)), 2) AS total_item_net_sales,
            ROUND(SUM(CAST(o.profit AS DOUBLE)), 2) AS total_item_profit,
            ROUND(SUM(CAST(o.profit AS DOUBLE)) * 100.0 / NULLIF(SUM(CAST(o.net_sales AS DOUBLE)), 0), 2) AS avg_margin_pct
        FROM local.silver.orders o
        INNER JOIN local.silver.sales s
            ON o.order_id = s.order_id
        GROUP BY s.currency
        ORDER BY orders DESC
    """)
    currency_check_df.show(truncate=False)

    # =========================================================================
    # 1. REALIZED PROFITABILITY & MARGIN EROSION (PROFITABILITY)
    # In 03_build_gold.py, spark_sum("profit") adds up every row in local.silver.orders, even when the parent order in sales was Cancelled or Returned.
    # This below separates Completed non-returned orders from Returned & Cancelled drag
    # Realized Net Sales: Counts net_sales only when order_status = 'Completed' and return_status != 'Returned'.
    # Realized Net Profit: Keeps raw_item_profit on non-returned completed orders, counts $0 on cancelled orders, and subtracts sunk shipping_cost (-1.0 * shipping_cost) on returned orders (because the retailer paid to ship the item out and lost the sale).
    # Profit Lost to Returns & Cancellations: Quantifies the exact dollar margin erosion per product (lost profit + returned shipping).
    # =========================================================================
    realized_profit_df = spark.sql("""
        WITH item_orders AS (
            SELECT
                o.order_id,
                o.product_id,
                o.quantity,
                CAST(o.discount_percentage AS DOUBLE) AS discount_percentage,
                CAST(o.discount_amount AS DOUBLE) AS discount_amount,
                CAST(o.gross_sales AS DOUBLE) AS gross_sales,
                CAST(o.shipping_cost AS DOUBLE) AS shipping_cost,
                CAST(o.net_sales AS DOUBLE) AS net_sales,
                CAST(o.product_cost AS DOUBLE) AS product_cost,
                CAST(o.profit AS DOUBLE) AS raw_item_profit,
                s.order_status,
                s.return_status,
                s.late_delivery_flag
            FROM local.silver.orders o
            INNER JOIN local.silver.sales s
                ON o.order_id = s.order_id
        )
        SELECT
            p.product_id,
            p.product_name,
            p.product_category,
            p.product_subcategory,
            p.brand,
            p.supplier,
            CAST(p.unit_price AS DOUBLE) AS catalog_unit_price,
            CAST(p.product_cost AS DOUBLE) AS catalog_unit_cost,
            CAST(p.product_rating AS DOUBLE) AS product_rating,
            COUNT(DISTINCT io.order_id) AS total_orders,
            SUM(io.quantity) AS total_units_ordered,
            ROUND(SUM(io.gross_sales), 2) AS gross_revenue,
            ROUND(SUM(io.discount_amount), 2) AS total_discounts,
            ROUND(SUM(io.shipping_cost), 2) AS total_shipping_cost,
            ROUND(SUM(io.product_cost), 2) AS total_product_cost,
            ROUND(SUM(io.net_sales), 2) AS unadjusted_net_sales,
            ROUND(SUM(io.raw_item_profit), 2) AS unadjusted_profit,

            -- Realized Net Sales: Completed orders that were NOT returned
            ROUND(SUM(
                CASE
                    WHEN io.order_status = 'Completed'
                         AND COALESCE(io.return_status, 'Not Returned') != 'Returned'
                    THEN io.net_sales
                    ELSE 0.0
                END
            ), 2) AS realized_net_sales,

            -- Realized Net Profit: Kept profit on non-returned Completed orders
            -- MINUS sunk shipping cost incurred on Returned orders
            ROUND(SUM(
                CASE
                    WHEN io.order_status = 'Completed'
                         AND COALESCE(io.return_status, 'Not Returned') != 'Returned'
                    THEN io.raw_item_profit
                    WHEN io.return_status = 'Returned'
                    THEN -1.0 * io.shipping_cost
                    ELSE 0.0
                END
            ), 2) AS realized_net_profit,

            -- Total profit eroded by Returns + Cancellations + Returned Shipping
            ROUND(SUM(
                CASE
                    WHEN io.return_status = 'Returned' THEN io.raw_item_profit + io.shipping_cost
                    WHEN io.order_status = 'Cancelled' THEN io.raw_item_profit
                    ELSE 0.0
                END
            ), 2) AS profit_lost_returns_cancels,

            ROUND(SUM(io.discount_amount) * 100.0 / NULLIF(SUM(io.gross_sales), 0), 2) AS weighted_discount_pct,
            ROUND(
                COUNT(DISTINCT CASE WHEN io.return_status = 'Returned' THEN io.order_id END) * 100.0
                / NULLIF(COUNT(DISTINCT io.order_id), 0), 2
            ) AS return_rate_pct,
            ROUND(
                COUNT(DISTINCT CASE WHEN io.order_status = 'Cancelled' THEN io.order_id END) * 100.0
                / NULLIF(COUNT(DISTINCT io.order_id), 0), 2
            ) AS cancel_rate_pct,
            ROUND(
                COUNT(DISTINCT CASE WHEN io.late_delivery_flag = TRUE THEN io.order_id END) * 100.0
                / NULLIF(COUNT(DISTINCT CASE WHEN io.order_status = 'Completed' AND io.late_delivery_flag IS NOT NULL THEN io.order_id END), 0),
                2
            ) AS late_delivery_rate_pct
        FROM local.silver.products p
        LEFT JOIN item_orders io
            ON p.product_id = io.product_id
        GROUP BY
            p.product_id, p.product_name, p.product_category, p.product_subcategory,
            p.brand, p.supplier, p.unit_price, p.product_cost, p.product_rating
    """)

    # =========================================================================
    # 2. RECURRING (REPLENISHMENT) vs. ONE-TIME & FIRST-ORDER GATEWAY PRODUCTS (LOYALTY)
    # 
    # Repeat_customer_rate in Gold only measures whether buyers of a product placed > 1 order 
    # anywhere in the store—it does not tell you whether they re-bought that exact product, nor 
    # whether that product caused them to become a repeat buyer
    #
    # Below code uses Spark SQL Window functions to chronologically number every customer's 1st, 2nd, 3rd, ... order.
    # From that sequence, it computes two distinct loyalty metrics per product:
    #
    # 1. Same-Product Repeat Rate (Replenishment): Counts customers who purchased this exact product_id across 2 or more separate orders (cust_orders_for_product > 1) 
    # versus customers who only ever bought it once (one_time_product_buyers). This answers our goal to separate "products that result in recurring sales from those that are only purchased once".
    #
    # 2. Gateway Retention Rate (Customer Acquisition Magnet): Isolates customers who bought a product during their very first order (earliest_order_rank = 1),
    # and measures what percentage of them returned to place a 2nd+ order in the store (customer_total_store_orders > 1).
    # A low-margin product with a high Gateway Retention Rate is worth keeping because it hooks long-term customers.
    # =========================================================================
    loyalty_df = spark.sql("""
        WITH customer_order_seq AS (
            SELECT
                order_id,
                customer_id,
                observed_order_count,
                ROW_NUMBER() OVER (
                    PARTITION BY customer_id
                    ORDER BY order_date ASC, order_time ASC, order_id ASC
                ) AS customer_order_rank
            FROM local.silver.sales
        ),
        cust_prod_history AS (
            SELECT
                o.product_id,
                s.customer_id,
                COUNT(DISTINCT o.order_id) AS cust_orders_for_product,
                MIN(s.customer_order_rank) AS earliest_order_rank,
                MAX(s.observed_order_count) AS customer_total_store_orders
            FROM local.silver.orders o
            INNER JOIN customer_order_seq s
                ON o.order_id = s.order_id
            GROUP BY o.product_id, s.customer_id
        )
        SELECT
            product_id,
            COUNT(DISTINCT customer_id) AS unique_buyers,
            SUM(CASE WHEN cust_orders_for_product = 1 THEN 1 ELSE 0 END) AS one_time_product_buyers,
            SUM(CASE WHEN cust_orders_for_product > 1 THEN 1 ELSE 0 END) AS repeat_same_product_buyers,
            ROUND(
                SUM(CASE WHEN cust_orders_for_product > 1 THEN 1 ELSE 0 END) * 100.0
                / NULLIF(COUNT(DISTINCT customer_id), 0), 2
            ) AS same_product_repeat_rate_pct,

            -- Gateway metric: Of customers who bought this product in their 1st-ever order,
            -- what % came back to place a 2nd+ order in the store?
            SUM(CASE WHEN earliest_order_rank = 1 THEN 1 ELSE 0 END) AS first_order_buyers,
            SUM(
                CASE WHEN earliest_order_rank = 1 AND customer_total_store_orders > 1
                     THEN 1 ELSE 0 END
            ) AS gateway_retained_buyers,
            ROUND(
                SUM(CASE WHEN earliest_order_rank = 1 AND customer_total_store_orders > 1 THEN 1 ELSE 0 END) * 100.0
                / NULLIF(SUM(CASE WHEN earliest_order_rank = 1 THEN 1 ELSE 0 END), 0), 2
            ) AS gateway_retention_rate_pct
        FROM cust_prod_history
        GROUP BY product_id
    """)

    # =========================================================================
    # 3.Market Basket Lift & Co-Purchase Pull (Extends local.gold.product_pairs)
    #
    # 1. Undirected Network Degree (weighted_copurchase_degree): Because product_pairs stores 
    # each pair once (product_a < product_b), a product can appear in either column. 
    # The script unions (product_a -> product_b) and (product_b -> product_a) and sums co_purchase_count
    # per product. That gives every product a single score measuring how often it gets bought alongside other items.
    #
    # 2. Market Basket Lift: 03_build_gold.py already calculated Support and Confidence (confidence_a_to_b, confidence_b_to_a).
    # We add Lift:  Lift(A, B) = {co_purchase_count X Total Orders} / {Orders_A X Orders_B}
    # {Lift} > 1.0: Customers buy A and B together more often than random chance (true bundle affinity)
    # {Lift} ~ 1.0: Independent purchases (random co-occurrence).
    # {Lift} < 1.0: Substitutes (buying A makes customers less likely to buy B).
    #
    # =========================================================================
    total_orders_cnt = float(spark.table("local.silver.sales").count())
    pairs_df = spark.table("local.gold.product_pairs")
    gold_prod_df = spark.table("local.gold.product_performance").select(
        "product_id",
        "product_name",
        "product_category",
        "product_subcategory",
        F.col("profit").cast("double").alias("gold_profit"),
        F.col("repeat_customer_rate").cast("double").alias("store_repeat_customer_rate"),
    )

    # Undirected degree & weighted co-purchase pull for every product
    edges_undirected = pairs_df.select(
        F.col("product_a").alias("src"),
        F.col("product_b").alias("dst"),
        F.col("co_purchase_count"),
        F.col("shared_customer_count"),
    ).unionAll(
        pairs_df.select(
            F.col("product_b").alias("src"),
            F.col("product_a").alias("dst"),
            F.col("co_purchase_count"),
            F.col("shared_customer_count"),
        )
    )

    centrality_df = edges_undirected.groupBy(F.col("src").alias("product_id")).agg(
        F.countDistinct("dst").alias("distinct_copurchase_partners"),
        F.sum("co_purchase_count").alias("weighted_copurchase_degree"),
        F.max("co_purchase_count").alias("max_pair_copurchase_orders"),
        F.sum("shared_customer_count").alias("total_shared_customer_links"),
    )

    # Compute Lift and enrich with product metadata
    enriched_pairs = (
        pairs_df
        .join(
            gold_prod_df.select(
                F.col("product_id").alias("product_a"),
                F.col("product_name").alias("product_a_name"),
                F.col("product_category").alias("product_a_category"),
                F.col("product_subcategory").alias("product_a_subcategory"),
            ),
            on="product_a",
            how="inner",
        )
        .join(
            gold_prod_df.select(
                F.col("product_id").alias("product_b"),
                F.col("product_name").alias("product_b_name"),
                F.col("product_category").alias("product_b_category"),
                F.col("product_subcategory").alias("product_b_subcategory"),
            ),
            on="product_b",
            how="inner",
        )
        .withColumn(
            "lift",
            F.round(
                (F.col("co_purchase_count") * F.lit(total_orders_cnt))
                / (F.col("product_a_order_count") * F.col("product_b_order_count")),
                3,
            ),
        )
        .withColumn("co_purchase_support", F.round(F.col("co_purchase_support"), 4))
        .withColumn("confidence_a_to_b", F.round(F.col("confidence_a_to_b"), 2))
        .withColumn("confidence_b_to_a", F.round(F.col("confidence_b_to_a"), 2))
        .withColumn(
            "is_cross_category",
            F.col("product_a_category") != F.col("product_b_category"),
        )
    )

    # Top 2,000 strongest co-purchase pairs for Neo4j graph modeling
    top_bundles_df = enriched_pairs.orderBy(
        F.desc("co_purchase_count"), F.desc("lift"), F.desc("shared_customer_count")
    ).limit(2000)

    top_bundles_df.writeTo("local.gold.product_top_bundles").using("iceberg").createOrReplace()

    # =========================================================================
    # 4. 4-QUADRANT STRATEGIC PRODUCT PORTFOLIO MATRIX (Expand vs. Discontinue)
    #
    # Code below joins the Profitability table (Block 1), Loyalty table (Block 2), and Co-Purchase Centrality table (Block 3) 
    # into one master table of all 1,175 products. 
    # It computes the catalog medians (med_profit, med_degree) and bottom-quartile threshold (p25_profit) using percentile_approx(),
    # then assigns every product an explicit strategic decision:
    #
    # Quadrant                 Rule                                Business Meaning & Action
    #
    # 1. Expand & Promote      Profit >= Median                    Core profit engines that also drive multi-item baskets—prioritize inventory and ad spend.
    #                          AND Co-Purchase Degree >= Median
    #
    # 2. Keep as Bundle        Profit < Median AND                 Moderate/low standalone margin, but high cross-sell pull—do not discontinue, or you risk losing attached high-margin sales. 
    #                          Co-Purchase Degree >= Median
    #
    # 3.Maintain / Cross       Profit >= Median AND Co-Purchase    Strong standalone cash cows bought mostly in isolation—prime targets for "Frequently Bought Together" website widgets.
    # -Sell                    Degree < Median
    #
    # 4.Discontinue / Scale    Profit < 25th Percentile AND        Bottom-tier realized profit (often dragged down by returns/shipping) with weak cross-sell value—prime candidates to prune.
    # Back                     Co-Purchase Degree < Median
    #
    # 5. Review / Optimize     25th–50th Percentile Profit AND     Borderline performers—renegotiate supplier cost, tighten discounts, or audit shipping fees before cutting.
    #                          Co-Purchase Degree < Median 
    # =========================================================================
    combined_df = (
        realized_profit_df
        .join(loyalty_df, on="product_id", how="left")
        .join(centrality_df, on="product_id", how="left")
        .join(
            gold_prod_df.select("product_id", "store_repeat_customer_rate"),
            on="product_id",
            how="left",
        )
        .na.fill(0, subset=["distinct_copurchase_partners", "weighted_copurchase_degree"])
        .withColumn(
            "realized_margin_pct",
            F.round(
                F.when(
                    F.col("realized_net_sales") > 0,
                    F.col("realized_net_profit") * 100.0 / F.col("realized_net_sales"),
                ).otherwise(0.0),
                2,
            ),
        )
        .withColumn("revenue_rank", F.dense_rank().over(Window.orderBy(F.desc("gross_revenue"))))
        .withColumn(
            "realized_profit_rank",
            F.dense_rank().over(Window.orderBy(F.desc("realized_net_profit"))),
        )
        .withColumn("rank_drop_erosion", F.col("realized_profit_rank") - F.col("revenue_rank"))
    )

    quantiles = combined_df.select(
        F.percentile_approx(F.col("realized_net_profit").cast("double"), 0.5).alias("med_profit"),
        F.percentile_approx(F.col("realized_net_profit").cast("double"), 0.25).alias("p25_profit"),
        F.percentile_approx(F.col("weighted_copurchase_degree").cast("double"), 0.5).alias("med_degree"),
    ).collect()[0]

    med_profit = float(quantiles["med_profit"])
    p25_profit = float(quantiles["p25_profit"])
    med_degree = float(quantiles["med_degree"])

    strategic_matrix_df = combined_df.withColumn(
        "strategic_quadrant",
        F.when(
            (F.col("realized_net_profit") >= med_profit)
            & (F.col("weighted_copurchase_degree") >= med_degree),
            F.lit("1. Expand & Promote (High Profit + High Cross-Sell)"),
        )
        .when(
            (F.col("realized_net_profit") < med_profit)
            & (F.col("weighted_copurchase_degree") >= med_degree),
            F.lit("2. Keep as Bundle Anchor (Lower Profit + High Cross-Sell)"),
        )
        .when(
            (F.col("realized_net_profit") >= med_profit)
            & (F.col("weighted_copurchase_degree") < med_degree),
            F.lit("3. Maintain / Cross-Sell (High Profit + Lower Bundle Pull)"),
        )
        .when(
            (F.col("realized_net_profit") < p25_profit)
            & (F.col("weighted_copurchase_degree") < med_degree),
            F.lit("4. Discontinue / Scale Back (Bottom-25% Profit + Low Pull)"),
        )
        .otherwise(F.lit("5. Review / Optimize Pricing & Shipping")),
    )

    strategic_matrix_df.writeTo("local.gold.product_strategic_matrix").using("iceberg").createOrReplace()

    # =========================================================================
    # 5. PRINT SUMMARY TABLES FOR REPORT & EXPORT CSVs FOR NEO4J
    # Saves two new Iceberg tables (local.gold.product_strategic_matrix and local.gold.product_top_bundles)
    # Exports 3 clean single-file CSVs (coalesce(1)) into /opt/spark/outputs/products_insight/ so Neo4j and any charting notebook can read them immediately.
    # =========================================================================
    print("\n" + "=" * 90)
    print(f"INSIGHT 3A: STRATEGIC PORTFOLIO MATRIX (Median Profit={med_profit:,.2f}, Median Degree={med_degree:,.0f})")
    print("=" * 90)
    strategic_matrix_df.groupBy("strategic_quadrant").agg(
        F.count("*").alias("products"),
        F.round(F.sum("gross_revenue"), 2).alias("gross_revenue"),
        F.round(F.sum("realized_net_profit"), 2).alias("realized_profit"),
        F.round(F.sum("profit_lost_returns_cancels"), 2).alias("lost_to_returns_cancels"),
        F.round(F.avg("return_rate_pct"), 2).alias("avg_return_pct"),
        F.round(F.avg("late_delivery_rate_pct"), 2).alias("avg_late_pct"),
        F.round(F.avg("same_product_repeat_rate_pct"), 2).alias("avg_same_prod_repeat_pct"),
    ).orderBy("strategic_quadrant").show(truncate=False)

    print("\n" + "=" * 90)
    print("INSIGHT 3B: TOP 10 'REVENUE MIRAGE' PRODUCTS (Biggest Rank Drop from Gross Revenue -> Realized Profit)")
    print("=" * 90)
    strategic_matrix_df.select(
        "product_id", "product_name", "product_category",
        "gross_revenue", "realized_net_profit", "profit_lost_returns_cancels",
        "weighted_discount_pct", "return_rate_pct", "late_delivery_rate_pct",
        "revenue_rank", "realized_profit_rank", "rank_drop_erosion",
    ).orderBy(F.desc("rank_drop_erosion")).limit(10).show(truncate=False)

    print("\n" + "=" * 90)
    print("INSIGHT 3C: TOP 10 CO-PURCHASED BUNDLES (By Co-Purchase Orders & Lift)")
    print("=" * 90)
    top_bundles_df.select(
        "product_a", "product_a_name", "product_a_category",
        "product_b", "product_b_name", "product_b_category",
        "co_purchase_count", "confidence_a_to_b", "lift", "is_cross_category",
    ).limit(10).show(truncate=False)

    print("\n" + "=" * 90)
    print("INSIGHT 3D: TOP 10 RECURRING (REPLENISHMENT) vs. GATEWAY PRODUCTS")
    print("=" * 90)
    strategic_matrix_df.select(
        "product_id", "product_name", "product_category",
        "unique_buyers", "repeat_same_product_buyers",
        "same_product_repeat_rate_pct", "gateway_retention_rate_pct",
        "realized_net_profit",
    ).orderBy(F.desc("same_product_repeat_rate_pct"), F.desc("unique_buyers")).limit(10).show(truncate=False)

    print("\n" + "=" * 90)
    print("INSIGHT 3E: BOTTOM 10 PRODUCTS TO DISCONTINUE / SCALE BACK")
    print("=" * 90)
    strategic_matrix_df.filter(
        F.col("strategic_quadrant").startswith("4. Discontinue")
    ).select(
        "product_id", "product_name", "product_category", "supplier",
        "total_orders", "gross_revenue", "realized_net_profit",
        "return_rate_pct", "cancel_rate_pct", "late_delivery_rate_pct",
        "weighted_copurchase_degree",
    ).orderBy(F.asc("realized_net_profit")).limit(10).show(truncate=False)

    # Export CSVs for Charts & Neo4j
    export_single_csv(strategic_matrix_df, os.path.join(out_dir, "neo4j_product_nodes"))
    export_single_csv(top_bundles_df, os.path.join(out_dir, "neo4j_copurchase_edges"))
    export_single_csv(currency_check_df, os.path.join(out_dir, "currency_check"))
    print(f"\nSUCCESS: Wrote Iceberg Gold tables and exported Neo4j CSVs to {out_dir}")

    spark.stop()


if __name__ == "__main__":
    main()