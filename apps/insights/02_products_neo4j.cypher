// 1. Reset graph & create uniqueness constraints
MATCH (n) DETACH DELETE n;
CREATE CONSTRAINT product_id_unique IF NOT EXISTS FOR (p:Product) REQUIRE p.product_id IS UNIQUE;
CREATE CONSTRAINT category_name_unique IF NOT EXISTS FOR (c:Category) REQUIRE c.name IS UNIQUE;

// 2. Load 1,175 Product Nodes + Category Nodes
LOAD CSV WITH HEADERS FROM 'file:///neo4j_products.csv' AS row
MERGE (p:Product {product_id: row.product_id})
SET p.name = row.product_name,
    p.category = row.product_category,
    p.subcategory = row.product_subcategory,
    p.supplier = row.supplier,
    p.gross_revenue = toFloat(row.gross_revenue),
    p.realized_profit = toFloat(row.realized_net_profit),
    p.discount_pct = toFloat(row.weighted_discount_pct),
    p.return_rate = toFloat(row.return_rate_pct),
    p.late_rate = toFloat(row.late_delivery_rate_pct),
    p.repeat_rate = toFloat(row.same_product_repeat_rate_pct),
    p.quadrant = row.strategic_quadrant
MERGE (c:Category {name: row.product_category})
MERGE (p)-[:IN_CATEGORY]->(c);

// 3. Load Top 2,000 High-Lift Co-Purchase Edges
LOAD CSV WITH HEADERS FROM 'file:///neo4j_bundles.csv' AS row
MATCH (a:Product {product_id: row.product_a})
MATCH (b:Product {product_id: row.product_b})
MERGE (a)-[r:CO_PURCHASED_WITH]->(b)
SET r.orders = toInteger(row.co_purchase_count),
    r.lift = toFloat(row.lift),
    r.confidence_ab = toFloat(row.confidence_a_to_b),
    r.shared_customers = toInteger(row.shared_customer_count),
    r.cross_category = (row.is_cross_category = 'true');

// 4. Run Neo4j Graph Data Science (PageRank + Louvain Modularity)
CALL gds.graph.drop('productCoPurchaseGraph', false);

CALL gds.graph.project(
  'productCoPurchaseGraph',
  'Product',
  {
    CO_PURCHASED_WITH: {
      orientation: 'UNDIRECTED',
      properties: ['orders', 'lift']
    }
  }
);

CALL gds.pageRank.write('productCoPurchaseGraph', {
  maxIterations: 20,
  dampingFactor: 0.85,
  relationshipWeightProperty: 'orders',
  writeProperty: 'pagerank'
}) YIELD nodePropertiesWritten, ranIterations;

CALL gds.louvain.write('productCoPurchaseGraph', {
  relationshipWeightProperty: 'orders',
  writeProperty: 'community_id'
}) YIELD communityCount, modularity;

// 5. TABLE FOR REPORT: Top 15 Catalog Hubs by GDS PageRank
MATCH (p:Product)
WHERE p.pagerank IS NOT NULL
RETURN p.product_id AS id, p.name AS product, p.category AS category,
       round(p.pagerank, 3) AS pagerank,
       p.community_id AS cluster,
       round(p.realized_profit, 2) AS realized_profit,
       p.quadrant AS recommendation
ORDER BY p.pagerank DESC
LIMIT 15;

// 6. TABLE FOR REPORT: Category-Level Cross-Purchase Matrix (Stronger than noisy SKU pairs!)
MATCH (c1:Category)<-[:IN_CATEGORY]-(p1:Product)-[r:CO_PURCHASED_WITH]-(p2:Product)-[:IN_CATEGORY]->(c2:Category)
WHERE c1.name <= c2.name
RETURN c1.name AS category_a, c2.name AS category_b,
       count(r) AS top_bundle_links,
       sum(r.orders) AS total_copurchase_orders,
       round(avg(r.lift), 2) AS avg_lift
ORDER BY total_copurchase_orders DESC
LIMIT 15;

// 7. Top Bundle Anchor -> Expand Hub Network
MATCH (anchor:Product)-[r:CO_PURCHASED_WITH]-(star:Product)
WHERE anchor.quadrant STARTS WITH '2. Keep as Bundle Anchor'
  AND star.quadrant STARTS WITH '1. Expand'
  AND r.orders >= 6
RETURN anchor, r, star
ORDER BY r.orders DESC, r.lift DESC
LIMIT 25;