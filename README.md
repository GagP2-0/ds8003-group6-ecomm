# Pull the repository to your local, example if using windows pull it to C:\\users\{your username}\ds8003-group6-ecomm folder

# Open Powershell and change directory to C:\\users\{your username}\ds8003-group6-ecomm

# Start the new Spark Master + Spark Worker + Neo4j stack 
(You might need to delete older spark-master, spark-worker, or neo4j container left over from Labs 6–8, remove them first with docker rm -f spark-master spark-worker neo4j)

docker compose up -d

# Stage 1: Load 4 Bronze tables into local.ecomm
docker exec -it spark-master /opt/spark/bin/spark-sql -f /opt/spark/apps/create_tables.sql

# Stage 2: Verify Bronze row counts AND mandatory 16,886 late-delivery validation
docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark/apps/01_source_tables.py

# Stage 3: Build & validate 4 Silver tables in local.silver
docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark/apps/02_build_silver.py --overwrite

# Stage 4: Build & validate 7 Gold tables in local.gold
docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark/apps/03_build_gold.py --overwrite

# Stage 5: Run read-only 15-table inventory & schema snapshot
docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark/apps/04_inventory.py

# Insights
# Product - execute python file for insights and to generate csv's for new4j
docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark/apps/insights/01_products_insights.py
# Copy Spark part-files to clean filenames inside .\outputs\ (mounted to /var/lib/neo4j/import)
Copy-Item ".\outputs\products_insight\neo4j_product_nodes\part-*.csv" ".\outputs\neo4j_products.csv" -Force
Copy-Item ".\outputs\products_insight\neo4j_copurchase_edges\part-*.csv" ".\outputs\neo4j_bundles.csv" -Force
# open http://localhost:7474 (Username: neo4j, Password: #########), and run each block in apps\insights\02_products_neo4j.cypher in order


