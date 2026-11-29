"""Read-only snapshot of all 15 Iceberg tables and their schemas for handover."""
import csv
import json
import os
from pathlib import Path
from pyspark.sql import SparkSession

OUT=Path(os.environ.get('DS8003_OUTPUT_DIR','/opt/spark/data/project'))
OUT.mkdir(parents=True,exist_ok=True)
expected={
 'local.ecomm.customer':25000,
 'local.ecomm.sales':138116,
 'local.ecomm.orders':397569,
 'local.ecomm.products':1175,
 'local.silver.customer':25000,
 'local.silver.sales':138116,
 'local.silver.orders':397569,
 'local.silver.products':1175,
 'local.gold.product_performance':1175,
 'local.gold.customer_value':24911,
 'local.gold.product_customer_segment':4700,
 'local.gold.delivery_performance':238294,
 'local.gold.supplier_stats':1175,
 'local.gold.product_pairs':369814,
 'local.gold.marketing_channel_performance':45151}

spark=SparkSession.builder.appName('DS8003_Team_Inventory').getOrCreate()

try:
    inventory=[]; schemas={}; missing=[]
    for name,n_expected in expected.items():
        if not spark.catalog.tableExists(name):
            missing.append(name)
            inventory.append([name,n_expected,'MISSING','MISSING'])
            continue
        df=spark.table(name)
        n=df.count()
        status='MATCH' if n==n_expected else 'INVESTIGATE'
        schemas[name]=[{'name':f.name,'type':f.dataType.simpleString(),
                         'nullable':f.nullable} for f in df.schema.fields]
        inventory.append([name,n_expected,n,status])
        print(f'[INVENTORY] {name}: {n:,}, {status}',flush=True)
    with (OUT/'iceberg_table_inventory.csv').open('w',newline='',encoding='utf8') as f:
        w=csv.writer(f); w.writerow(['table','reference_rows','actual_rows','status']);w.writerows(inventory)
    (OUT/'iceberg_schemas.json').write_text(json.dumps(schemas,indent=2),encoding='utf8')
    if missing: raise RuntimeError('Missing table(s): '+', '.join(missing))
    if any(r[3]!='MATCH' for r in inventory):
        raise RuntimeError('One or more row counts differ from expected. Review inventory CSV.')
    print('INVENTORY COMPLETE: all 15 tables present with expected row counts.',flush=True)
finally:
    spark.stop()
