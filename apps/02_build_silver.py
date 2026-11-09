"""Build and validate four Silver Iceberg tables from Spencer-named ecomm tables.

Use --overwrite-derived only when intentionally replacing your own Silver tables.
"""
import argparse
import csv
import json
import os
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

parser=argparse.ArgumentParser()
parser.add_argument('--overwrite-derived',action='store_true')
args=parser.parse_args()
OUT=Path(os.getenv('DS8003_OUTPUT_DIR','/opt/spark/group_outputs'))
OUT.mkdir(parents=True,exist_ok=True)
NAMESPACE='lakehouse.silver_v2'
NAMES=['customer','sales','orders','products']
EXPECTED={'customer':25000,'sales':138116,'orders':397569,'products':1175}
BASELINE={
  'quantity_mismatch_orders':11226,
  'sales_mismatch_orders':11226,
  'profit_mismatch_orders':11226,
  'order_count_mismatch_rows':52278,
  'repeat_mismatch_rows':190,
  'count_issue_customers':9424,
  'repeat_issue_customers':190,
  'overlap_customers':190,
  'purchasing_customers':24911}

spark=SparkSession.builder.appName('DS8003_Team_Silver').getOrCreate()
spark.sparkContext.setLogLevel('ERROR')
try:
    spark.sql('CREATE NAMESPACE IF NOT EXISTS '+NAMESPACE)
    existing=[f'{NAMESPACE}.{n}' for n in NAMES if spark.catalog.tableExists(f'{NAMESPACE}.{n}')]
    if existing and not args.overwrite_derived:
        raise RuntimeError('Silver table(s) already exist; refusing to overwrite: '+', '.join(existing))
    c=spark.table('lakehouse.ecomm.customer')
    s=spark.table('lakehouse.ecomm.sales')
    i=spark.table('lakehouse.ecomm.orders')
    p=spark.table('lakehouse.ecomm.products')
    if s.select('order_id').distinct().count()!=s.count():
        raise RuntimeError('Source sales has duplicate order_id values; stop and review grain')
    if c.select('customer_id').distinct().count()!=c.count():
        raise RuntimeError('Source customer has duplicate customer_id values')
    if p.select('product_id').distinct().count()!=p.count():
        raise RuntimeError('Source products has duplicate product_id values')
    sums=(i.groupBy('order_id').agg(
        F.sum('quantity').alias('item_quantity_total'),
        F.sum('net_sales').alias('item_net_sales_total'),
        F.sum('profit').alias('item_profit_total'),
        F.countDistinct('product_id').alias('distinct_products')))
    order_counts=(s.groupBy('customer_id').agg(F.countDistinct('order_id').alias('observed_order_count')))
    silver_sales=(s.join(sums,'order_id','left')
        .join(order_counts,'customer_id','left')
        .withColumn('quantity_mismatch_flag',F.coalesce(F.col('quantity')!=F.col('item_quantity_total'),F.lit(True)))
        .withColumn('net_sales_mismatch_flag',F.coalesce(F.abs(F.col('net_sales')-F.col('item_net_sales_total'))>F.lit(.01),F.lit(True)))
        .withColumn('profit_mismatch_flag',F.coalesce(F.abs(F.col('profit')-F.col('item_profit_total'))>F.lit(.01),F.lit(True)))
        .withColumn('order_count_mismatch_flag',F.coalesce(F.col('customer_order_count')!=F.col('observed_order_count'),F.lit(True)))
        .withColumn('repeat_customer_flag',F.col('observed_order_count')>1)
        .withColumn('source_repeat_flag',F.when(F.lower(F.trim(F.col('is_repeat_customer'))).isin('true','1','yes'),True)
             .when(F.lower(F.trim(F.col('is_repeat_customer'))).isin('false','0','no'),False))
        .withColumn('repeat_mismatch_flag',F.coalesce(F.col('source_repeat_flag')!=F.col('repeat_customer_flag'),F.lit(True)))
        .withColumn('delivery_delay_days',F.when(F.col('order_status')=='Completed',
            F.col('delivery_days')-F.col('estimated_delivery_days')))
        .withColumn('late_delivery_flag',F.when((F.col('order_status')=='Completed') &
            F.col('delivery_days').isNotNull() & F.col('estimated_delivery_days').isNotNull(),
            F.col('delivery_days')>F.col('estimated_delivery_days')))
    )
    frames={'customer':c,'sales':silver_sales,'orders':i,'products':p}
    for n,df in frames.items():
        writer=df.writeTo(f'{NAMESPACE}.{n}').using('iceberg').tableProperty('format-version','2')
        writer.createOrReplace() if args.overwrite_derived else writer.create()
        got=spark.table(f'{NAMESPACE}.{n}').count()
        if got!=EXPECTED[n]:
            raise RuntimeError(f'{NAMESPACE}.{n} has {got} rows; expected {EXPECTED[n]}')
        print(f'[SILVER] {NAMESPACE}.{n}: {got:,}',flush=True)
    ss=spark.table(f'{NAMESPACE}.sales')
    checks=ss.agg(
        F.sum(F.col('quantity_mismatch_flag').cast('int')).alias('quantity_mismatch_orders'),
        F.sum(F.col('net_sales_mismatch_flag').cast('int')).alias('sales_mismatch_orders'),
        F.sum(F.col('profit_mismatch_flag').cast('int')).alias('profit_mismatch_orders'),
        F.sum(F.col('order_count_mismatch_flag').cast('int')).alias('order_count_mismatch_rows'),
        F.sum(F.col('repeat_mismatch_flag').cast('int')).alias('repeat_mismatch_rows'))
    metrics={k:int(v) for k,v in checks.first().asDict().items()}
    flag=(ss.groupBy('customer_id').agg(
        F.max(F.col('order_count_mismatch_flag').cast('int')).alias('count_issue'),
        F.max(F.col('repeat_mismatch_flag').cast('int')).alias('repeat_issue')))
    other=flag.agg(
        F.sum('count_issue').alias('count_issue_customers'),
        F.sum('repeat_issue').alias('repeat_issue_customers'),
        F.sum(F.col('count_issue')*F.col('repeat_issue')).alias('overlap_customers'),
        F.count('*').alias('purchasing_customers')).first().asDict()
    metrics.update({k:int(v) for k,v in other.items()})
    with (OUT/'silver_validation.csv').open('w',newline='',encoding='utf8') as f:
        w=csv.writer(f)
        w.writerow(['check','prior_independent_reference','observed','status'])
        for k,ref in BASELINE.items():
            w.writerow([k,ref,metrics[k],'MATCH' if ref==metrics[k] else 'INVESTIGATE'])
    (OUT/'silver_validation.json').write_text(json.dumps(metrics,indent=2),encoding='utf8')
    print('[SILVER VALIDATION] '+json.dumps(metrics),flush=True)
    for n in NAMES:
        target=f'file://{OUT}/silver_v2_exports/{n}'
        spark.table(f'{NAMESPACE}.{n}').coalesce(1).write.mode('overwrite').option('header','true').csv(target)
        print(f'[CSV EXPORT] {n} -> {target}',flush=True)
    print('SILVER COMPLETE. Original source fields retained; discrepancies are differences, not proven errors.',flush=True)
finally:
    spark.stop()
