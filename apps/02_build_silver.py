"""Build and validate four Silver Iceberg tables from ecomm tables.
Use --overwrite only when intentionally replacing silver tables.
"""
import csv, os, sys, json, argparse
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import col
dpath='/opt/spark/data/e-commerce_archive'
dirfiles=os.listdir(dpath)

parser=argparse.ArgumentParser()
parser.add_argument('--overwrite',action='store_true')
args=parser.parse_args()
NAMESPACE='local.silver'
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
spark.sql('CREATE NAMESPACE IF NOT EXISTS '+NAMESPACE)
#check if tables exist:
existing=[f'{NAMESPACE}.{n}' for n in NAMES if spark.catalog.tableExists(f'{NAMESPACE}.{n}')]
if existing and not args.overwrite:
    raise RuntimeError('Silver table(s) already exist; overwrite not enabled: '+', '.join(existing))
c=spark.table('local.ecomm.customer')
s=spark.table('local.ecomm.sales')
o=spark.table('local.ecomm.orders')
p=spark.table('local.ecomm.products')
#check the key counts:
if s.select('order_id').distinct().count()!=s.count():
    raise RuntimeError('Source sales has duplicate order_id values')

if c.select('customer_id').distinct().count()!=c.count():
    raise RuntimeError('Source customer has duplicate customer_id values')

if p.select('product_id').distinct().count()!=p.count():
    raise RuntimeError('Source products has duplicate product_id values')

sums=(o.groupBy('order_id').agg(
    F.sum('quantity').alias('item_quantity_total'),
    F.sum('net_sales').alias('item_net_sales_total'),
    F.sum('profit').alias('item_profit_total'),
    F.countDistinct('product_id').alias('distinct_products')))
order_counts=(s.groupBy('customer_id').agg(F.countDistinct('order_id').alias('observed_order_count')))
#create flags for mismatches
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
frames={'customer':c,'sales':silver_sales,'orders':o,'products':p}
for n,df in frames.items():
    writer=df.writeTo(f'{NAMESPACE}.{n}').using('iceberg')
    writer.createOrReplace()# if args.overwrite else writer.create() #only overwrite if flag enabled
    got=spark.table(f'{NAMESPACE}.{n}').count()
    if got!=EXPECTED[n]:
        raise RuntimeError(f'{NAMESPACE}.{n} has {got} rows; expected {EXPECTED[n]}')
    print(f'[SILVER] {NAMESPACE}.{n}: {got:,}')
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

with open(dpath+'/silver_validation.csv', 'w', encoding='utf8') as f:
    w=csv.writer(f)
    w.writerow(['check','prior_independent_reference','observed','status'])
    for k,ref in BASELINE.items():
        w.writerow([k,ref,metrics[k],'MATCH' if ref==metrics[k] else 'INVESTIGATE'])
    f.close()

with open(dpath+'/silver_validation.json', 'w', encoding='utf-8') as f:
    f.write(json.dumps(metrics))
    f.close()
print('Silver table validation:\n'+json.dumps(metrics))

spark.sql('use local.silver')
print(spark.sql('show tables').show())

spark.stop()
