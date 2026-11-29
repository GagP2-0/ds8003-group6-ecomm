"""Verify tables loaded against source files.
Usage: spark-submit 01_source_tables.py
"""
import csv, os, sys, json
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import col
dpath='/opt/spark/data/e-commerce_archive/'
dirfiles=os.listdir(dpath)
#EXPECTED = {'customer':25000,'sales':138116,'orders':397569,'products':1175}
FILES = {'customer':'customer_master.csv',
         'sales':'ecommerce_sales_customer_analytics_150k.csv',
         'orders':'order_items.csv','products':'product_catalog.csv'}
PARTITIONS = {'customer':'customer_country','sales':'days(order_date)',
              'orders':'product_id','products':'product_id'}
INTS = {'customer':['customer_age'],
        'sales':['customer_age','loyalty_points_earned','loyalty_points_redeemed',
                 'quantity','customer_order_count'],
        'orders':['quantity'],'products':[]}
DOUBLES = {
 'customer':['customer_acquisition_cost'],
 'sales':['delivery_days','estimated_delivery_days','customer_rating','gross_sales',
          'discount_amount','tax_amount','shipping_cost','net_sales','product_cost',
          'profit','profit_margin_percentage','customer_lifetime_value'],
 'orders':['unit_price','discount_percentage','discount_amount','gross_sales',
           'tax_amount','shipping_cost','net_sales','product_cost','profit'],
 'products':['unit_price','product_cost','product_rating']}
REQUIRED = {
 'customer':['customer_id','customer_segment','customer_country'],
 'sales':['order_id','order_date','customer_id','currency','quantity','net_sales','profit',
          'customer_order_count','is_repeat_customer','delivery_days',
          'estimated_delivery_days','order_status','return_status','customer_rating',
          'customer_segment','sales_channel','marketing_channel'],
 'orders':['order_id','product_id','quantity','net_sales','profit','product_cost'],
 'products':['product_id','product_name','supplier','product_category','product_subcategory']}

spark = SparkSession.builder.appName('DS8003_Team_Source').getOrCreate()
spark.sql('use local.ecomm')
#check source file counts vs table counts
lines=[]
for name in FILES:
    table='local.ecomm.'+name
    exists=spark.catalog.tableExists(table)
    if not exists:
        raise RuntimeError(f'{table} missing in this catalog. Try loading again.')
    df=spark.table(table)
    tc=df.count()
    with open(dpath+FILES[name],'r') as f: #check row count from raw CSV
        fc=sum(1 for row in csv.reader(f)) -1 #ignore header
    f.close()
    if tc==fc:
        rmatch=True
    else:
        rmatch=False
    missing=sorted(set(REQUIRED[name])-set(df.columns))
    if missing:raise RuntimeError(f'{table} missing expected columns {missing}')
    status='MATCH' if tc==fc else 'INVESTIGATE'
    lines.append({'stored table':table, 'source file':name, 'table count':tc, 'status':status})
    print(f'{table}: {tc:}, {status}')

for line in lines:
    if line['status']!='MATCH':
        raise RuntimeError(f'{table}: expected {fc} rows but has {tc}')


# Mandatory delivery-duration validation: a matching table row count alone is insufficient.
sales=spark.table('local.ecomm.sales')
completed=F.col('order_status') == 'Completed'
durations=F.col('delivery_days').isNotNull() & F.col('estimated_delivery_days').isNotNull()
quality=sales.agg(
    F.count('*').alias('total_orders'),
    F.sum(F.when(completed,1).otherwise(0)).alias('completed_orders'),
    F.sum(F.when(completed & durations,1).otherwise(0)).alias('completed_with_durations'),
    F.sum(F.when(completed & durations &
                 (F.col('delivery_days')>F.col('estimated_delivery_days')),1)
          .otherwise(0)).alias('late_completed_orders'),
).first().asDict()
quality={k:int(v or 0) for k,v in quality.items()}
expected_delivery={
    'total_orders':138116,
    'completed_orders':113559,
    'completed_with_durations':113559,
    'late_completed_orders':16886,
}
if quality != expected_delivery:
    raise RuntimeError('DELIVERY VALIDATION FAILED: '+str(quality)+
                       '; expected '+str(expected_delivery))
print('[DELIVERY VALIDATION] '+json.dumps(quality)+' MATCH',flush=True)

with open(dpath+'source_inventory.json', 'w', encoding='utf8') as f:
    json.dump(lines,f)
    f.close()

spark.stop()
