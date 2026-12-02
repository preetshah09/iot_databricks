# Databricks notebook source
# MAGIC %md
# MAGIC # Industrial telemetry: incremental file streaming and anomaly detection
# MAGIC Set a writable Unity Catalog catalog and schema. Upload the generated JSON files to the input directory. Use AvailableNow on serverless compute; this is triggered streaming, not a continuously running production service.
# COMMAND ----------
from pyspark.sql import functions as F, types as T
import re
for key, default in [('catalog','workspace'),('schema','iot_portfolio')]:
    dbutils.widgets.text(key,default)
cat=dbutils.widgets.get('catalog'); sch=dbutils.widgets.get('schema')
assert all(re.fullmatch('[A-Za-z_][A-Za-z0-9_]*',x) for x in (cat,sch))
ns=f'{cat}.{sch}'
spark.sql(f'CREATE SCHEMA IF NOT EXISTS {ns}')
spark.sql(f'CREATE VOLUME IF NOT EXISTS {ns}.telemetry_files')
root=f'/Volumes/{cat}/{sch}/telemetry_files'
dbutils.fs.mkdirs(root+'/input')
print('Upload batch JSON files to',root+'/input')
# COMMAND ----------
# Stop after the previous cell for the first upload; then run this cell onward.
schema=T.StructType([T.StructField('event_id',T.StringType()),T.StructField('device_id',T.StringType()),T.StructField('event_time',T.StringType()),T.StructField('temperature',T.DoubleType()),T.StructField('vibration',T.DoubleType()),T.StructField('pressure',T.DoubleType()),T.StructField('batch_id',T.IntegerType())])
source=(spark.readStream.format('cloudFiles').option('cloudFiles.format','json').option('cloudFiles.schemaLocation',root+'/schema').schema(schema).load(root+'/input').withColumn('ingest_time',F.current_timestamp()))
query=(source.writeStream.format('delta').option('checkpointLocation',root+'/checkpoint').trigger(availableNow=True).toTable(ns+'.bronze_telemetry'))
query.awaitTermination()
# COMMAND ----------
# Rebuild derived tables from immutable bronze for a reproducible small-scale demo.
raw=spark.table(ns+'.bronze_telemetry').withColumn('event_ts',F.to_timestamp('event_time'))
valid=F.coalesce(F.col('event_id').isNotNull() & F.col('device_id').isNotNull() & F.col('event_ts').isNotNull() & F.col('temperature').between(-40,150) & F.col('vibration').between(0,30) & F.col('pressure').between(0,200),F.lit(False))
(raw.filter(~valid).withColumn('reason',F.lit('INVALID_OR_MISSING_READING')).write.mode('overwrite').format('delta').saveAsTable(ns+'.quarantine'))
clean=raw.filter(valid).dropDuplicates(['event_id']).withColumn('severity',F.when((F.col('temperature')>=90)&(F.col('vibration')>=7),'Critical').when((F.col('temperature')>=85)|(F.col('vibration')>=5),'Warning').otherwise('Normal'))
clean.write.mode('overwrite').format('delta').saveAsTable(ns+'.silver_telemetry')
# COMMAND ----------
silver=spark.table(ns+'.silver_telemetry')
(silver.groupBy('device_id',F.window('event_ts','5 minutes').alias('event_window')).agg(F.count('*').alias('readings'),F.avg('temperature').alias('avg_temperature'),F.max('vibration').alias('peak_vibration'),F.sum(F.when(F.col('severity')!='Normal',1).otherwise(0)).alias('alerts')).select('device_id',F.col('event_window.start').alias('window_start'),F.col('event_window.end').alias('window_end'),'readings','avg_temperature','peak_vibration','alerts').write.mode('overwrite').format('delta').saveAsTable(ns+'.gold_device_windows'))
silver.filter(F.col('severity')!='Normal').write.mode('overwrite').format('delta').saveAsTable(ns+'.gold_alerts')
# COMMAND ----------
raw_n=raw.count(); valid_n=silver.count(); bad_n=spark.table(ns+'.quarantine').count(); dup_n=raw_n-valid_n-bad_n
assert valid_n==silver.select('event_id').distinct().count()
print(dict(raw=raw_n,valid=valid_n,duplicates=dup_n,rejected=bad_n))
# Run this after all six files have been uploaded and processed.
if raw_n==7500: assert (valid_n,dup_n,bad_n)==(7200,180,120)
display(spark.table(ns+'.gold_alerts').orderBy('event_ts',ascending=False))
