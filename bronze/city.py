from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp, md5, concat_ws, sha2

source_path='s3://amzn-transport-project/data-store/city'

@dp.materialized_view(
    name='transportation.bronze.city',
    comment='City Raw Data Processing',
    table_properties={
        'quality':'bronze',
        'layer':'bronze',
        'source_format':'csv',
        'delta.enableChangeDataFeed':'true',
        'delta.autoOptimize.optimizeWrite':'true',
        'delta.autoOptimize.autoCompact':'true'
    }
)
def city_bronze():
    df = spark.read.format('csv').options(header=True,inferSchema=True,mode='PERMISSIVE',mergeSchema=True, columnNameOfCorruptRecord='_corrupt_record').load(source_path)
    
    df= df.withColumn('file_name', col('_metadata.file_path')).withColumn('ingest_datetime',current_timestamp())

    return df



