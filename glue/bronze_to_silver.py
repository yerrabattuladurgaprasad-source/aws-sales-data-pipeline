import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql.functions import col, to_date

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

df = spark.read.json("s3://your-bronze-bucket/raw/sales/")

clean_df = df.dropDuplicates(["order_id"]) \
    .filter(col("total_amount") > 0) \
    .withColumn("order_date", to_date(col("order_date")))

clean_df.write.mode("overwrite").parquet("s3://your-silver-bucket/sales/")
