from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql.functions import sum as _sum, avg, count

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

df = spark.read.parquet("s3://your-silver-bucket/sales/")

gold_df = df.groupBy("city", "order_date").agg(
    _sum("total_amount").alias("total_sales"),
    avg("total_amount").alias("avg_order_value"),
    count("order_id").alias("total_orders")
)

gold_df.write.mode("overwrite").parquet("s3://your-gold-bucket/sales/")
