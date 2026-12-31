import sysa
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, count, sum, avg, round

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
spark_context = SparkContext()
glue_context = GlueContext(spark_context)
spark_session = glue_context.spark_session
glue_job = Job(glue_context)
glue_job.init(args["JOB_NAME"], args)

silver_orders_path = "s3://retail-datalake-246152664735-ap-southeast-2-an/silver/orders/"
gold_city_sales_path = "s3://retail-datalake-246152664735-ap-southeast-2-an/gold/city_sales/"

silver_orders = spark_session.read.parquet(silver_orders_path)

city_sales = silver_orders.groupBy("city").agg(
    count("order_id").alias("total_orders"),
    round(sum("total_amount"), 2).cast("double").alias("total_sales"),
    round(avg("total_amount"), 2).cast("double").alias("avg_order_value")
).orderBy(col("total_sales").desc())

city_sales.show()

city_sales.write.mode("overwrite").parquet(gold_city_sales_path)
spark_session.sql("CREATE DATABASE IF NOT EXISTS sales_db")
spark_session.sql("""
CREATE EXTERNAL TABLE IF NOT EXISTS sales_db.city_sales (
    city STRING,
    total_orders BIGINT,
    total_sales DOUBLE,
    avg_order_value DOUBLE
)
STORED AS PARQUET
LOCATION 's3://retail-datalake-246152664735-ap-southeast-2-an/gold/city_sales/'
""")

print(f"Gold cities: {city_sales.count()}")

glue_job.commit()