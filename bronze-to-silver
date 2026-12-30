import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, trim, lower, when, initcap, row_number
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
spark_context = SparkContext()
glue_context = GlueContext(spark_context)
spark_session = glue_context.spark_session
glue_job = Job(glue_context)
glue_job.init(args["JOB_NAME"], args)

bronze_orders_path = "s3://retail-datalake-246152664735-ap-southeast-2-an/bronze/orders/retail_orders_1000.csv"
silver_orders_path = "s3://retail-datalake-246152664735-ap-southeast-2-an/silver/orders/"
quarantine_orders_path = "s3://retail-datalake-246152664735-ap-southeast-2-an/quarantine/orders/"
duplicate_orders_path = "s3://retail-datalake-246152664735-ap-southeast-2-an/quarantine/duplicates/"

raw_orders = spark_session.read.option("header", "true").option("inferSchema", "true").csv(bronze_orders_path)

window = Window.partitionBy("order_id").orderBy("order_id")
ranked_orders = raw_orders.withColumn("row_num", row_number().over(window))

duplicate_orders = ranked_orders.filter(col("row_num") > 1).drop("row_num")
cleaned_orders = ranked_orders.filter(col("row_num") == 1).drop("row_num")

cleaned_orders = cleaned_orders.withColumn("city", initcap(trim(col("city"))))
cleaned_orders = cleaned_orders.withColumn(
    "city",
    when(lower(col("city")) == "hyd", "Hyderabad").otherwise(col("city"))
)

valid_orders = cleaned_orders.filter(
    col("customer_name").isNotNull() & (col("quantity") > 0) & (col("unit_price") > 0)
)
invalid_orders = cleaned_orders.filter(
    col("customer_name").isNull() | (col("quantity") <= 0) | (col("unit_price") <= 0)
)

valid_orders = valid_orders.withColumn("total_amount", col("quantity") * col("unit_price"))

valid_orders.write.mode("overwrite").parquet(silver_orders_path)
invalid_orders.write.mode("overwrite").parquet(quarantine_orders_path)
duplicate_orders.write.mode("overwrite").parquet(duplicate_orders_path)

print(f"Valid orders: {valid_orders.count()}")
print(f"Invalid orders: {invalid_orders.count()}")
print(f"Duplicate orders: {duplicate_orders.count()}")

glue_job.commit()
