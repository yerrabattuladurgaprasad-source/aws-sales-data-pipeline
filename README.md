# AWS Sales Data Pipeline

End-to-end sales data pipeline built on AWS.

## Architecture
CSV / MySQL → S3 Bronze → Glue ETL → S3 Silver → Glue ETL → S3 Gold → Athena → Excel Dashboard
![Architecture](architecture%20of%20sales.jpeg)

## AWS Services Used
- Amazon S3 (Bronze, Silver, Gold layers)
- AWS Glue (ETL jobs and Data Catalog)
- Amazon Athena (SQL queries)
- Amazon SNS (email alert on Glue job success)
- AWS IAM
- AWS Lambda (triggers glue workflow)

## Dashboard
City-wise total sales and average order value charts created in Excel.
![Dashboard](Dashboard.png.png)


## Alert
When the Glue job succeeds, an SNS email notification is sent automatically.

## How The Pipeline Works

1. Daily sales CSV file is uploaded to the S3 Bronze bucket.
2. S3 event triggers the Lambda function.
3. Lambda validates the file and starts Glue Job 1.
4. Glue Job 1 cleans the data and stores it in S3 Silver in Parquet format.
5. Glue Job 2 creates city-wise aggregated data and stores it in S3 Gold.
6. Glue Data Catalog stores the table schema.
7. Athena is used to query the Gold data using SQL.
8. Query results are connected to Excel to build the dashboard.
9. EventBridge detects Glue job success and SNS sends an email alert.

## Project Structure

- `lambda_function.py` - Lambda function code
- `glue_jobs/` - Glue ETL job scripts
- `queries/` - Athena SQL queries
- `architecture of sales.jpeg` - Architecture diagram
- `Dashboard.png.png` - Excel dashboard screenshot
