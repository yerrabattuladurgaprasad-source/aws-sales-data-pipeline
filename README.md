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

## Dashboard
City-wise total sales and average order value charts created in Excel.
- [Excel Dashboard](sales-dashboard.xlsx) - City-wise total sales analysis

## Alert
When the Glue job succeeds, an SNS email notification is sent automatically.
