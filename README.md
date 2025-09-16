Real-Time Weather Data Ingestion & ETL Pipeline on AWS
📌 Overview

This project demonstrates how to build a serverless real-time ETL pipeline on AWS using only managed services.
The pipeline ingests live weather data from a public REST API, transforms and cleans the records, and stores them in Amazon S3 in a partitioned structure for querying and analytics with AWS Glue and Amazon Athena.

The solution applies best practices for orchestration, monitoring, and cost-awareness by leveraging AWS Step Functions, EventBridge, and CloudWatch.

🏗️ Architecture

Data Flow:

Data Source → Weather API (JSON over REST)

Ingestion → Lambda producer pushes data into Kinesis Data Stream

Transformation → Lambda consumer flattens & enriches JSON, writes to S3

Storage → Partitioned S3 bucket (year, month, day, hour)

Metadata → AWS Glue crawler detects schema

Query → Athena runs SQL queries on curated S3 data

Orchestration → Step Functions & EventBridge automate ingestion

Monitoring → CloudWatch Logs + Alarms, SNS for alerts

🗂️ Folder Structure
aws-weather-rt/
├── lambda/                       # Lambda function source code
│   ├── producer_lambda.py        # Fetch weather data → send to Kinesis
│   ├── etl_lambda.py             # Consume Kinesis → transform → write S3
│
├── crawler-targets.json          # Glue crawler S3 target config
├── glue-trust-policy.json        # IAM trust policy for Glue
├── etl-inline-policy.json        # Inline IAM policy for ETL Lambda
├── weather-workflow.json         # Step Functions workflow definition
└── README.md                     # Project documentation

⚙️ Tech Stack

AWS Services:

Amazon Kinesis Data Streams

AWS Lambda (Python 3.9)

Amazon S3

AWS Glue (Crawler + Data Catalog)

Amazon Athena

AWS Step Functions

Amazon EventBridge

Amazon CloudWatch Logs + Alarms

Amazon SNS

Language & Tools:

Python 3.9 (Boto3 SDK)

AWS CLI

Git + GitHub for version control

🚀 Setup Instructions
1. Prerequisites

AWS account (with free tier enabled)

AWS CLI installed & configured (aws configure)

Python 3.9 installed

GitHub repo cloned locally

2. Environment Setup
cd aws-weather-rt


Create an S3 bucket:

aws s3 mb s3://your-bucket-name


Store API key in Parameter Store:

aws ssm put-parameter --name /weather/api_key --type SecureString --value "<YOUR_API_KEY>"

3. Deploy Producer Lambda

Create IAM role with trust policy for Lambda.

Attach policies for CloudWatch + Kinesis.

Zip and deploy producer_lambda.py.

4. Create Kinesis Stream
aws kinesis create-stream --stream-name weather-stream --shard-count 1

5. Deploy ETL Lambda

Create IAM role with Kinesis read + S3 write permissions.

Zip and deploy etl_lambda.py.

Create event source mapping between Kinesis and ETL Lambda.

6. Validate Flow

Invoke producer Lambda:

aws lambda invoke --function-name weather-producer response.json


Check that ETL Lambda writes partitioned JSON to S3.

7. Set up Glue & Athena

Create Glue database + crawler.

Crawl S3 curated folder.

Run Athena queries:

SELECT city, temp_c, humidity, event_ts
FROM weather_db.curated
ORDER BY event_ts DESC
LIMIT 10;

8. Orchestration

Define a Step Function to invoke the producer Lambda.

Use EventBridge to schedule it every 15 minutes (optional).

9. Monitoring & Alerts

Enable CloudWatch Logs for Lambdas & Step Functions.

Create CloudWatch Alarms for failures.

Subscribe SNS to send email alerts.

📊 Example Queries in Athena

Average Daily Temperature:

SELECT city,
       date(from_unixtime(event_ts)) AS day,
       ROUND(AVG(temp_c), 2) AS avg_temp
FROM weather_db.curated
GROUP BY city, date(from_unixtime(event_ts))
ORDER BY day DESC;


Humidity Trends:

SELECT city,
       date(from_unixtime(event_ts)) AS day,
       AVG(humidity) AS avg_humidity
FROM weather_db.curated
GROUP BY city, date(from_unixtime(event_ts))
ORDER BY day DESC;

🧹 Cleanup (to avoid charges)
aws stepfunctions delete-state-machine --state-machine-arn <state-machine-arn>
aws lambda delete-function --function-name weather-producer
aws lambda delete-function --function-name weather-etl
aws glue delete-crawler --name weather_crawler
aws glue delete-database --name weather_db
aws iam delete-role --role-name weather-etl-role
aws iam delete-role --role-name weather-producer-role
aws iam delete-role --role-name glue-service-role
aws s3 rb s3://your-bucket-name --force