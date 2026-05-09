# 🚀 AWS ETL Pipeline — Amazon Reviews Data Engineering Project

> **Production-ready ETL pipeline** using AWS Step Functions, Glue, Redshift Serverless, S3, SNS, and QuickSight. Orchestrates end-to-end data ingestion, transformation, and visualization of Amazon product reviews data.

---

## 📐 Architecture Diagram

```
                        ┌─────────────────────────────────────────────────────┐
                        │              AWS Step Functions                      │
                        │                (Orchestrator)                        │
                        └──────────┬──────────────────────┬───────────────────┘
                                   │ Job Succeeded         │ Job Failed
                    ┌──────────────▼──────────┐    ┌───────▼────────┐
                    │     AWS Glue             │    │   Amazon SNS   │
                    │  (Python Shell Jobs)     │    │ (Failure Alert)│
                    └──────────────┬──────────┘    └────────────────┘
                                   │
              ┌────────────────────┼────────────────────┐
              │                    │                    │
    ┌─────────▼────────┐  ┌────────▼────────┐  ┌───────▼──────────┐
    │   S3 (Scripts)   │  │ Redshift        │  │  S3 (Output)     │
    │  sql/etl.sql     │  │ Serverless      │  │  Parquet files   │
    │  output/top.sql  │  │ (dev database)  │  │  topreviews_*    │
    └──────────────────┘  └─────────────────┘  └───────┬──────────┘
                                                        │
                                               ┌────────▼──────────┐
                                               │   Amazon Athena   │
                                               │  (etl_reports DB) │
                                               └────────┬──────────┘
                                                        │
                                               ┌────────▼──────────┐
                                               │  AWS QuickSight   │
                                               │   (Dashboard)     │
                                               └────────┬──────────┘
                                                        │
                                               ┌────────▼──────────┐
                                               │    End Users      │
                                               └───────────────────┘
```

---

## 📋 Table of Contents

- [Project Overview](#-project-overview)
- [AWS Services Used](#-aws-services-used)
- [Prerequisites](#-prerequisites)
- [Step 1 — S3 Buckets Setup](#step-1--s3-buckets-setup)
- [Step 2 — Redshift Serverless Setup](#step-2--redshift-serverless-setup)
- [Step 3 — AWS Glue Data Catalog](#step-3--aws-glue-data-catalog)
- [Step 4 — IAM Roles Setup](#step-4--iam-roles-setup)
- [Step 5 — AWS Secrets Manager](#step-5--aws-secrets-manager)
- [Step 6 — Lake Formation Permissions](#step-6--lake-formation-permissions)
- [Step 7 — Glue Python Shell Job](#step-7--glue-python-shell-job)
- [Step 8 — SQL Scripts](#step-8--sql-scripts)
- [Step 9 — SNS Topic](#step-9--sns-topic)
- [Step 10 — Step Functions Pipeline](#step-10--step-functions-pipeline)
- [Step 11 — Athena Setup](#step-11--athena-setup)
- [Step 12 — QuickSight Dashboard](#step-12--quicksight-dashboard)
- [Troubleshooting Guide](#-troubleshooting-guide)
- [Common Errors & Fixes](#-common-errors--fixes)

---

## 🎯 Project Overview

This project builds a **production-grade ETL pipeline** that:

1. Reads raw Amazon product reviews from an **external Glue Data Catalog** table backed by S3
2. Filters and transforms data using **SQL executed on Redshift Serverless**
3. Loads transformed data into a **native Redshift table** (`public.reviews`)
4. Generates aggregated reports and **UNLOADs results to S3 as Parquet**
5. Makes data available for **QuickSight dashboards** via Athena
6. Sends **SNS alerts** on pipeline failure
7. Everything orchestrated by **AWS Step Functions**

---

## 🛠 AWS Services Used

| Service | Purpose |
|---|---|
| **AWS Step Functions** | Pipeline orchestration |
| **AWS Glue** | Python Shell ETL job execution |
| **Amazon Redshift Serverless** | SQL transformation engine |
| **Amazon S3** | Scripts storage + processed data output |
| **AWS Secrets Manager** | Secure credential storage |
| **AWS Lake Formation** | External table access control |
| **Amazon SNS** | Failure notifications |
| **Amazon Athena** | Query Parquet output for QuickSight |
| **AWS QuickSight** | Business intelligence dashboards |
| **AWS IAM** | Role-based access control |

---

## ✅ Prerequisites

- AWS Account with admin or sufficient IAM permissions
- AWS CLI configured (optional but helpful)
- Basic understanding of SQL and Python
- Amazon Reviews dataset available in S3 (or any CSV/Parquet dataset)

---

## Step 1 — S3 Buckets Setup

Create **two S3 buckets**:

### Scripts Bucket
- Name: `etl-scripts-bucket-<your-unique-suffix>`
- Region: `us-east-1`
- Keep all defaults (block public access ON)

Create these folders inside it:
```
etl-scripts-bucket-mua/
├── sql/
│   └── etl.sql          ← upload ETL SQL (Step 8)
└── output/
    └── topreviews.sql   ← upload report SQL (Step 8)
```

### Data Bucket (if you have raw data)
- Name: `redshift-databucket-<your-unique-suffix>`
- Upload your source CSV/Parquet files here

---

## Step 2 — Redshift Serverless Setup

1. Go to **Amazon Redshift → Serverless dashboard**
2. Click **Create workgroup**
3. Configure:
   - Workgroup name: `default-workgroup`
   - Base capacity: `128 RPUs`
   - Namespace name: `etl-namespace`
   - Admin username: `admin`
   - Admin password: `MySecurePass123!` (use your own strong password)
   - Database name: `dev`
4. Click **Create**
5. Wait for status to show **Available** (5-10 minutes)

### Create the target table in Redshift

Open **Query Editor v2** → connect to `default-workgroup` → run:

```sql
CREATE TABLE IF NOT EXISTS public.reviews (
    marketplace       VARCHAR(50),
    customer_id       VARCHAR(50),
    review_id         VARCHAR(50),
    product_id        VARCHAR(50),
    product_parent    VARCHAR(50),
    product_title     VARCHAR(500),
    star_rating       INTEGER,
    helpful_votes     INTEGER,
    total_votes       INTEGER,
    vine              VARCHAR(5),
    verified_purchase VARCHAR(5),
    review_date       DATE,
    year              INTEGER,
    product_category  VARCHAR(100)
);
```

> ⚠️ **Important:** Adjust column names and types to match your actual source data schema.

---

## Step 3 — AWS Glue Data Catalog

### Create Glue Database

1. Go to **AWS Glue → Data Catalog → Databases**
2. Click **Add database**
3. Name: `amzreviews`
4. Click **Create**

### Create Glue Crawler (to auto-discover schema)

1. Go to **Glue → Crawlers → Add crawler**
2. Name: `amzreviews-crawler`
3. Data source: S3 path to your raw data
4. IAM Role: `ETL_Glue_Role` (created in Step 4)
5. Output database: `amzreviews`
6. Run the crawler
7. Verify table `reviews` appears under **Databases → amzreviews → Tables**

### Create External Schema in Redshift

Open **Query Editor v2** and run:

```sql
CREATE EXTERNAL SCHEMA IF NOT EXISTS amzreviews
FROM DATA CATALOG
DATABASE 'amzreviews'
IAM_ROLE 'arn:aws:iam::<YOUR_ACCOUNT_ID>:role/ETL_Redshift_Role'
CREATE EXTERNAL DATABASE IF NOT EXISTS;
```

### Grant permissions

```sql
GRANT USAGE ON SCHEMA amzreviews TO "IAMR:ETL_Glue_Role";
GRANT SELECT ON ALL TABLES IN SCHEMA amzreviews TO "IAMR:ETL_Glue_Role";
GRANT ALL ON SCHEMA public TO "IAMR:ETL_Glue_Role";
GRANT ALL ON ALL TABLES IN SCHEMA public TO "IAMR:ETL_Glue_Role";
GRANT USAGE ON SCHEMA amzreviews TO admin;
GRANT ALL ON SCHEMA public TO admin;
GRANT ALL ON ALL TABLES IN SCHEMA public TO admin;
```

---

## Step 4 — IAM Roles Setup

Create **three IAM roles**:

---

### Role 1: `ETL_Glue_Role`

**Trusted entity:** `glue.amazonaws.com` + `redshift.amazonaws.com` + `redshift-serverless.amazonaws.com`

**Trust policy:**
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Service": [
          "glue.amazonaws.com",
          "redshift.amazonaws.com",
          "redshift-serverless.amazonaws.com"
        ]
      },
      "Action": "sts:AssumeRole"
    }
  ]
}
```

**Attach these managed policies:**
- `AmazonRedshiftDataFullAccess`
- `AmazonS3FullAccess`
- `AWSGlueConsoleFullAccess`
- `SecretsManagerReadWrite`

**Add this inline policy** (name: `RedshiftServerlessAccess`):
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "redshift-serverless:GetCredentials",
        "redshift-serverless:GetWorkgroup",
        "redshift-serverless:GetNamespace",
        "redshift:GetClusterCredentials",
        "redshift:DescribeClusters"
      ],
      "Resource": "*"
    }
  ]
}
```

**Add this inline policy** (name: `LakeFormationAccess`):
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "lakeformation:GetDataAccess",
        "lakeformation:GetPermissions",
        "lakeformation:ListPermissions",
        "glue:GetDatabase",
        "glue:GetDatabases",
        "glue:GetTable",
        "glue:GetTables",
        "glue:GetPartition",
        "glue:GetPartitions"
      ],
      "Resource": "*"
    }
  ]
}
```

---

### Role 2: `ETL_Redshift_Role`

**Trusted entity:** `redshift.amazonaws.com`

**Attach these managed policies:**
- `AmazonS3FullAccess`
- `AWSGlueConsoleFullAccess`

> This role is used by Redshift internally for the `UNLOAD` command to write to S3.

**Attach to Redshift Namespace:**
Go to **Redshift → Namespace configuration → etl-namespace → Security and encryption → Manage IAM roles** → associate `ETL_Redshift_Role` → set as **default**.

---

### Role 3: `ETL_StepFunctions_Role`

**Trusted entity:** `states.amazonaws.com`

**Attach these managed policies:**
- `AmazonSNSFullAccess`
- `AWSGlueConsoleFullAccess`
- `AWSLambdaRole`

---

## Step 5 — AWS Secrets Manager

1. Go to **Secrets Manager → Store a new secret**
2. Secret type: **Other type of secret**
3. Add **only these two** key/value pairs:

| Key | Value |
|---|---|
| `username` | `admin` |
| `password` | `MySecurePass123!` |

> ⚠️ **Critical:** Do NOT add extra keys like `host`, `port`, `dbname`. The Redshift Data API only accepts `username` and `password` — extra keys cause `ParamValidationError`.

4. Secret name: `devsecret`
5. Click **Next → Store**
6. Copy the full **Secret ARN** — you'll need it

---

## Step 6 — Lake Formation Permissions

1. Go to **AWS Lake Formation → Data permissions → Grant**
2. Configure:
   - IAM users and roles: select `ETL_Glue_Role`
   - Database: `amzreviews`
   - Permissions: `Describe` + `Select`
   - Table: `reviews`
   - Table permissions: `Select` + `Describe`
3. Click **Grant**

---

## Step 7 — Glue Python Shell Job

1. Go to **AWS Glue Studio → Jobs → Create job**
2. Select **Python Shell script editor**
3. Select **Create a new script**
4. Job details:
   - Name: `myglue`
   - IAM Role: `ETL_Glue_Role`
   - Type: **Python Shell**
   - Python version: **Python 3.9**
   - Max capacity: `0.0625` DPU
5. Paste this script:

```python
import subprocess
import sys

subprocess.check_call([sys.executable, "-m", "pip", "install",
                       "boto3>=1.26.0", "--quiet"])

import boto3
import time
import traceback


def get_args():
    """Parse arguments from sys.argv without awsglue dependency."""
    args = {}
    argv = sys.argv[1:]
    i = 0
    while i < len(argv):
        if argv[i].startswith('--') and i + 1 < len(argv):
            key = argv[i][2:]
            args[key] = argv[i + 1]
            i += 2
        else:
            i += 1
    return args


def execute_redshift_query(database, workgroup, sql_text):
    """Execute SQL on Redshift Serverless using IAM role authentication."""
    client = boto3.client('redshift-data')
    print(f"Executing on workgroup: {workgroup}, database: {database}")

    response = client.execute_statement(
        Database=database,
        WorkgroupName=workgroup,
        Sql=sql_text.strip()
    )

    query_id = response['Id']
    print(f"Query ID: {query_id}")

    while True:
        desc = client.describe_statement(Id=query_id)
        status = desc['Status']

        if status == 'FINISHED':
            print("Query executed successfully")
            break
        elif status in ['FAILED', 'ABORTED']:
            raise Exception(f"Redshift Query Failed: {desc.get('Error', 'Unknown error')}")

        time.sleep(3)


def main():
    print("=== Glue Job Started ===")
    print(f"boto3 version: {boto3.__version__}")

    args = get_args()
    print(f"Parsed args (keys): {list(args.keys())}")

    expected_params = ['db', 'bucket', 'file', 'workgroup']
    missing = [p for p in expected_params if p not in args]

    if missing:
        print(f"FATAL: Missing parameters: {missing}")
        sys.exit(1)

    db        = args['db']
    bucket    = args['bucket']
    file_key  = args['file']
    workgroup = args['workgroup']

    print(f"S3 Path: s3://{bucket}/{file_key}")
    print(f"Target DB: {db} on workgroup: {workgroup}")

    try:
        s3 = boto3.client('s3')
        response = s3.get_object(Bucket=bucket, Key=file_key)
        sql_content = response['Body'].read().decode('utf-8')

        statements = [s.strip() for s in sql_content.split(';') if s.strip()]
        print(f"Found {len(statements)} SQL statement(s)")

        for i, stmt in enumerate(statements, 1):
            print(f"[{i}/{len(statements)}] Executing: {stmt[:120]}...")
            execute_redshift_query(db, workgroup, stmt)

        print("Pipeline Step Completed Successfully!")

    except Exception as e:
        print("Runtime Error:")
        print(traceback.format_exc())
        raise


if __name__ == "__main__":
    main()
```

6. Click **Save**

---

## Step 8 — SQL Scripts

### `sql/etl.sql` — Upload to `s3://etl-scripts-bucket-<suffix>/sql/etl.sql`

```sql
CREATE TABLE IF NOT EXISTS public.reviews (
    marketplace       VARCHAR(50),
    customer_id       VARCHAR(50),
    review_id         VARCHAR(50),
    product_id        VARCHAR(50),
    product_parent    VARCHAR(50),
    product_title     VARCHAR(500),
    star_rating       INTEGER,
    helpful_votes     INTEGER,
    total_votes       INTEGER,
    vine              VARCHAR(5),
    verified_purchase VARCHAR(5),
    review_date       DATE,
    year              INTEGER,
    product_category  VARCHAR(100)
);

INSERT INTO public.reviews
SELECT marketplace, customer_id, review_id, product_id, product_parent,
       product_title, star_rating, helpful_votes, total_votes,
       vine, verified_purchase, review_date, year, product_category
FROM amzreviews.reviews
LIMIT 1000;
```

> ⚠️ Adjust column list to match your actual Glue catalog table schema.

---

### `output/topreviews.sql` — Upload to `s3://etl-scripts-bucket-<suffix>/output/topreviews.sql`

```sql
UNLOAD ('
SELECT
    marketplace,
    product_category,
    product_id,
    product_title,
    COUNT(*) AS review_count,
    AVG(star_rating) AS avg_star_rating,
    SUM(helpful_votes) AS total_helpful_votes
FROM public.reviews
GROUP BY marketplace, product_category, product_id, product_title
HAVING COUNT(*) > 1
ORDER BY total_helpful_votes DESC, avg_star_rating DESC
')
TO ''s3://etl-scripts-bucket-<YOUR-SUFFIX>/output/topreviews_''
IAM_ROLE ''arn:aws:iam::<YOUR_ACCOUNT_ID>:role/ETL_Redshift_Role''
PARQUET
ALLOWOVERWRITE;
```

---

## Step 9 — SNS Topic

1. Go to **Amazon SNS → Topics → Create topic**
2. Type: **Standard**
3. Name: `alarm-topic`
4. Click **Create topic**
5. Click **Create subscription**:
   - Protocol: **Email**
   - Endpoint: your email address
6. Check your email and **confirm the subscription**
7. Copy the **Topic ARN**

---

## Step 10 — Step Functions Pipeline

1. Go to **Step Functions → State machines → Create state machine**
2. Choose **Write your workflow in code**
3. Paste this definition (replace ARNs with yours):

```json
{
  "Comment": "ETL Pipeline - Execute SQL on Redshift Serverless using AWS Glue",
  "StartAt": "ReadFilterJob",
  "States": {
    "ReadFilterJob": {
      "Type": "Task",
      "Resource": "arn:aws:states:::glue:startJobRun.sync",
      "Parameters": {
        "JobName": "myglue",
        "Arguments": {
          "--JOB_NAME": "myglue",
          "--secret_arn": "arn:aws:secretsmanager:us-east-1:<ACCOUNT_ID>:secret:devsecret-XXXXXX",
          "--db": "dev",
          "--bucket": "etl-scripts-bucket-<YOUR-SUFFIX>",
          "--file": "sql/etl.sql",
          "--workgroup": "default-workgroup",
          "--job-bookmark-option": "job-bookmark-disable"
        }
      },
      "ResultPath": "$.ReadFilterJobResult",
      "Catch": [
        {
          "ErrorEquals": ["States.ALL"],
          "Next": "NotifyFailure"
        }
      ],
      "Next": "WaitBetweenJobs"
    },
    "WaitBetweenJobs": {
      "Type": "Wait",
      "Seconds": 15,
      "Next": "ReportJob"
    },
    "ReportJob": {
      "Type": "Task",
      "Resource": "arn:aws:states:::glue:startJobRun.sync",
      "Parameters": {
        "JobName": "myglue",
        "Arguments": {
          "--JOB_NAME": "myglue",
          "--secret_arn": "arn:aws:secretsmanager:us-east-1:<ACCOUNT_ID>:secret:devsecret-XXXXXX",
          "--db": "dev",
          "--bucket": "etl-scripts-bucket-<YOUR-SUFFIX>",
          "--file": "output/topreviews.sql",
          "--workgroup": "default-workgroup",
          "--job-bookmark-option": "job-bookmark-disable"
        }
      },
      "ResultPath": "$.ReportJobResult",
      "Catch": [
        {
          "ErrorEquals": ["States.ALL"],
          "Next": "NotifyFailure"
        }
      ],
      "End": true
    },
    "NotifyFailure": {
      "Type": "Task",
      "Resource": "arn:aws:states:::sns:publish",
      "Parameters": {
        "TopicArn": "arn:aws:sns:us-east-1:<ACCOUNT_ID>:alarm-topic",
        "Subject": "ETL Step Function Failed",
        "Message.$": "States.Format('Execution: {}\nState failed\nCheck CloudWatch /aws-glue/python-jobs', $$.Execution.Id)"
      },
      "End": true
    }
  }
}
```

4. Name: `stepfunction-etl`
5. IAM Role: `ETL_StepFunctions_Role`
6. Click **Create**

### Run the pipeline

Click **Start execution → Start** — you should see:

```
Start → ReadFilterJob ✅ → WaitBetweenJobs ✅ → ReportJob ✅ → End
```

---

## Step 11 — Athena Setup

1. Go to **Athena → Query Editor**
2. Set S3 output location for results: `s3://etl-scripts-bucket-<suffix>/athena-results/`
3. Run:

```sql
CREATE DATABASE IF NOT EXISTS etl_reports;

CREATE EXTERNAL TABLE IF NOT EXISTS etl_reports.topreviews (
    marketplace          VARCHAR(50),
    product_category     VARCHAR(100),
    product_id           VARCHAR(50),
    product_title        VARCHAR(500),
    review_count         BIGINT,
    avg_star_rating      DOUBLE,
    total_helpful_votes  BIGINT
)
STORED AS PARQUET
LOCATION 's3://etl-scripts-bucket-<YOUR-SUFFIX>/output/';

-- Verify data
SELECT * FROM etl_reports.topreviews LIMIT 10;
```

---

## Step 12 — QuickSight Dashboard

### Sign up
1. Go to **AWS Console → QuickSight → Sign up**
2. Edition: **Enterprise**
3. Account name: `etl-quicksight`
4. Enable **Amazon S3** → select your bucket
5. Enable **Amazon Athena**

### Create Dataset
1. QuickSight → **Datasets → New dataset → Athena**
2. Data source name: `etl-athena`
3. Click **Validate connection** ✅
4. Database: `etl_reports` → Table: `topreviews`
5. Choose **Import to SPICE**
6. Click **Visualize**

### Create Dashboard
Build visuals using:
- **Bar chart** — `product_category` vs `review_count`
- **KPI** — `avg_star_rating`
- **Table** — top products by `total_helpful_votes`

### Set Auto-Refresh
Datasets → `topreviews` → **Schedule refresh** → Daily/Hourly

---

## 🐛 Troubleshooting Guide

### Error: `Command failed with exit code 2`
**Cause:** Glue job type is Spark, not Python Shell, OR `JOB_NAME` argument missing.

**Fix:**
- Verify job type is **Python Shell** in Glue Studio → Job details
- Add `"--JOB_NAME": "myglue"` to Step Function Arguments

---

### Error: `ParamValidationError: Parameter validation failed`
**Cause:** Secret has extra keys beyond `username` and `password`.

**Fix:** Edit secret in Secrets Manager — delete all keys except `username` and `password`.

---

### Error: `Current user is not authenticated with IAM credentials`
**Cause:** Script is using `SecretArn` in `execute_statement` but Redshift requires IAM auth.

**Fix:** Remove `SecretArn` from the `execute_statement` call — use IAM role directly (as in the script above).

---

### Error: `redshift-serverless:GetCredentials not authorized`
**Cause:** `ETL_Glue_Role` missing Redshift Serverless permission.

**Fix:** Add inline policy `RedshiftServerlessAccess` to `ETL_Glue_Role` (see Step 4).

---

### Error: `permission denied for database awsdatacatalog`
**Cause:** Glue job user doesn't have Lake Formation permissions on external catalog.

**Fix:** Grant Lake Formation permissions to `ETL_Glue_Role` (see Step 6).

---

### Error: `permission denied for schema amzreviews`
**Cause:** Redshift internal user `IAMR:ETL_Glue_Role` lacks schema access.

**Fix:** Run in Query Editor v2:
```sql
GRANT USAGE ON SCHEMA amzreviews TO "IAMR:ETL_Glue_Role";
GRANT SELECT ON ALL TABLES IN SCHEMA amzreviews TO "IAMR:ETL_Glue_Role";
GRANT ALL ON SCHEMA public TO "IAMR:ETL_Glue_Role";
GRANT ALL ON ALL TABLES IN SCHEMA public TO "IAMR:ETL_Glue_Role";
```

---

### Error: `lakeformation:GrantPermissions not authorized`
**Cause:** `ETL_Redshift_Role` needs Lake Formation admin privileges.

**Fix:** Add `LakeFormationAccess` inline policy to `ETL_Glue_Role` (see Step 4).

---

### Error: `ConcurrentRunsExceededException`
**Cause:** Both Glue jobs use the same `myglue` job and run too close together.

**Fix:**
- Increase **Maximum concurrency** to `3` in Glue job details
- Add `WaitBetweenJobs` state (15 seconds) in Step Functions between the two jobs

---

### Target table is empty after successful run
**Cause:** `WHERE` clause filter doesn't match actual data values, or column schema mismatch.

**Fix:**
1. Check actual column values: `SELECT * FROM amzreviews.reviews LIMIT 5;`
2. Check year values: `SELECT year, COUNT(*) FROM amzreviews.reviews GROUP BY year;`
3. Remove or fix the `WHERE` filter in `etl.sql`

---

## 📁 Project File Structure

```
etl-pipeline/
├── README.md
├── glue/
│   └── myglue.py              ← Glue Python Shell script
├── sql/
│   ├── etl.sql                ← ETL transformation SQL
│   └── topreviews.sql         ← UNLOAD aggregation SQL
├── stepfunction/
│   └── definition.json        ← Step Functions state machine
└── iam/
    ├── ETL_Glue_Role_trust.json
    ├── RedshiftServerlessAccess.json
    └── LakeFormationAccess.json
```

---

## 💡 Key Lessons Learned

| Lesson | Detail |
|---|---|
| Glue job type matters | Must be **Python Shell** not Spark for boto3-only scripts |
| Secret format is strict | Redshift Data API accepts **only** `username` + `password` keys |
| IAM vs password auth | Use IAM role auth (no `SecretArn`) for Glue → Redshift Data API |
| Lake Formation governs external tables | Must grant LF permissions separately from IAM |
| Redshift internal users | Glue connects as `IAMR:ETL_Glue_Role` — grant to this user in Redshift |
| External schema 3-part path | Use `amzreviews.reviews` not `awsdatacatalog.amzreviews.reviews` |
| Concurrent Glue runs | Same job used twice needs concurrency > 1 + wait state |
| UNLOAD requires namespace role | `ETL_Redshift_Role` must be attached to Redshift namespace as default |

---

## 🔐 Security Best Practices

- Store credentials in **Secrets Manager**, never hardcode in scripts
- Use **IAM roles** instead of access keys for service-to-service auth
- Restrict S3 bucket policies to only required roles
- Enable **VPC** for Redshift Serverless in production (private subnet)
- Use **Lake Formation** for fine-grained data access control

---

## 👤 Author

**Muhammad Umair Ashraf**
AWS Data Engineer | Building production-ready data pipelines

---

## 📄 License

MIT License — feel free to use, modify, and share with attribution.
