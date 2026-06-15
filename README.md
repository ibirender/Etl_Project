# 🛒 E-Commerce ETL Pipeline on AWS

> A serverless, end-to-end data engineering pipeline that ingests raw e-commerce sales data, transforms it using AWS Glue and PySpark, stores optimized Parquet datasets in S3, and generates business insights through Amazon Athena — with automated scheduled execution.

---

## 🏗️ Architecture Overview

```
Raw Data (CSV)
     │
     ▼
┌─────────────────────────────────────────────────────────────┐
│                        Amazon S3                            │
│                                                             │
│  raw_amazon/          →   amazon_processed_data/            │
│  raw_orders/          →   processed_orders/                 │
│  (Bronze Layer)           (Silver Layer)                    │
│                                ↓                            │
│                        amazon_insights/                     │
│                        (Analytics/Gold Layer)               │
└─────────────────────────────────────────────────────────────┘
     │                          │                    │
     ▼                          ▼                    ▼
AWS Glue ETL Job         PySpark Transform     Amazon Athena
(Orchestration)          (Parquet Output)      (SQL Analytics)
     │
     ▼
EventBridge Scheduler
(Automated Execution)
```

**Data Lake Layers:**

| Layer | S3 Folder | Description |
|-------|-----------|-------------|
| 🥉 Bronze | `raw_amazon/`, `raw_orders/` | Raw ingested CSV files |
| 🥈 Silver | `amazon_processed_data/`, `processed_orders/` | Cleaned & transformed Parquet |
| 🥇 Gold | `amazon_insights/` | Business-ready aggregated metrics |

---

## ☁️ AWS Services Used

| Service | Purpose |
|---------|---------|
| **Amazon S3** | Data lake storage (raw, processed, insights) |
| **AWS Glue** | ETL job orchestration and PySpark execution |
| **Amazon Athena** | Serverless SQL analytics on S3 data |
| **Amazon EventBridge** | Time-based scheduler for automated pipeline runs |

---

## 📁 Repository Structure

```
aws-ecommerce-etl-pipeline/
│
├── README.md
├── architecture-diagram.png
│
├── pyspark/
│   └── amazon_raw_into_parquet.py      # AWS Glue ETL script
│
├── sql/
│   ├── avg-order-value.sql
│   ├── category-wise-revenue.sql
│   ├── revenue-trend-per-day.sql
│   ├── total-orders.sql
│   ├── total-no-of-quantity-sale.sql
│   ├── no-of-orders-per-region.sql
│   └── least-selling-5-products.sql
│
├── screenshots/
│   ├── s3-bucket.png
│   ├── s3-insights-folder.png
│   ├── glue-job.png
│   └── athena-queries.png
│
└── sample-data/
    └── amazon_sales.csv
```

---

## ⚙️ ETL Pipeline — AWS Glue + PySpark

**Job name:** `Amazon_raw_into_parquet`

The Glue job reads raw CSV files from the Bronze S3 layer, applies transformations using PySpark, and writes clean Parquet files to the Silver layer.

**Key transformations performed:**
- Schema inference and data type casting
- Column normalization (`.lower()`, `.trim()`)
- Date standardization using `to_date()`
- Revenue calculation (`quantity * price`)
- Deduplication and null handling
- Output written in columnar Parquet format for Athena performance

```python
import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from pyspark.sql.functions import col, lower, trim, to_date

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# Read raw CSV (Bronze)
df = spark.read.csv(
    "s3://dalmia-etl-bucket-9958/raw_amazon/",
    header=True,
    inferSchema=True
)

# ... transformations ...

# Write Parquet (Silver)
df.write.parquet("s3://dalmia-etl-bucket-9958/amazon_processed_data/")
```

---

## 🗄️ S3 Bucket Structure

**Bucket:** `dalmia-etl-bucket-9958`

```
dalmia-etl-bucket-9958/
├── raw_amazon/                    # Raw Amazon sales CSV files
├── raw_orders/                    # Raw orders data
├── amazon_processed_data/         # Cleaned Parquet (Silver)
├── processed_orders/              # Processed orders Parquet
└── amazon_insights/               # Aggregated analytics outputs
    ├── avg-order-value/
    ├── Catgeory-wise-revenue/
    ├── No-of-orders-per-region/
    ├── Revenue-trend-per-day/
    ├── Total_revenue/
    ├── Total-no-of quantity_sale/
    ├── Total-no-of-orders/
    └── Unsaved/
```

---

## 📊 Business Insights — Amazon Athena

32 saved queries generating the following metrics:

| Insight | Description |
|---------|-------------|
| **Average Order Value** | `AVG(quantity * price)` per transaction |
| **Category-wise Revenue** | Total revenue grouped by product category |
| **Revenue Trend per Day** | Daily revenue time-series analysis |
| **Total Revenue** | Aggregate revenue across all orders |
| **Total Orders** | Count of orders per date |
| **Total Quantity Sold** | `SUM(quantity)` across all products |
| **Orders per Region** | Geographic distribution of order volume |
| **Least-Selling 5 Products** | Bottom 5 products by revenue |

### Sample Queries

```sql
-- Average Order Value
SELECT AVG(quantity * price) AS avg_order_value
FROM raw_amazon;

-- Category-wise Revenue
SELECT category, SUM(quantity * price) AS revenue
FROM raw_amazon
GROUP BY category
ORDER BY revenue DESC;

-- Revenue Trend per Day
SELECT CAST(order_date AS DATE) AS order_d, SUM(quantity * price) AS daily_revenue
FROM raw_amazon
GROUP BY CAST(order_date AS DATE)
ORDER BY order_d;

-- Least Selling 5 Products
SELECT product, ROUND(SUM(quantity * price), 2) AS total_revenue
FROM raw_amazon
GROUP BY product
ORDER BY total_revenue ASC
LIMIT 5;
```

---

## 🚀 How to Run

### Prerequisites
- AWS Account with permissions for S3, Glue, Athena, and EventBridge
- Sample e-commerce CSV data

### Steps

1. **Upload raw data to S3**
   ```bash
   aws s3 cp sample-data/amazon_sales.csv s3://your-bucket-name/raw_amazon/
   ```

2. **Create AWS Glue Job**
   - Go to AWS Glue → ETL Jobs → Create job
   - Upload `pyspark/amazon_raw_into_parquet.py`
   - Set IAM role with S3 read/write permissions

3. **Run the Glue ETL Job**
   - Click **Run** in Glue console, or trigger via EventBridge scheduler

4. **Query with Athena**
   - Open Athena Query Editor
   - Set output location: `s3://your-bucket/athena-results/`
   - Run any SQL from the `sql/` folder

5. **Schedule Automation (Optional)**
   - Create an EventBridge rule targeting the Glue job
   - Set cron expression (e.g., `cron(0 6 * * ? *)` for daily at 6 AM UTC)

---

## 📌 Key Concepts Demonstrated

- **Data Lake Architecture** — Bronze → Silver → Gold layers on S3
- **Serverless ETL** — AWS Glue with PySpark, no infrastructure management
- **Columnar Storage** — Parquet format for faster Athena queries and reduced cost
- **Schema-on-Read** — Athena queries data in place without loading into a database
- **Pipeline Automation** — EventBridge scheduler for hands-free execution
- **SQL Analytics** — 32+ Athena queries for business intelligence

---

## 🧾 Resume Summary

> Developed an end-to-end ETL pipeline using Amazon S3, AWS Glue, PySpark, and Athena to process and analyze e-commerce sales data in a cloud-native environment. Built automated data transformation workflows performing data cleaning, deduplication, date standardization, and revenue calculations before storing data in Parquet format. Implemented time-based scheduled ETL jobs via EventBridge for reliable and scalable execution. Generated business insights using Amazon Athena, including revenue trends, category-wise revenue, regional order distribution, average order value, and order volume analysis.

---

## 📷 Screenshots

| Component | Screenshot |
|-----------|-----------|
| S3 Bucket Structure | `screenshots/s3-bucket.png` |
| Amazon Insights Folder | `screenshots/s3-insights-folder.png` |
| AWS Glue ETL Job | `screenshots/glue-job.png` |
| Athena Saved Queries | `screenshots/athena-queries.png` |

---

## 🙋 Author

**Dalmia** — Data Engineering Project  
Built as a demonstration of AWS cloud-native ETL and analytics capabilities.
