"""
AWS Glue ETL Job: Amazon_raw_into_parquet
==========================================
Purpose : Read raw Amazon e-commerce CSV (Bronze layer), clean and
          transform data with PySpark, write Parquet to Silver layer.
Bucket  : s3://dalmia-etl-bucket-9958/
Author  : Dalmia
"""

import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from pyspark.sql.functions import col, lower, trim, to_date, round as spark_round
from pyspark.sql.types import DoubleType, IntegerType

# ── Spark / Glue session ────────────────────────────────────────────────────
sc         = SparkContext()
glueContext = GlueContext(sc)
spark      = glueContext.spark_session

# ── 1. Read raw CSV (Bronze) ────────────────────────────────────────────────
df = spark.read.csv(
    "s3://dalmia-etl-bucket-9958/raw_amazon/",
    header=True,
    inferSchema=True
)

print(f"[INFO] Raw record count: {df.count()}")
df.printSchema()

# ── 2. Clean & Transform ────────────────────────────────────────────────────

# Normalise string columns
df = df.withColumn("product",  lower(trim(col("product")))) \
       .withColumn("category", lower(trim(col("category")))) \
       .withColumn("region",   lower(trim(col("region"))))

# Standardise date column
df = df.withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd"))

# Cast numeric columns
df = df.withColumn("quantity", col("quantity").cast(IntegerType())) \
       .withColumn("price",    col("price").cast(DoubleType()))

# Derive revenue
df = df.withColumn("revenue", spark_round(col("quantity") * col("price"), 2))

# Drop nulls in critical columns
df = df.dropna(subset=["order_date", "quantity", "price", "product"])

# Deduplicate
df = df.dropDuplicates()

print(f"[INFO] Cleaned record count: {df.count()}")

# ── 3. Write Parquet (Silver) ───────────────────────────────────────────────
output_path = "s3://dalmia-etl-bucket-9958/amazon_processed_data/"

df.write \
  .mode("overwrite") \
  .parquet(output_path)

print(f"[INFO] Parquet written to: {output_path}")

# ── 4. (Optional) Generate aggregated insight files (Gold) ──────────────────

# Total revenue
df.agg({"revenue": "sum"}) \
  .write.mode("overwrite") \
  .parquet("s3://dalmia-etl-bucket-9958/amazon_insights/Total_revenue/")

# Category-wise revenue
df.groupBy("category") \
  .sum("revenue") \
  .write.mode("overwrite") \
  .parquet("s3://dalmia-etl-bucket-9958/amazon_insights/Catgeory-wise-revenue/")

# Orders per region
df.groupBy("region") \
  .count() \
  .write.mode("overwrite") \
  .parquet("s3://dalmia-etl-bucket-9958/amazon_insights/No-of-orders-per-region/")

print("[INFO] ETL job completed successfully.")
