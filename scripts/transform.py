import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round as spark_round
from pyspark.sql.types import IntegerType, DoubleType

def run_transformation(spark, bucket_name, date_str):
    year, month, day = date_str.split("-")
    if "/" in bucket_name or "\\" in bucket_name:
        base_path = bucket_name
    else:
        base_path = f"s3a://{bucket_name}"
    raw_path = f"{base_path}/raw/{year}/{month}/{day}/*.json"
    processed_path = f"{base_path}/processed/"
    
    df = spark.read.json(raw_path)
    
    df = df.dropDuplicates(["transaction_id"])
    
    df = df.filter(
        col("transaction_id").isNotNull() &
        col("customer_id").isNotNull() &
        col("product_id").isNotNull() &
        col("store_id").isNotNull() &
        col("transaction_date").isNotNull() &
        col("transaction_time").isNotNull()
    )
    
    df = df.withColumn("customer_id", col("customer_id").cast(IntegerType())) \
           .withColumn("product_id", col("product_id").cast(IntegerType())) \
           .withColumn("store_id", col("store_id").cast(IntegerType())) \
           .withColumn("quantity", col("quantity").cast(IntegerType())) \
           .withColumn("unit_price", col("unit_price").cast(DoubleType())) \
           .withColumn("total_amount", col("total_amount").cast(DoubleType()))
           
    df = df.filter(
        (col("quantity") > 0) &
        (col("unit_price") >= 0.0) &
        (col("total_amount") == spark_round(col("quantity") * col("unit_price"), 2))
    )
    
    df.write.mode("append").partitionBy("transaction_date", "store_id").parquet(processed_path)

if __name__ == "__main__":
    if len(sys.argv) < 3:
        sys.exit(1)
    bucket = sys.argv[1]
    date = sys.argv[2]
    
    spark_session = SparkSession.builder \
        .appName("ChitraguptaTransform") \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4") \
        .config("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()
        
    run_transformation(spark_session, bucket, date)
    spark_session.stop()
