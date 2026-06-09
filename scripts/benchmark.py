import os
import time
import shutil
import tempfile
from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as spark_sum

def generate_mock_data():
    data = []
    payment_methods = ["Credit Card", "Debit Card", "Cash", "Mobile Wallet"]
    for i in range(1, 100001):
        store_id = (i % 100) + 1
        date_str = f"2026-06-{((i // 5000) % 28) + 1:02d}"
        data.append({
            "transaction_id": f"tx_{i}",
            "customer_id": i % 50000 + 1,
            "product_id": i % 10000 + 1,
            "store_id": store_id,
            "transaction_date": date_str,
            "transaction_time": "12:00:00",
            "quantity": (i % 5) + 1,
            "unit_price": 9.99,
            "total_amount": ((i % 5) + 1) * 9.99,
            "payment_method": payment_methods[i % 4]
        })
    return data

def run_benchmark():
    spark = SparkSession.builder \
        .master("local[1]") \
        .appName("ChitraguptaBenchmark") \
        .getOrCreate()
        
    temp_dir = tempfile.mkdtemp()
    json_path = os.path.join(temp_dir, "raw_json")
    parquet_path = os.path.join(temp_dir, "partitioned_parquet")
    
    mock_data = generate_mock_data()
    rdd = spark.sparkContext.parallelize(mock_data)
    df = spark.read.json(rdd)
    
    df.write.json(json_path)
    df.write.partitionBy("transaction_date", "store_id").parquet(parquet_path)
    
    json_df = spark.read.json(json_path)
    parquet_df = spark.read.parquet(parquet_path)
    
    target_date = "2026-06-10"
    target_store = 15
    
    t0 = time.time()
    json_res = json_df.filter(
        (json_df.transaction_date == target_date) & 
        (json_df.store_id == target_store)
    ).groupBy("transaction_date", "store_id").agg(spark_sum("total_amount")).collect()
    json_time = time.time() - t0
    
    t1 = time.time()
    parquet_res = parquet_df.filter(
        (parquet_df.transaction_date == target_date) & 
        (parquet_df.store_id == target_store)
    ).groupBy("transaction_date", "store_id").agg(spark_sum("total_amount")).collect()
    parquet_time = time.time() - t1
    
    reduction = ((json_time - parquet_time) / json_time) * 100
    
    print(f"JSON Query Time: {json_time:.4f} seconds")
    print(f"Parquet Query Time: {parquet_time:.4f} seconds")
    print(f"Processing Time Reduction: {reduction:.2f}%")
    
    shutil.rmtree(temp_dir)
    spark.stop()

if __name__ == "__main__":
    run_benchmark()
