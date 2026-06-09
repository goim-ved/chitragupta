import os
import sys
import shutil
import tempfile
import json
import pytest
from pyspark.sql import SparkSession

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../../scripts")))
from transform import run_transformation

@pytest.fixture(scope="module")
def spark_session():
    spark = SparkSession.builder \
        .master("local[1]") \
        .appName("test-transform") \
        .getOrCreate()
    yield spark
    spark.stop()

def test_pyspark_transformation(spark_session):
    temp_dir = tempfile.mkdtemp()
    raw_dir = os.path.join(temp_dir, "raw", "2026", "06", "09")
    os.makedirs(raw_dir)
    
    data = [
        {
            "transaction_id": "tx1",
            "customer_id": 1,
            "product_id": 101,
            "store_id": 10,
            "transaction_date": "2026-06-09",
            "transaction_time": "12:00:00",
            "quantity": 2,
            "unit_price": 10.0,
            "total_amount": 20.0,
            "payment_method": "Cash"
        },
        {
            "transaction_id": "tx1",
            "customer_id": 1,
            "product_id": 101,
            "store_id": 10,
            "transaction_date": "2026-06-09",
            "transaction_time": "12:00:00",
            "quantity": 2,
            "unit_price": 10.0,
            "total_amount": 20.0,
            "payment_method": "Cash"
        },
        {
            "transaction_id": "tx2",
            "customer_id": 2,
            "product_id": 102,
            "store_id": 10,
            "transaction_date": "2026-06-09",
            "transaction_time": "12:05:00",
            "quantity": -1,
            "unit_price": 15.0,
            "total_amount": -15.0,
            "payment_method": "Cash"
        },
        {
            "transaction_id": "tx3",
            "customer_id": None,
            "product_id": 103,
            "store_id": 10,
            "transaction_date": "2026-06-09",
            "transaction_time": "12:10:00",
            "quantity": 1,
            "unit_price": 5.0,
            "total_amount": 5.0,
            "payment_method": "Cash"
        }
    ]
    
    with open(os.path.join(raw_dir, "data.json"), "w") as f:
        for item in data:
            f.write(json.dumps(item) + "\n")
            
    run_transformation(spark_session, temp_dir, "2026-06-09")
    
    processed_dir = os.path.join(temp_dir, "processed")
    assert os.path.exists(processed_dir)
    
    df = spark_session.read.parquet(processed_dir)
    results = df.collect()
    
    assert len(results) == 1
    assert results[0]["transaction_id"] == "tx1"
    assert results[0]["customer_id"] == 1
    assert results[0]["quantity"] == 2
    assert results[0]["unit_price"] == 10.0
    
    shutil.rmtree(temp_dir)
