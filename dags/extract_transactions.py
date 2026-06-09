from datetime import datetime, timedelta
import sys
import httpx
from airflow import DAG
from airflow.models import Variable
from airflow.providers.http.sensors.http import HttpSensor
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

sys.path.append("/opt/airflow")
from scripts.transform import run_transformation

def extract_and_upload_to_s3(logical_date, **kwargs):
    s3_bucket = Variable.get("s3_bucket_name")
    date_str = logical_date.strftime("%Y-%m-%d")
    year = logical_date.strftime("%Y")
    month = logical_date.strftime("%m")
    day = logical_date.strftime("%d")
    s3_hook = S3Hook(aws_conn_id="aws_default")
    
    for page in range(1, 11):
        response = httpx.get(
            "http://mock_api:8000/transactions",
            params={"date": date_str, "page": page, "page_size": 100000},
            timeout=60.0
        )
        response.raise_for_status()
        data = response.text
        s3_key = f"raw/{year}/{month}/{day}/page_{page}.json"
        s3_hook.load_string(
            string_data=data,
            key=s3_key,
            bucket_name=s3_bucket,
            replace=True
        )

def transform_data(logical_date, **kwargs):
    from pyspark.sql import SparkSession
    s3_bucket = Variable.get("s3_bucket_name")
    date_str = logical_date.strftime("%Y-%m-%d")
    s3_hook = S3Hook(aws_conn_id="aws_default")
    creds = s3_hook.get_credentials()
    
    builder = SparkSession.builder \
        .appName("ChitraguptaTransformJob") \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4") \
        .config("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("fs.s3a.access.key", creds.access_key) \
        .config("fs.s3a.secret.key", creds.secret_key)
        
    if creds.token:
        builder = builder.config("fs.s3a.session.token", creds.token)
        
    spark = builder.getOrCreate()
    run_transformation(spark, s3_bucket, date_str)
    spark.stop()

def load_snowflake(logical_date, **kwargs):
    import snowflake.connector
    from airflow.hooks.base import BaseHook
    conn = BaseHook.get_connection("snowflake_default")
    user = conn.login
    password = conn.password
    account = conn.host
    warehouse = conn.extra_dejson.get("warehouse")
    database = conn.extra_dejson.get("database")
    schema = conn.extra_dejson.get("schema")
    
    ctx = snowflake.connector.connect(
        user=user,
        password=password,
        account=account,
        warehouse=warehouse,
        database=database,
        schema=schema
    )
    with open("/opt/airflow/snowflake/populate_star_schema.sql", "r") as f:
        sql_script = f.read()
    cs = ctx.cursor()
    for statement in sql_script.split(";"):
        stmt = statement.strip()
        if stmt:
            cs.execute(stmt)
    cs.close()
    ctx.close()

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5)
}

with DAG(
    "extract_transactions_dag",
    default_args=default_args,
    description="Extract transactions from mock API and load to S3",
    schedule_interval="@daily",
    start_date=datetime(2026, 6, 1),
    catchup=False
) as dag:

    check_api_health = HttpSensor(
        task_id="check_api_health",
        http_conn_id="http_default",
        endpoint="health",
        request_params={},
        response_check=lambda response: response.json().get("status") == "healthy",
        poke_interval=10,
        timeout=60
    )

    extract_data = PythonOperator(
        task_id="extract_and_upload_to_s3",
        python_callable=extract_and_upload_to_s3
    )

    transform_transactions = PythonOperator(
        task_id="transform_transactions",
        python_callable=transform_data
    )

    load_snowflake_star_schema = PythonOperator(
        task_id="load_snowflake_star_schema",
        python_callable=load_snowflake
    )

    check_api_health >> extract_data >> transform_transactions >> load_snowflake_star_schema


