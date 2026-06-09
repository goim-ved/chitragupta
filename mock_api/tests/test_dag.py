import pytest
from airflow.models import DagBag

def test_dag_loading():
    dag_bag = DagBag(dag_folder="dags", include_examples=False)
    assert len(dag_bag.import_errors) == 0
    dag = dag_bag.get_dag(dag_id="extract_transactions_dag")
    assert dag is not None
    assert len(dag.tasks) == 4

def test_dag_structure():
    dag_bag = DagBag(dag_folder="dags", include_examples=False)
    dag = dag_bag.get_dag(dag_id="extract_transactions_dag")
    check_api_health = dag.get_task("check_api_health")
    extract_and_upload = dag.get_task("extract_and_upload_to_s3")
    transform_transactions = dag.get_task("transform_transactions")
    load_snowflake = dag.get_task("load_snowflake_star_schema")
    assert extract_and_upload in check_api_health.downstream_list
    assert transform_transactions in extract_and_upload.downstream_list
    assert load_snowflake in transform_transactions.downstream_list

def test_dag_default_args():
    dag_bag = DagBag(dag_folder="dags", include_examples=False)
    dag = dag_bag.get_dag(dag_id="extract_transactions_dag")
    assert dag.default_args["retries"] == 2
    assert dag.default_args["owner"] == "airflow"
