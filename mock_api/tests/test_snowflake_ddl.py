import os
import re

def test_ddl_tables_exist():
    ddl_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../snowflake/setup_schema.sql"))
    assert os.path.exists(ddl_path)
    
    with open(ddl_path, "r") as f:
        content = f.read()
        
    expected_tables = [
        "stg_transactions",
        "dim_product",
        "dim_customer",
        "dim_store",
        "dim_date",
        "fact_transactions"
    ]
    
    for table in expected_tables:
        pattern = rf"CREATE\s+OR\s+REPLACE\s+TABLE\s+{table}"
        assert re.search(pattern, content, re.IGNORECASE) is not None

def test_dml_transformations_exist():
    dml_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../snowflake/populate_star_schema.sql"))
    assert os.path.exists(dml_path)
    
    with open(dml_path, "r") as f:
        content = f.read()
        
    assert "MERGE INTO dim_product" in content
    assert "MERGE INTO dim_customer" in content
    assert "MERGE INTO dim_store" in content
    assert "MERGE INTO dim_date" in content
    assert "INSERT INTO fact_transactions" in content
    assert "TRUNCATE TABLE stg_transactions" in content
