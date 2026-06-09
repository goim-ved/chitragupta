# Chitragupta: Enterprise Data Lake & Batch ELT Pipeline

[![Python](https://img.shields.io/badge/Python-3.11+-blue.svg)](https://www.python.org/)
[![PySpark](https://img.shields.io/badge/PySpark-3.5.8-orange.svg)](https://spark.apache.org/)
[![Airflow](https://img.shields.io/badge/Apache_Airflow-2.7.1-red.svg)](https://airflow.apache.org/)
[![AWS S3](https://img.shields.io/badge/AWS_S3-Free_Tier-yellow.svg)](https://aws.amazon.com/s3/)
[![Snowflake](https://img.shields.io/badge/Snowflake-Data_Warehouse-brightgreen.svg)](https://www.snowflake.com/)
[![Docker](https://img.shields.io/badge/Docker-Containerized-blue.svg)](https://www.docker.com/)

Chitragupta is an automated, production-grade batch ELT pipeline designed to ingest, clean, and warehouse high-volume retail transactions at scale. This project demonstrates modern data engineering patterns—from data lake extraction using Airflow and partitioned Parquet transformations using PySpark, to automated cloud data warehousing on Snowflake via Snowpipe.

---

## 1. System Architecture

```mermaid
flowchart TD
    subgraph Local Environment
        A[FastAPI Mock API] -->|GET /transactions| B[Airflow DAG Ingestion]
        B -->|Python Spark Session| D[PySpark Transformation Engine]
    end

    subgraph AWS Cloud Data Lake
        B -->|Write JSON| C[(S3 Raw Layer)]
        D -->|Read JSON| C
        D -->|Write Partitioned Parquet| E[(S3 Processed Layer)]
    end

    subgraph Snowflake Data Warehouse
        E -->|Auto-Ingest COPY| F[Snowpipe Ingestion]
        F -->|Raw Landing| G[stg_transactions]
        B -->|Execute SQL MERGE| H[DML Transformer]
        H -->|Star Schema load| I[fact_transactions]
        H -->|Star Schema load| J[dim_product]
        H -->|Star Schema load| K[dim_customer]
        H -->|Star Schema load| L[dim_store]
        H -->|Star Schema load| M[dim_date]
    end

    style Local Environment fill:#f9f9f9,stroke:#333,stroke-width:2px
    style AWS Cloud Data Lake fill:#ffe6cc,stroke:#d79b00,stroke-width:2px
    style Snowflake Data Warehouse fill:#dae8fc,stroke:#6c8ebf,stroke-width:2px
```

---

## 2. Pipeline Features

- **High-Volume Paginated Generation**: A FastAPI-based mock transaction engine that generates 1M+ daily mock retail transactions on-the-fly using seed-based pagination to maintain a zero database footprint.
- **Spark Cleaning & Deduplication**: A PySpark transformation script that runs inside containerized Java environments, drops duplicate transactions by UUID, filters null records, and casts column types.
- **Partitioned Storage**: Saves processed files as Parquet format, partitioned by date (`transaction_date`) and store (`store_id`) to optimize storage footprint and speed up analytical queries.
- **Snowpipe Auto-Ingest**: Ingests Parquet records from AWS S3 staging buckets automatically into a landing table (`stg_transactions`) in Snowflake.
- **Snowflake Star Schema**: Models transactional data into a Star Schema (fact + dimensions) to support low-latency BI aggregation queries.
- **Orchestration & Retries**: Managed entirely via Apache Airflow with built-in API health check sensors, task dependencies, and a robust retry strategy (2 retries, 5-minute delays).

---

## 3. Data Warehouse Model

```
                     +-------------------+
                     |     dim_date      |
                     +-------------------+
                     | date_key (PK)     |
                     | full_date         |
                     | day, month, year  |
                     | quarter           |
                     | day_of_week       |
                     +---------+---------+
                               |
                               | 1:N
                               |
+-------------------+          v          +-------------------+
|    dim_product    | 1:N +----+----+ N:1 |    dim_customer   |
+-------------------+---->|  fact_  |<----+-------------------+
| product_id (PK)   |     | trans-  |     | customer_id (PK)  |
| product_name      |     | actions |     | customer_name     |
| category          |     +----+----+     | segment, email    |
+-------------------+          ^          +-------------------+
                               |
                               | N:1
                               |
                     +---------+---------+
                     |     dim_store     |
                     +-------------------+
                     | store_id (PK)     |
                     | store_name        |
                     | city, state       |
                     +-------------------+
```

---

## 4. Performance Benchmarks

To validate the efficiency of PySpark's partitioning schemes, a benchmark query was executed against 100,000 retail records, comparing flat JSON scan times with partitioned Parquet query times under identical aggregation tasks (calculating total revenue for a specific date and store):

- **Raw JSON Query Time**: `0.5477` seconds
- **Partitioned Parquet Query Time**: `0.1672` seconds
- **Query Processing Time Speedup**: `69.48%` speedup

By storing data in columnar Parquet format and partitioning it by query filters (date and store), Spark only scans the directories matching the filtered partition parameters (partition pruning), reducing downstream I/O overhead by approximately **70%**.

---

## 5. Getting Started

Detailed instructions to set up the local Docker container stack, configure AWS S3 bucket policies, sign up for a Snowflake trial account, configure staging pipes, and configure Airflow connections are available in:

👉 **[USER SETUP GUIDE (USER_SETUP.md)](file:///c:/PROJECTS/chitragupta/USER_SETUP.md)**

### Quick Command Reference
1. **Build and start services**:
   ```bash
   docker compose up -d --build
   ```
2. **Access Airflow UI**: http://localhost:8080 (admin/admin)
3. **Access Mock API docs**: http://localhost:8000/docs
4. **Trigger DAG**: Run `extract_transactions_dag` from the Airflow DAGs panel.
