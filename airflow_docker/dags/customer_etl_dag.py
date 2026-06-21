"""
Airflow DAG: Customer ETL Pipeline.

This DAG contains NO business logic itself — it only orchestrates.
All actual extract/transform/load logic lives in src/, where it can
be unit tested independently of Airflow (see tests/test_customer_pipeline.py).

Schedule: Daily at 2 AM UTC (typical off-peak load window for analytics
ETL jobs, avoiding business-hours warehouse contention in Snowflake).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from src.extract.customer_extractor import extract_customers
from src.transform.customer_transformer import transform_customers
from src.load.customer_loader import load_customers


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _extract(**context):
    """Extract task: pulls raw data, pushes it to XCom for the next task."""
    df = extract_customers()
    context["ti"].xcom_push(key="raw_records", value=df.to_dict(orient="records"))


def _transform(**context):
    """Transform task: pulls raw data from XCom, cleans it, pushes result."""
    import pandas as pd

    raw_records = context["ti"].xcom_pull(key="raw_records", task_ids="extract_customers")
    df = pd.DataFrame(raw_records)
    clean_df = transform_customers(df)
    # Convert datetime columns to ISO strings before XCom push — XCom serializes
    # to JSON internally, and pandas Timestamp objects are not JSON-serializable.
    clean_df["signup_date"] = clean_df["signup_date"].astype(str)
    context["ti"].xcom_push(key="clean_records", value=clean_df.to_dict(orient="records"))

def _load(**context):
    """Load task: pulls cleaned data from XCom, loads into Snowflake."""
    import pandas as pd

    clean_records = context["ti"].xcom_pull(key="clean_records", task_ids="transform_customers")
    df = pd.DataFrame(clean_records)
    loaded_count = load_customers(df)
    print(f"Loaded {loaded_count} records into Snowflake")


with DAG(
    dag_id="customer_etl_pipeline",
    default_args=default_args,
    description="Daily customer data ETL: extract, transform, load into Snowflake",
    schedule_interval="0 2 * * *",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["customer", "etl", "snowflake"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_customers",
        python_callable=_extract,
    )

    transform_task = PythonOperator(
        task_id="transform_customers",
        python_callable=_transform,
    )

    load_task = PythonOperator(
        task_id="load_customers",
        python_callable=_load,
    )

    extract_task >> transform_task >> load_task