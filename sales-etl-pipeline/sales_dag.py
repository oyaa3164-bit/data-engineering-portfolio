from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import io
import logging
from sqlalchemy import create_engine

logger = logging.getLogger(__name__)


def extract(**context):
    logger.info("Starting EXTRACT step...")
    sales_data = {
        "order_id": [101, 102, 103, 104, 105, 106, 107],
        "product": ["Laptop", "Mouse", "Keyboard", "laptop", "Monitor", "Mouse", None],
        "quantity": [1, 3, 2, 1, None, 5, 2],
        "price": [999.99, 25.50, 45.00, 999.99, 250.00, 25.50, 15.00],
        "region": ["North", "south", "East", "North", "West", "South", "East"],
        "order_date": ["2024-01-15", "2024-01-16", "2024-01-16", "2024-01-17", "2024-01-18", None, "2024-01-19"]
    }
    df = pd.DataFrame(sales_data)
    logger.info(f"Extracted {len(df)} rows of sales data")
    context['ti'].xcom_push(key='raw_sales', value=df.to_json())


def transform(**context):
    raw_json = context['ti'].xcom_pull(key='raw_sales', task_ids='extract')
    df = pd.read_json(io.StringIO(raw_json))
    logger.info("Starting TRANSFORM step...")
    
    try:
        df["product"] = df["product"].str.title()
        df["region"] = df["region"].str.title()
        df["quantity"] = df["quantity"].fillna(1)
        df["order_date"] = pd.to_datetime(df["order_date"])
        logger.info(f"Transform complete. {len(df)} clean rows remaining")
    except Exception as e:
        logger.error(f"Transform step failed: {e}")
        raise

    context['ti'].xcom_push(key='clean_sales', value=df.to_json())


def load(**context):
    clean_json = context['ti'].xcom_pull(key='clean_sales', task_ids='transform')
    df = pd.read_json(io.StringIO(clean_json))
    logger.info("Starting LOAD step...")

    try:
        engine = create_engine("sqlite:////home/awo/airflow/dags/sales_etl.db")
        df.to_sql("sales_clean", engine, if_exists="replace", index=False)
        logger.info(f"Successfully loaded {len(df)} rows into database")
    except Exception as e:
        logger.error(f"Load step failed: {e}")
        raise

with DAG(
    "sales_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1 
) as dag:

    task1 = PythonOperator(task_id="extract", python_callable=extract)
    task2 = PythonOperator(task_id="transform", python_callable=transform)
    task3 = PythonOperator(task_id="load", python_callable=load)

    task1 >> task2 >> task3




