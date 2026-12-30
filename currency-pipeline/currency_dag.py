from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import requests
import io
import logging
from sqlalchemy import create_engine, inspect

logger = logging.getLogger(__name__)

API_URL = "https://api.frankfurter.dev/v2/rates?base=usd&quotes=ghs,eur,gbp"

def extract(**context):
    logger.info("Starting EXTRACT step...")
    response = requests.get(API_URL, timeout=30)
    response.raise_for_status()
    records = response.json()
    df = pd.DataFrame(records)
    logger.info(f"Extracted {len(df)} exchange rates")
    context['ti'].xcom_push(key='raw_rates', value=df.to_json())

def transform(**context):
    raw_json = context['ti'].xcom_pull(key='raw_rates', task_ids='extract')
    df = pd.read_json(io.StringIO(raw_json))
    logger.info("Starting TRANSFORM step...")
    df['base'] = df['base'].str.upper()
    df['quote'] = df['quote'].str.upper()
    df['rate'] = df['rate'].round(4)
    df['fetched_at'] = datetime.now().isoformat()
    logger.info(f"Transformed {len(df)} rows")
    context['ti'].xcom_push(key='clean_rates', value=df.to_json())

def load(**context):
    clean_json = context['ti'].xcom_pull(key='clean_rates', task_ids='transform')
    df = pd.read_json(io.StringIO(clean_json))
    logger.info("Starting LOAD step...")
    engine = create_engine("sqlite:////home/awo/airflow/dags/currency_etl.db")
    df['date'] = pd.to_datetime(df['date']).dt.strftime('%Y-%m-%d')
    if inspect(engine).has_table("exchange_rates"):
        existing = pd.read_sql("select date, base, quote from exchange_rates", engine)
        seen = set(zip(existing['date'], existing['base'], existing['quote']))
        keep = [(d, b, q) not in seen for d, b, q in zip(df['date'], df['base'], df['quote'])]
        df = df[keep]
    df.to_sql("exchange_rates", engine, if_exists="append", index=False)
    logger.info(f"Loaded {len(df)} rows into exchange_rates")

def validate(**context):
    clean_json = context['ti'].xcom_pull(key='clean_rates', task_ids='transform')
    df = pd.read_json(io.StringIO(clean_json))
    logger.info("Starting VALIDATE step...")
    missing = {"EUR", "GBP", "GHS"} - set(df['quote'])
    if missing:
        raise ValueError(f"Missing currencies: {missing}")
    if df['rate'].isna().any():
        raise ValueError("Found a missing rate")
    if (df['rate'] <= 0).any():
        raise ValueError("Found a rate that is zero or negative")
    logger.info("All data quality checks passed")


with DAG(
    "currency_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1
) as dag:

    task1 = PythonOperator(task_id="extract", python_callable=extract)
    task2 = PythonOperator(task_id="transform", python_callable=transform)
    task_validate = PythonOperator(task_id="validate", python_callable=validate)
    task3 = PythonOperator(task_id="load", python_callable=load)

    task1 >> task2 >> task_validate >> task3

