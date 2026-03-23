from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import os

DATA_PATH = "/opt/airflow/data/Supermarket_Sales_Sample_Data.xlsx"

def extract():
    print("Extracting data...")

    # header row = 8 → index 7
    df = pd.read_excel(DATA_PATH, header=7)

    print("Columns:", df.columns)

    df.to_csv("/tmp/extracted.csv", index=False)

def transform():
    print("Transforming data...")

    df = pd.read_csv("/tmp/extracted.csv")

    # Clean column names
    df.columns = df.columns.str.strip()

    print("Columns:", df.columns)

    # Create new column
    df["Calculated Total"] = (
        df["Retail Price (USD)"] *
        df["Order Quantity"] +
        df["Tax (USD)"]
    )

    df.to_csv("/tmp/transformed.csv", index=False)


def load():
    print("Loading data...")

    df = pd.read_csv("/tmp/transformed.csv")

    print("Final Data Preview:")
    print(df.head())

    # ✅ Save final output
    df.to_csv("/opt/airflow/data/final_sales.csv", index=False)

    print("Final data saved successfully!")


with DAG(
    dag_id="sales_etl_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=load,
    )

    extract_task >> transform_task >> load_task
