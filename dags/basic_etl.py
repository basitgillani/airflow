from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import psycopg2


# Connection details (internal Airflow postgres container)
DB_CONFIG = {
    "host": "postgres",
    "database": "postgres",
    "user": "airflow",
    "password": "airflow",
    "port": 5432
}


def extract():
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    # Create raw table if not exists
    cur.execute("""
        CREATE TABLE IF NOT EXISTS raw_sales (
            id SERIAL PRIMARY KEY,
            amount INT
        );
    """)

    # Insert sample data
    cur.execute("INSERT INTO raw_sales (amount) VALUES (100), (200), (300);")

    conn.commit()
    cur.close()
    conn.close()


def transform():
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    cur.execute("SELECT SUM(amount) FROM raw_sales;")
    total = cur.fetchone()[0]

    print(f"Total Sales: {total}")

    conn.commit()
    cur.close()
    conn.close()


def load():
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS sales_summary (
            total_sales INT
        );
    """)

    cur.execute("""
        INSERT INTO sales_summary (total_sales)
        SELECT SUM(amount) FROM raw_sales;
    """)

    conn.commit()
    cur.close()
    conn.close()


with DAG(
    dag_id="basic_etl_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:

    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=load
    )

    extract_task >> transform_task >> load_task
