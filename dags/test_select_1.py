from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import psycopg2


DB_CONFIG = {
    "host": "postgres",   #  might need change (see note below)
    "database": "airflow",
    "user": "airflow",
    "password": "airflow",
    "port": 5432
}


def test_connection():
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    cur.execute("SELECT 1;")
    result = cur.fetchone()

    print(f"Query Result: {result}")

    cur.close()
    conn.close()


with DAG(
    dag_id="test_select_1",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:

    test_task = PythonOperator(
        task_id="run_select_1",
        python_callable=test_connection
    )