from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys
sys.path.insert(0, '/opt/airflow/src')

from job1_producer import run_producer

default_args = {
    'owner': 'team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'job1_weather_ingestion',
    default_args=default_args,
    description='Continuous data ingestion from Tomorrow.io API to Kafka',
    schedule_interval='*/60 * * * *',  
    start_date=datetime(2025, 12, 1),
    catchup=False,
    tags=['weather', 'ingestion', 'kafka'],
)

def ingestion_task():

    run_producer(duration_minutes=55)

ingest_weather_data = PythonOperator(
    task_id='ingest_weather_data',
    python_callable=ingestion_task,
    dag=dag,
)
