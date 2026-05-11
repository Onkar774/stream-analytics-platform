"""
StreamFlow Analytics Platform - Main Orchestration DAG

Orchestrates: Kafka Ingest -> Spark ETL -> Validation
"""
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta


default_args = {
    'owner': 'student',

}

with DAG(
    dag_id='streamflow_main',
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:
    
    # TASK 1
    t1 = BashOperator(
        task_id='transaction_event_producer',
        bash_command='timeout 3s python3 /opt/airflow/scripts/transaction_events_producer.py --bootstrap-servers kafka:9092 --topic transaction_events --interval 0.5 || [ $? -eq 124 ]'
    )


    # TASK 2
    t2 = BashOperator(
        task_id='user_event_producer',
        bash_command='timeout 3s python3 /opt/airflow/scripts/user_events_producer.py --bootstrap-servers kafka:9092 --topic user_events --interval 0.5 || [ $? -eq 124 ]'
    )

    # TASK 3
    t3 = BashOperator(
        task_id='kafka_consumer',
        bash_command='python3 /opt/spark-jobs/ingest_kafka_to_landing.py --bootstrap-servers kafka:9092'
    )

    # TASK 4
    t4 = BashOperator(
        task_id='pyspark',
        bash_command='spark-submit --master "local[*]" /opt/spark-jobs/etl_job.py'
    )

    # TASK 5
    t5 = BashOperator(
        task_id='streamlit',
        bash_command= 'touch /opt/spark-jobs/streamlit.py'
    )

    t1 >> t2 >> t3 >> t4 >> t5