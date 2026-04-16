from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os

default_args = {
    'owner': 'antigravity',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'cdr_analytics_pipeline',
    default_args=default_args,
    description='Pipeline for processing telecom CDR records',
    schedule_interval=timedelta(days=1),
    catchup=False,
) as dag:

    # 1. Generate local synthetic data
    generate_data = BashOperator(
        task_id='generate_synthetic_data',
        bash_command='python /opt/airflow/scripts/generate_cdr_data.py',
    )

    # 2. Upload to HDFS (assuming we can talk to the namenode container)
    # Note: In a real docker-compose setup, we use the container names.
    upload_to_hdfs = BashOperator(
        task_id='upload_to_hdfs',
        bash_command=(
            'hdfs dfs -mkdir -p /data/raw && '
            'hdfs dfs -put -f /opt/airflow/data/raw_cdr.csv /data/raw/'
        ),
    )

    # 3. Submit Spark Job
    # We use spark-submit pointing to the master
    spark_transform = BashOperator(
        task_id='run_spark_analytics',
        bash_command=(
            'spark-submit --master spark://spark-master:7077 '
            '--deploy-mode client '
            '/opt/airflow/spark/cdr_analytics.py '
            'hdfs://namenode:9000/data/raw/raw_cdr.csv '
            'hdfs://namenode:9000/data/analytics/report.parquet'
        ),
    )

    # 4. Check results (Basic HDFS check)
    verify_results = BashOperator(
        task_id='verify_hdfs_results',
        bash_command='hdfs dfs -ls /data/analytics/report.parquet',
    )

    generate_data >> upload_to_hdfs >> spark_transform >> verify_results
