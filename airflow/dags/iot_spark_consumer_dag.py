from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from pathlib import Path

# Variables
VENV_ACTIVATE = "/home/espen/iot-platform/.venv/bin/activate"
SPARK_SCRIPT = "/home/espen/iot-platform/spark/spark_consumer.py"
BOOTSTRAP_SERVER = "192.168.96.1:9092"
TOPIC = "iot_sensors"
OUTPUT_PATH = "/home/espen/iot-platform/data/output"
SPARK_PACKAGES = "org.apache-spark:spark-sql-kafka-0-10_2.13:3.5.1"

# DAG default arguments
default_args = {
    'owner': 'espen',
    'depends_on_past': False,
    'start_date': datetime(2025, 11, 16),
    'retries': 1,
    'retry_delay': timedelta(minutes=1)
}

# DAG definition
dag = DAG(
    dag_id='iot_spark_consumer',
    default_args=default_args,
    description='Run Spark consumer micro-batches to consume iot_sensors and write Parquet',
    schedule_interval='*/1 * * * *',  # every minute
    catchup=False,
    max_active_runs=1,
)

# Command to run Spark consumer with Kafka package
spark_command = f"""
{VENV_ACTIVATE} &&
spark-submit \
--packages {SPARK_PACKAGES} \
{SPARK_SCRIPT} \
--bootstrap-server {BOOTSTRAP_SERVER} \
--topic {TOPIC} \
--output-path {OUTPUT_PATH}
"""

run_spark = BashOperator(
    task_id='run_spark_consumer',
    bash_command=spark_command,
    dag=dag,
    retries=1,
)

run_spark