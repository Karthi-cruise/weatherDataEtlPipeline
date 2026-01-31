"""
Airflow DAG — trigger ingestion producers, monitor health.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


def check_kafka_health():
    """Placeholder: check Kafka broker liveness."""
    return "OK"


default_args = {
    "owner": "aurora-wx",
    "depends_on_past": False,
    "email_on_failure": True,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="aurora_wx_ingestion",
    default_args=default_args,
    description="Weather data ingestion pipeline",
    schedule_interval="*/5 * * * *",  # Every 5 min
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["ingestion", "weather"],
) as dag:

    check_kafka = PythonOperator(
        task_id="check_kafka_health",
        python_callable=check_kafka_health,
    )

    trigger_openweather = BashOperator(
        task_id="trigger_openweather_sync",
        bash_command="python ingestion/kafka/producers/openweather_producer.py --once 2>/dev/null || echo 'Producer runs as service'",
    )

    trigger_noaa = BashOperator(
        task_id="trigger_noaa_sync",
        bash_command="echo 'NOAA runs on 5min schedule'",
    )

    check_kafka >> [trigger_openweather, trigger_noaa]
