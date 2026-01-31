"""
Airflow DAG — monitor stream processing lag, alert on SLA breach.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


def check_consumer_lag():
    """Check Kafka consumer lag; return lag value for downstream alerting."""
    # In prod: use kafka-python or AdminClient to get consumer group lag
    return 0


def alert_if_lag_high(lag: int, threshold: int = 10000):
    if lag > threshold:
        raise ValueError(f"Consumer lag {lag} exceeds threshold {threshold}")


with DAG(
    dag_id="aurora_wx_streaming_monitor",
    default_args={
        "owner": "aurora-wx",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    schedule_interval="*/2 * * * *",  # Every 2 min
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["monitoring", "streaming"],
) as dag:

    get_lag = PythonOperator(
        task_id="get_consumer_lag",
        python_callable=check_consumer_lag,
    )

    check_sla = PythonOperator(
        task_id="check_lag_sla",
        python_callable=lambda: alert_if_lag_high(check_consumer_lag()),
    )

    get_lag >> check_sla
