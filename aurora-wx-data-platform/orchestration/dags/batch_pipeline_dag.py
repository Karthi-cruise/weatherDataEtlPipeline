"""
Airflow DAG — daily batch: validation, enrichment, aggregation.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

default_args = {
    "owner": "aurora-wx",
    "depends_on_past": True,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

with DAG(
    dag_id="aurora_wx_batch_pipeline",
    default_args=default_args,
    description="Daily batch: validate, enrich, aggregate",
    schedule_interval="0 2 * * *",  # 2 AM daily
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["batch", "weather"],
) as dag:

    validate = BashOperator(
        task_id="validate_weather",
        bash_command="python data_quality/validators/validate_weather.py",
    )

    daily_agg = SparkSubmitOperator(
        task_id="daily_aggregation",
        application="batch_processing/spark_jobs/daily_aggregation.py",
        conn_id="spark_default",
        verbose=True,
    )

    geo_enrich = SparkSubmitOperator(
        task_id="geo_enrichment",
        application="batch_processing/spark_jobs/geo_enrichment.py",
        conn_id="spark_default",
        verbose=True,
    )

    climate_trends = SparkSubmitOperator(
        task_id="climate_trends",
        application="batch_processing/spark_jobs/climate_trends.py",
        conn_id="spark_default",
        verbose=True,
    )

    validate >> daily_agg >> geo_enrich >> climate_trends
