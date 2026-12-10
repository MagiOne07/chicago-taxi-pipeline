"""DAG 2/2 - bronze -> silver (contract-driven) -> gold, both as Spark jobs on the Spark cluster."""
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from taxi_pipeline.config import PERIOD_PATTERN, contracts_dir, lake_path, spark_jobs_dir, spark_submit_conf

CONTRACT = f"{contracts_dir()}/taxi_trips.yaml"


def _spark_job(task_id: str, script: str, args: list[str]) -> SparkSubmitOperator:
    return SparkSubmitOperator(
        task_id=task_id,
        application=f"{spark_jobs_dir()}/{script}",
        application_args=args,
        conn_id="spark_default",
        name=task_id,
        conf=spark_submit_conf(),
        verbose=False,
    )


@dag(
    dag_id="taxi_transformation",
    description="Bronze -> silver (data contract) -> gold",
    schedule=None,  # triggered by taxi_ingestion, or manually with {"period": "YYYY-MM"}
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    params={"period": Param("2023-01", type="string", pattern=PERIOD_PATTERN, description="Month, YYYY-MM")},
    tags=["taxi", "silver", "gold"],
)
def taxi_transformation():
    @task
    def check_bronze(params=None) -> None:
        partition = Path(lake_path("bronze", "taxi_trips", f"period={params['period']}"))
        if not any(partition.glob("*.jsonl.gz")):
            raise AirflowFailException(f"No bronze data under {partition}; run taxi_ingestion first")

    bronze_to_silver = _spark_job(
        "bronze_to_silver", "bronze_to_silver.py", ["--contract", CONTRACT, "--period", "{{ params.period }}"]
    )
    silver_to_gold = _spark_job("silver_to_gold", "silver_to_gold.py", ["--period", "{{ params.period }}"])

    check_bronze() >> bronze_to_silver >> silver_to_gold


taxi_transformation()
