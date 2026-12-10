"""DAG 1/2 - API -> landing (local file) -> bronze (local lake), then triggers taxi_transformation."""
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from taxi_pipeline.config import PERIOD_PATTERN, data_dir


@dag(
    dag_id="taxi_ingestion",
    description="Fetch Chicago taxi trips from the Chicago open-data API and load them to the bronze layer",
    schedule=None,
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    params={
        "period": Param("2023-01", type="string", pattern=PERIOD_PATTERN, description="Month to ingest, YYYY-MM"),
    },
    tags=["taxi", "bronze"],
)
def taxi_ingestion():
    @task
    def fetch_from_api(params=None) -> dict:
        from taxi_pipeline.ingestion import bronze, taxi_api

        period = params["period"]
        landing_dir = Path(data_dir()) / "landing" / "taxi_trips" / f"period={period}"
        rows = taxi_api.fetch_trips(period)
        path = bronze.write_landing(rows, landing_dir)
        return {"period": period, "files": [str(path)], "rows": len(rows)}

    @task
    def load_to_bronze(fetched: dict) -> str:
        from taxi_pipeline.ingestion import bronze, taxi_api

        files = [Path(f) for f in fetched["files"]]
        return bronze.load_to_bronze(
            files=files,
            dataset="taxi_trips",
            period=fetched["period"],
            row_count=fetched["rows"],
            source_url=taxi_api.API_URL,
            where=taxi_api.build_where(fetched["period"]),
        )

    trigger_transformation = TriggerDagRunOperator(
        task_id="trigger_transformation",
        trigger_dag_id="taxi_transformation",
        conf={"period": "{{ params.period }}"},
        wait_for_completion=False,
    )

    load_to_bronze(fetch_from_api()) >> trigger_transformation


taxi_ingestion()
