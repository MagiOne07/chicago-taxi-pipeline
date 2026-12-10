"""Environment-driven settings shared by the DAGs, the ingestion code and the Spark jobs."""
import os

LAYERS = ("bronze", "silver", "gold")

PERIOD_PATTERN = r"^\d{4}-(0[1-9]|1[0-2])$"


def lake_dir() -> str:
    """Root of the local datalake. Must be the same mount on Airflow and Spark containers."""
    return os.environ.get("LAKE_DIR", "/opt/airflow/data/lake")


def lake_path(layer: str, *parts: str) -> str:
    """Absolute path of a dataset in a layer, e.g. /opt/airflow/data/lake/bronze/taxi_trips."""
    if layer not in LAYERS:
        raise ValueError(f"Unknown layer '{layer}', expected one of {LAYERS}")
    return "/".join([lake_dir(), layer, *parts])


def data_dir() -> str:
    return os.environ.get("DATA_DIR", "/opt/airflow/data")


def contracts_dir() -> str:
    return os.environ.get("CONTRACTS_DIR", "/opt/airflow/contracts")


def spark_jobs_dir() -> str:
    return os.environ.get("SPARK_JOBS_DIR", "/opt/airflow/spark_jobs")


def spark_submit_conf() -> dict:
    """Client-mode settings: the driver runs in the Airflow container, executors on spark-worker."""
    return {
        "spark.driver.host": os.environ.get("SPARK_DRIVER_HOST", "airflow-scheduler"),
        "spark.driver.bindAddress": "0.0.0.0",
        "spark.driver.memory": "1g",
        "spark.executor.memory": "1g",
        "spark.cores.max": "2",
        "spark.sql.shuffle.partitions": "8",
    }
