from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    """Master, driver host and memory come from spark-submit (see config.spark_submit_conf).

    Delta Lake extensions and dynamic partition overwrite come from the image's spark-defaults.conf.
    """
    return SparkSession.builder.appName(app_name).getOrCreate()
