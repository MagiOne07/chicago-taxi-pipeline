"""Silver -> gold: BI-ready aggregates, partitioned by trip_month (idempotent per period)."""
import logging

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from taxi_pipeline.config import lake_path

log = logging.getLogger(__name__)

TOP_ZONES = 10


def daily_kpis(trips: DataFrame) -> DataFrame:
    """Revenue, volume and average duration/distance per day."""
    return (
        trips.groupBy("trip_month", "trip_start_date")
        .agg(
            F.count("*").alias("trips"),
            F.sum("trip_total").alias("total_revenue"),
            F.sum("fare").alias("total_fare"),
            F.sum("tips").alias("total_tips"),
            F.round(F.avg("trip_total"), 2).alias("avg_trip_total"),
            F.round(F.avg("trip_duration_minutes"), 2).alias("avg_trip_duration_minutes"),
            F.round(F.avg("trip_miles"), 2).alias("avg_trip_miles"),
        )
        .orderBy("trip_start_date")
    )


def top_pickup_zones(trips: DataFrame) -> DataFrame:
    """Top pickup community areas of the month by number of trips."""
    ranked = Window.partitionBy("trip_month").orderBy(F.col("trips").desc(), F.col("pickup_community_area"))
    return (
        trips.filter(F.col("pickup_community_area").isNotNull())
        .groupBy("trip_month", "pickup_community_area")
        .agg(F.count("*").alias("trips"), F.sum("trip_total").alias("total_revenue"))
        .withColumn("rank", F.row_number().over(ranked))
        .filter(F.col("rank") <= TOP_ZONES)
    )


def revenue_by_payment_type(trips: DataFrame) -> DataFrame:
    return trips.groupBy("trip_month", "payment_type").agg(
        F.count("*").alias("trips"),
        F.sum("trip_total").alias("total_revenue"),
        F.round(F.avg("tips"), 2).alias("avg_tip"),
    )


GOLD_TABLES = {
    "daily_kpis": daily_kpis,
    "top_pickup_zones": top_pickup_zones,
    "revenue_by_payment_type": revenue_by_payment_type,
}


def run(spark: SparkSession, period: str, silver_dataset: str = "taxi_trips") -> dict:
    silver = spark.read.format("delta").load(lake_path("silver", silver_dataset))
    trips = silver.filter(F.col("trip_month") == period).persist()
    if trips.isEmpty():
        raise RuntimeError(f"No silver rows found for period {period}")

    counts = {}
    for name, build in GOLD_TABLES.items():
        table = build(trips).persist()
        table.write.format("delta").mode("overwrite").partitionBy("trip_month").save(lake_path("gold", name))
        counts[name] = table.count()
    log.info("silver_to_gold rows written: %s", counts)
    return counts
