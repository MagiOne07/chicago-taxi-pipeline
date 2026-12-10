"""Generic, contract-driven bronze -> silver transformation.

Steps: read raw strings -> trim/blank-to-null -> cast to contract types -> derived columns ->
validate (casts, nullability, rules) -> quarantine failures -> deduplicate -> write.
Only built-in Spark functions are used (no Python UDF), so executors need no Python code.
"""
import logging
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from taxi_pipeline.config import lake_path
from taxi_pipeline.data_contract import Contract

log = logging.getLogger(__name__)

RAW = "__raw_"


@dataclass
class TransformResult:
    silver: DataFrame
    quarantine: DataFrame


def read_source(spark: SparkSession, contract: Contract, period: str) -> DataFrame:
    """Read the bronze partition with an explicit all-string schema built from the contract."""
    fields = {c.source: StructField(c.source, StringType(), True) for c in contract.columns}
    path = lake_path(contract.source.layer, contract.source.dataset, f"period={period}", "*.jsonl.gz")
    return spark.read.schema(StructType(list(fields.values()))).json(path)


def _raw_expr(column):
    value = F.col(f"`{column.source}`").cast("string")
    if column.trim or column.type != "string":
        value = F.trim(value)
        value = F.when(value == "", F.lit(None)).otherwise(value)
    return value


def _cast_expr(column, raw):
    if column.type == "timestamp":
        return F.to_timestamp(raw, column.format) if column.format else raw.cast("timestamp")
    if column.type == "date":
        return F.to_date(raw, column.format) if column.format else raw.cast("date")
    return raw.cast(column.type)


def transform(df: DataFrame, contract: Contract, period: str) -> TransformResult:
    cols = contract.columns

    raw = df.select(*[_raw_expr(c).alias(RAW + c.name) for c in cols])
    typed = raw.select(
        *[F.col(RAW + c.name) for c in cols],
        *[_cast_expr(c, F.col(RAW + c.name)).alias(c.name) for c in cols],
    )
    for d in contract.derived_columns:
        typed = typed.withColumn(d.name, F.expr(d.expr).cast(d.type))

    checks = []
    for c in cols:
        raw_c, value = F.col(RAW + c.name), F.col(c.name)
        checks.append(F.when(raw_c.isNotNull() & value.isNull(), F.lit(f"cast_error:{c.name}")))
        if not c.nullable:
            checks.append(F.when(raw_c.isNull(), F.lit(f"null_violation:{c.name}")))
    for d in contract.derived_columns:
        if not d.nullable:
            checks.append(F.when(F.col(d.name).isNull(), F.lit(f"null_violation:{d.name}")))
    for rule in contract.rules:
        checks.append(F.when(~F.coalesce(F.expr(rule.expr), F.lit(True)), F.lit(f"rule_failed:{rule.name}")))

    flagged = typed.withColumn("_errors", F.filter(F.array(*checks), lambda e: e.isNotNull())).persist()

    raw_names = [RAW + c.name for c in cols]
    valid = flagged.filter(F.size("_errors") == 0).drop("_errors", *raw_names)
    quarantine = (
        flagged.filter(F.size("_errors") > 0)
        .select(*[F.col(RAW + c.name).alias(c.name) for c in cols], "_errors")
        .withColumn("_source_period", F.lit(period))
        .withColumn("_quarantined_at", F.current_timestamp())
    )

    if contract.dedup_keys:
        order = [F.col(col).asc() if asc else F.col(col).desc() for col, asc in contract.dedup_order_by]
        window = Window.partitionBy(*contract.dedup_keys).orderBy(*(order or [F.col(k) for k in contract.dedup_keys]))
        valid = valid.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")

    silver = valid.withColumn("_source_period", F.lit(period)).withColumn("_ingested_at", F.current_timestamp())
    return TransformResult(silver=silver, quarantine=quarantine)


def run(spark: SparkSession, contract: Contract, period: str) -> dict:
    """Read, transform, enforce the quality gate and write silver + quarantine. Returns metrics."""
    source = read_source(spark, contract, period)
    input_rows = source.count()
    if input_rows == 0:
        raise RuntimeError(f"No bronze rows found for period {period}")

    result = transform(source, contract, period)
    silver = result.silver.persist()
    silver_rows = silver.count()
    quarantined = result.quarantine.count()
    ratio = quarantined / input_rows
    metrics = {
        "input_rows": input_rows,
        "silver_rows": silver_rows,
        "quarantined_rows": quarantined,
        "duplicates_removed": input_rows - quarantined - silver_rows,
        "quarantine_ratio": round(ratio, 4),
    }
    log.info("bronze_to_silver metrics: %s", metrics)

    if ratio > contract.max_quarantine_ratio:
        raise RuntimeError(
            f"Quarantine ratio {ratio:.2%} exceeds contract limit {contract.max_quarantine_ratio:.2%}; "
            "nothing was written to silver"
        )

    # Delta tables. Dynamic partition overwrite (spark-defaults.conf) only replaces the partitions written here.
    (
        silver.write.format("delta")
        .mode("overwrite")
        .partitionBy(*contract.target.partition_by)
        .save(lake_path(contract.target.layer, contract.target.dataset))
    )
    (
        result.quarantine.write.format("delta")
        .mode("overwrite")
        .partitionBy("_source_period")
        .save(lake_path(contract.quarantine.layer, contract.quarantine.dataset))
    )
    return metrics
