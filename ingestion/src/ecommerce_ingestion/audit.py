from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType
)


def write_batch_audit(
    spark: SparkSession,
    batch_id: str,
    layer: str,
    source_table: str,
    target_table: str,
    input_count: int,
    valid_count: int,
    invalid_count: int,
    processed_count: int,
) -> None:
    """Append batch-level pipeline metrics to Unity Catalog."""

    catalog = target_table.split(".")[0]
    audit_table = f"{catalog}.audit.pipeline_batch_audit"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.audit")

    schema = StructType([
        StructField("batch_id", StringType(), False),
        StructField("layer", StringType(), False),
        StructField("source_table", StringType(), True),
        StructField("target_table", StringType(), False),
        StructField("input_count", LongType(), True),
        StructField("valid_count", LongType(), True),
        StructField("invalid_count", LongType(), True),
        StructField("processed_count", LongType(), True),
    ])

    data = [(
        batch_id,
        layer,
        source_table,
        target_table,
        input_count,
        valid_count,
        invalid_count,
        processed_count,
    )]

    (
        spark.createDataFrame(data, schema)
        .withColumn("recorded_at", F.current_timestamp())
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(audit_table)
    )
