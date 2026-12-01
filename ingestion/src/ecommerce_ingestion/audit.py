
from delta.tables import DeltaTable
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
    """Idempotently upsert batch-level pipeline metrics."""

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
        batch_id, layer, source_table, target_table,
        input_count, valid_count, invalid_count, processed_count,
    )]

    audit_df = (
        spark.createDataFrame(data, schema)
        .withColumn("recorded_at", F.current_timestamp())
    )

    if not spark.catalog.tableExists(audit_table):
        audit_df.write.format("delta").mode("overwrite").saveAsTable(audit_table)
    else:
        (
            DeltaTable.forName(spark, audit_table)
            .alias("target")
            .merge(
                audit_df.alias("source"),
                """
                target.batch_id = source.batch_id
                AND target.layer = source.layer
                """,
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
