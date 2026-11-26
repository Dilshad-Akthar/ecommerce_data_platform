
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from ecommerce_ingestion.silver_product_catalogue import (
    transform_product_catalogue,
)
from ecommerce_ingestion.silver_quality import (
    validate_product_catalogue,
)


def run_silver_pipeline(
    spark: SparkSession,
    source_table: str,
    target_table: str,
    batch_id: str,
) -> None:
    """Incrementally process one Bronze ingestion batch into Silver."""

    source_df = (
        spark.read.table(source_table)
        .filter(F.col("_batch_id") == batch_id)
    )

    if not source_df.take(1):
        print(f"No Bronze records found for batch: {batch_id}")
        return

    silver_df = validate_product_catalogue(
        transform_product_catalogue(source_df)
    )

    # Exact duplicate records can safely be removed.
    silver_df = silver_df.dropDuplicates()

    # A null key cannot be safely upserted using product_id.
    if silver_df.filter(F.col("product_id").isNull()).take(1):
        raise ValueError(
            f"Batch {batch_id} contains records with null product_id. "
            "Cannot safely MERGE these records into Silver."
        )

    # Conflicting records for the same key have no reliable
    # source precedence, so fail instead of choosing arbitrarily.
    duplicate_keys = (
        silver_df.groupBy("product_id")
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicate_keys.take(1):
        raise ValueError(
            f"Batch {batch_id} contains conflicting records "
            "for the same product_id. Resolve duplicates in the source."
        )

    target_schema = target_table.rsplit(".", 1)[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_schema}")

    if not spark.catalog.tableExists(target_table):
        (
            silver_df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(target_table)
        )
        print(f"Silver initial load completed: {target_table}")
        return

    delta_table = DeltaTable.forName(spark, target_table)

    (
        delta_table.alias("target")
        .merge(
            silver_df.alias("source"),
            "target.product_id = source.product_id",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(
        f"Silver incremental merge completed: "
        f"{target_table}, batch_id={batch_id}"
    )
