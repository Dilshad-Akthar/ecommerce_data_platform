from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from ecommerce_ingestion.audit import write_batch_audit
from ecommerce_ingestion.silver_product_catalogue import transform_product_catalogue
from ecommerce_ingestion.silver_quality import validate_product_catalogue


def run_silver_pipeline(
    spark: SparkSession,
    source_table: str,
    target_table: str,
    batch_id: str,
) -> None:

    source_df = (
        spark.read.table(source_table)
        .filter(F.col("_batch_id") == batch_id)
    )

    input_count = source_df.count()

    if input_count == 0:
        write_batch_audit(
            spark, batch_id, "SILVER",
            source_table, target_table, 0, 0, 0, 0,
        )
        print(f"No Bronze records found for batch: {batch_id}")
        return

    silver_df = validate_product_catalogue(
        transform_product_catalogue(source_df)
    ).dropDuplicates()

    if silver_df.filter(F.col("product_id").isNull()).take(1):
        raise ValueError(f"Null product_id found in batch {batch_id}")

    duplicate_keys = (
        silver_df.groupBy("product_id")
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicate_keys.take(1):
        raise ValueError(f"Conflicting product_id values in batch {batch_id}")

    valid_df = silver_df.filter(F.col("quality_status") == "VALID")
    invalid_df = (
        silver_df
        .filter(F.col("quality_status") == "INVALID")
        .withColumn("_quarantined_at", F.current_timestamp())
    )

    valid_count = valid_df.count()
    invalid_count = invalid_df.count()
    processed_count = silver_df.count()

    # Ensure Silver schema exists.
    target_schema = target_table.rsplit(".", 1)[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_schema}")

    # Create or evolve Silver table for quality_reason.
    if not spark.catalog.tableExists(target_table):
        (
            silver_df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(target_table)
        )
    else:
        target_columns = spark.read.table(target_table).columns

        if "quality_reason" not in target_columns:
            spark.sql(
                f"ALTER TABLE {target_table} "
                "ADD COLUMNS (quality_reason STRING)"
            )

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

    # Write invalid records to the quarantine table.
    catalog = target_table.split(".")[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.audit")

    quarantine_table = f"{catalog}.audit.product_catalogue_quarantine"

    if invalid_count > 0:
        if not spark.catalog.tableExists(quarantine_table):
            (
                invalid_df.write
                .format("delta")
                .mode("overwrite")
                .saveAsTable(quarantine_table)
            )
        else:
            quarantine_delta = DeltaTable.forName(
                spark, quarantine_table
            )

            (
                quarantine_delta.alias("target")
                .merge(
                    invalid_df.alias("source"),
                    """
                    target.product_id = source.product_id
                    AND target._batch_id = source._batch_id
                    """,
                )
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )

    # Record batch-level metrics.
    write_batch_audit(
        spark, batch_id, "SILVER",
        source_table, target_table,
        input_count, valid_count, invalid_count, processed_count,
    )

    print(
        f"Silver completed: {batch_id} | "
        f"Valid: {valid_count} | Invalid: {invalid_count}"
    )
