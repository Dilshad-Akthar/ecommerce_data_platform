
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from ecommerce_ingestion.gold_product_catalogue import (
    transform_gold_product_catalogue,
)


def run_gold_pipeline(
    spark: SparkSession,
    source_table: str,
    target_table: str,
    batch_id: str,
) -> None:
    """Incrementally synchronize Gold with changed Silver products."""

    changed_df = (
        spark.read.table(source_table)
        .filter(F.col("_batch_id") == batch_id)
        .filter(F.col("product_id").isNotNull())
    )

    if not changed_df.take(1):
        print(f"No changed Silver records for batch: {batch_id}")
        return

    # Silver guarantees one row per product_id.
    valid_df = transform_gold_product_catalogue(changed_df)

    gold_columns = valid_df.columns

    # Keep invalid records in the merge source so existing
    # Gold records can be deleted when their Silver status changes.
    merge_source = (
        changed_df.select("product_id", "quality_status")
        .join(valid_df, "product_id", "left")
    )

    target_schema = target_table.rsplit(".", 1)[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_schema}")

    if not spark.catalog.tableExists(target_table):
        (
            valid_df.limit(0)
            .write.format("delta")
            .mode("overwrite")
            .saveAsTable(target_table)
        )

    delta_table = DeltaTable.forName(spark, target_table)

    update_mapping = {
        column: f"source.`{column}`"
        for column in gold_columns
    }

    (
        delta_table.alias("target")
        .merge(
            merge_source.alias("source"),
            "target.product_id = source.product_id",
        )
        .whenMatchedDelete(
            condition="source.quality_status != 'VALID'"
        )
        .whenMatchedUpdate(
            condition="source.quality_status = 'VALID'",
            set=update_mapping,
        )
        .whenNotMatchedInsert(
            condition="source.quality_status = 'VALID'",
            values=update_mapping,
        )
        .execute()
    )

    print(
        f"Gold incremental merge completed: "
        f"{target_table}, batch_id={batch_id}"
    )
