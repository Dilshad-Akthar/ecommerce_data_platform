from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from ecommerce_ingestion.audit import write_batch_audit
from ecommerce_ingestion.gold_product_catalogue import (
    transform_gold_product_catalogue,
)


def run_gold_pipeline(
    spark: SparkSession,
    source_table: str,
    target_table: str,
    batch_id: str,
) -> None:

    changed_df = (
        spark.read.table(source_table)
        .filter(F.col("_batch_id") == batch_id)
        .filter(F.col("product_id").isNotNull())
    )

    input_count = changed_df.count()

    if input_count == 0:
        write_batch_audit(
            spark, batch_id, "GOLD",
            source_table, target_table, 0, 0, 0, 0,
        )
        print(f"No changed Silver records for batch: {batch_id}")
        return

    valid_df = transform_gold_product_catalogue(changed_df)
    gold_columns = valid_df.columns

    valid_count = valid_df.count()
    invalid_count = input_count - valid_count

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

    write_batch_audit(
        spark, batch_id, "GOLD",
        source_table, target_table,
        input_count, valid_count, invalid_count, input_count,
    )

    print(f"Gold completed for batch: {batch_id}")
