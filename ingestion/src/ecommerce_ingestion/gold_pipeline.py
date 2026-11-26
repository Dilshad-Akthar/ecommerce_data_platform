
from pyspark.sql import SparkSession

from ecommerce_ingestion.gold_product_catalogue import (
    transform_gold_product_catalogue,
)


def run_gold_pipeline(
    spark: SparkSession,
    source_table: str,
    target_table: str,
) -> None:
    """Build and write the Gold product catalogue."""

    source_df = spark.read.table(source_table)

    gold_df = transform_gold_product_catalogue(source_df)

    target_schema = target_table.rsplit(".", 1)[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_schema}")

    (
        gold_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    print(f"Gold pipeline completed: {target_table}")
