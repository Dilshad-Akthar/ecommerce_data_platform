
from pyspark.sql import SparkSession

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
) -> None:
    """Build and write the Silver product catalogue."""

    source_df = spark.read.table(source_table)

    silver_df = transform_product_catalogue(source_df)
    silver_df = validate_product_catalogue(silver_df)

    target_schema = target_table.rsplit(".", 1)[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_schema}")

    (
        silver_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    print(f"Silver pipeline completed: {target_table}")
