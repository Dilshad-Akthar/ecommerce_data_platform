"""Bronze ingestion for the product catalogue CSV: Auto Loader, append-only, explicit schema."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
from ecommerce_ingestion.audit import write_batch_audit

# Schema contract: the 24 source columns, all strings (Bronze stays raw).
EXPECTED_COLUMNS = [
    "product_id", "title", "product_description", "rating", "ratings_count",
    "initial_price", "discount", "final_price", "currency", "images",
    "delivery_options", "product_details", "breadcrumbs", "product_specifications",
    "amount_of_stars", "what_customers_said", "seller_name", "sizes", "videos",
    "seller_information", "variations", "best_offer", "more_offers", "category",
]
SOURCE_SCHEMA = StructType([StructField(c, StringType(), True) for c in EXPECTED_COLUMNS])


def read_stream(spark: SparkSession, source_path: str) -> DataFrame:
    """Incremental file discovery with Auto Loader. Malformed or extra data lands in _rescued_data."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("multiLine", "true")
        .option("quote", '"')
        .option("escape", '"')
        .schema(SOURCE_SCHEMA)
        .load(source_path)
    )


def add_metadata(df: DataFrame, batch_id: str) -> DataFrame:
    """Lineage columns. Source columns are untouched."""
    return (
        df.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(batch_id))
    )


def ingest_product_catalogue(
    spark: SparkSession, source_path: str, checkpoint_path: str, target_table: str, batch_id: str
) -> None:
    """Append-only Bronze load. Reruns skip files already processed (tracked by the checkpoint)."""
    df = add_metadata(read_stream(spark, source_path), batch_id)
    query = (
        df.writeStream.format("delta")
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .toTable(target_table)
    )
    query.awaitTermination()
    bronze_count = (
        spark.read.table(target_table)
        .filter(F.col("_batch_id") == batch_id)
        .count()
    )

    write_batch_audit(
        spark, batch_id, "BRONZE",
        source_path, target_table,
        bronze_count, None, None, bronze_count,
    )