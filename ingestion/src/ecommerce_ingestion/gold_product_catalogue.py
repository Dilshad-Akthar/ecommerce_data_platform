
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def transform_gold_product_catalogue(df: DataFrame) -> DataFrame:
    """Create a curated Gold catalogue from valid Silver records."""

    valid_df = df.filter(F.col("quality_status") == "VALID")

    window = (
        Window
        .partitionBy("product_id")
        .orderBy(
            F.col("_ingested_at").desc_nulls_last(),
            F.col("_batch_id").desc_nulls_last(),
            F.col("_source_file").desc_nulls_last(),
        )
    )

    deduplicated_df = (
        valid_df
        .withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

    gold_columns = [
        "product_id",
        "title",
        "product_description",
        "category",
        "seller_name",
        "currency",
        "initial_price",
        "final_price",
        "discount",
        "rating",
        "ratings_count",
        "images",
        "delivery_options",
        "product_details",
        "breadcrumbs",
        "product_specifications",
        "amount_of_stars",
        "what_customers_said",
        "sizes",
        "videos",
        "seller_information",
        "variations",
        "best_offer",
        "more_offers",
        "_source_file",
        "_ingested_at",
        "_batch_id",
    ]

    return deduplicated_df.select(*gold_columns)
