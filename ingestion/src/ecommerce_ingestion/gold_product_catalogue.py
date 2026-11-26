
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform_gold_product_catalogue(df: DataFrame) -> DataFrame:
    """Create a curated Gold catalogue from valid Silver records."""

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

    return (
        df.filter(F.col("quality_status") == "VALID")
        .select(*gold_columns)
    )
