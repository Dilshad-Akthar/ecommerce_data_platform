
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def validate_product_catalogue(df: DataFrame) -> DataFrame:
    """Identify product catalogue records that fail Silver quality rules."""

    required_columns = [
        "product_id",
        "title",
        "final_price",
        "currency",
        "category",
    ]

    missing_required_fields = F.lit(False)

    for column in required_columns:
        missing_required_fields = (
            missing_required_fields
            | F.col(column).isNull()
            | (F.trim(F.col(column).cast("string")) == "")
        )

    invalid_price = (
        F.col("final_price").isNull()
        | (F.col("final_price") < 0)
    )

    invalid_rating = (
        F.col("rating").isNotNull()
        & (
            (F.col("rating") < 0)
            | (F.col("rating") > 5)
        )
    )

    return df.withColumn(
        "quality_status",
        F.when(
            missing_required_fields | invalid_price | invalid_rating,
            "INVALID",
        ).otherwise("VALID"),
    )
