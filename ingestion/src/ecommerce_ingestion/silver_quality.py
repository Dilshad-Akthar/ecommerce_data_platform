from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def validate_product_catalogue(df: DataFrame) -> DataFrame:
    """Validate records and capture explicit rejection reasons."""

    required_columns = [
        "product_id",
        "title",
        "final_price",
        "currency",
        "category",
    ]

    reasons = []

    for column in required_columns:
        missing = (
            F.col(column).isNull()
            | (F.trim(F.col(column).cast("string")) == "")
        )
        reasons.append(
            F.when(missing, F.lit(f"MISSING_{column.upper()}"))
        )

    reasons.extend([
        F.when(
            F.col("final_price").isNull(),
            F.lit("INVALID_FINAL_PRICE"),
        ),
        F.when(
            F.col("final_price") < 0,
            F.lit("NEGATIVE_FINAL_PRICE"),
        ),
        F.when(
            F.col("rating").isNotNull()
            & ((F.col("rating") < 0) | (F.col("rating") > 5)),
            F.lit("INVALID_RATING"),
        ),
    ])

    reason_array = F.filter(
        F.array(*reasons),
        lambda x: x.isNotNull(),
    )

    return (
        df
        .withColumn("quality_reason", F.concat_ws(", ", reason_array))
        .withColumn(
            "quality_status",
            F.when(F.size(reason_array) > 0, "INVALID")
             .otherwise("VALID"),
        )
    )
