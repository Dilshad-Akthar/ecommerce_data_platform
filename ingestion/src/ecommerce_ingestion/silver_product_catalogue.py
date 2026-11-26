
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform_product_catalogue(df: DataFrame) -> DataFrame:
    """Clean and standardize product catalogue data for Silver."""

    df = df.withColumn(
        "final_price",
        F.regexp_replace(
            F.col("final_price"),
            r'["₹,]',
            ""
        ).cast("decimal(10,2)")
    )

    df = df.withColumn(
        "initial_price",
        F.regexp_replace(
            F.col("initial_price"),
            r'["₹,]',
            ""
        ).cast("decimal(10,2)")
    )

    df = df.withColumn(
        "discount",
        F.col("discount").cast("integer")
    )

    df = df.withColumn(
        "rating",
        F.col("rating").cast("decimal(3,2)")
    )

    df = df.withColumn(
        "ratings_count",
        F.col("ratings_count").cast("long")
    )

    text_columns = [
        "product_id",
        "title",
        "product_description",
        "currency",
        "category",
        "seller_name",
    ]

    for column in text_columns:
        df = df.withColumn(
            column,
            F.when(
                F.trim(F.col(column)) == "",
                None
            ).otherwise(F.trim(F.col(column)))
        )
    return df
