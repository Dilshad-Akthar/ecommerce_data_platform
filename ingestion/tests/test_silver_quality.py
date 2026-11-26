
import os
from databricks.connect import DatabricksSession

os.environ.setdefault("GRPC_DNS_RESOLVER", "native")

from ecommerce_ingestion.silver_quality import (
    validate_product_catalogue,
)


def test_validate_product_catalogue():
    spark = (
        DatabricksSession.builder
        .profile("ecommerce-dev")
        .serverless(True)
        .getOrCreate()
    )

    source_df = spark.createDataFrame(
        [
            ("101", "Valid Product", 999.0, "INR", "Shoes", 4.5),
            ("102", None, 499.0, "INR", "Shoes", 4.0),
            ("103", "Negative Price", -10.0, "INR", "Shoes", 3.0),
            ("104", "Invalid Rating", 100.0, "INR", "Shoes", 6.0),
        ],
        [
            "product_id",
            "title",
            "final_price",
            "currency",
            "category",
            "rating",
        ],
    )

    result = validate_product_catalogue(source_df)
    rows = result.collect()

    assert [row["quality_status"] for row in rows] == [
        "VALID",
        "INVALID",
        "INVALID",
        "INVALID",
    ]
