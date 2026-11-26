
import os
from decimal import Decimal

os.environ.setdefault("GRPC_DNS_RESOLVER", "native")

from databricks.connect import DatabricksSession

from ecommerce_ingestion.silver_product_catalogue import (
    transform_product_catalogue,
)


def test_transform_product_catalogue():
    spark = (
        DatabricksSession.builder
        .profile("ecommerce-dev")
        .serverless(True)
        .getOrCreate()
    )

    source_df = spark.createDataFrame(
        [
            (
                '"""₹3,995.00"""', "3995", "58", "3.8", "15",
                " 8376765 ", " Test Product ", " Description ",
                " INR ", " backpacks ", " Seller A "
            ),
            (
                '"""₹1,399.00"""', "1399", None, "4.5", "42",
                "9136281", "  ", " Description B ",
                "INR", "bath-robe", ""
            ),
        ],
        [
            "final_price",
            "initial_price",
            "discount",
            "rating",
            "ratings_count",
            "product_id",
            "title",
            "product_description",
            "currency",
            "category",
            "seller_name",
        ],
    )

    result = transform_product_catalogue(source_df)
    rows = result.collect()

    assert rows[0]["final_price"] == Decimal("3995.00")
    assert rows[0]["initial_price"] == Decimal("3995.00")
    assert rows[0]["discount"] == 58
    assert rows[0]["rating"] == Decimal("3.80")
    assert rows[0]["ratings_count"] == 15

    assert rows[1]["final_price"] == Decimal("1399.00")
    assert rows[1]["discount"] is None
    assert rows[0]["product_id"] == "8376765"
    assert rows[0]["title"] == "Test Product"
    assert rows[0]["currency"] == "INR"
    assert rows[1]["title"] is None
    assert rows[1]["seller_name"] is None
