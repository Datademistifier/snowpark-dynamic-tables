# =============================================================
# FILE: snowpark/01_feature_engineering.py
# PURPOSE: Build customer features using Snowpark DataFrames
# All transformations run INSIDE Snowflake — no data extracted
# =============================================================

from snowflake.snowpark import Session
from snowflake.snowpark import functions as F
from snowflake.snowpark.window import Window
from utils.snowpark_session import get_session
import sys

def build_customer_features(session: Session) -> None:
    """
    Build a feature table for churn prediction.
    Uses Snowpark DataFrames — all pushes down to Snowflake SQL.
    """

    print("Building customer features with Snowpark...")

    # ── Load source data ────────────────────────────────────
    orders_df = session.table("RETAIL_PIPELINE.ORDERS.CLEAN_ORDERS")

    print(f"Source rows: {orders_df.count()}")
    orders_df.printSchema()

    # ── Feature engineering with Snowpark DataFrames ────────
    # Reference date for recency calculations
    ref_date = F.to_date(F.lit("2024-04-01"))

    customer_features = orders_df.group_by("CUSTOMER_ID").agg(

        # Recency — days since last order
        F.datediff("day",
            F.max("ORDER_DATE"),
            ref_date
        ).alias("DAYS_SINCE_LAST_ORDER"),

        # Frequency
        F.count("ORDER_ID").alias("TOTAL_ORDERS"),
        F.countDistinct("PRODUCT_ID").alias("UNIQUE_PRODUCTS_ORDERED"),

        # Monetary
        F.sum("ORDER_TOTAL").alias("LIFETIME_VALUE"),
        F.avg("ORDER_TOTAL").alias("AVG_ORDER_VALUE"),
        F.min("ORDER_TOTAL").alias("MIN_ORDER_VALUE"),
        F.max("ORDER_TOTAL").alias("MAX_ORDER_VALUE"),

        # Tenure
        F.datediff("day",
            F.min("ORDER_DATE"),
            F.max("ORDER_DATE")
        ).alias("CUSTOMER_TENURE_DAYS"),

        # Category diversity
        F.countDistinct("CATEGORY").alias("UNIQUE_CATEGORIES"),

        # Cancellation rate
        F.sum(
            F.when(F.col("STATUS") == F.lit("CANCELLED"), F.lit(1)).otherwise(F.lit(0))
        ).alias("CANCELLED_ORDERS"),

        # Last known state
        F.max("SHIPPING_STATE").alias("SHIPPING_STATE"),

    )

    # ── Derived features ─────────────────────────────────────
    customer_features = customer_features.with_column(
        "CANCELLATION_RATE",
        F.round(
            F.col("CANCELLED_ORDERS") / F.col("TOTAL_ORDERS"), 2
        )
    ).with_column(
        "ORDER_FREQUENCY_SCORE",
        F.when(F.col("TOTAL_ORDERS") >= 5, F.lit(3))
         .when(F.col("TOTAL_ORDERS") >= 2, F.lit(2))
         .otherwise(F.lit(1))
    ).with_column(
        "VALUE_SEGMENT",
        F.when(F.col("LIFETIME_VALUE") >= 500, F.lit("High"))
         .when(F.col("LIFETIME_VALUE") >= 200, F.lit("Medium"))
         .otherwise(F.lit("Low"))
    ).with_column(
        # Simple churn label: not ordered in 30+ days = churned (for demo)
        "IS_CHURNED",
        F.when(F.col("DAYS_SINCE_LAST_ORDER") > 30, F.lit(1))
         .otherwise(F.lit(0))
    )

    # ── Show sample output ───────────────────────────────────
    print("\nSample feature output:")
    customer_features.show(5)

    print(f"\nTotal customers with features: {customer_features.count()}")

    # ── Write to Snowflake table ─────────────────────────────
    customer_features.write.mode("overwrite").save_as_table(
        "RETAIL_PIPELINE.SNOWPARK_ML.CUSTOMER_FEATURES"
    )

    print("✅ CUSTOMER_FEATURES table created successfully")

    # ── Verify ───────────────────────────────────────────────
    result = session.table("RETAIL_PIPELINE.SNOWPARK_ML.CUSTOMER_FEATURES")
    print(f"\nVerification — rows in CUSTOMER_FEATURES: {result.count()}")
    result.select(
        "CUSTOMER_ID", "DAYS_SINCE_LAST_ORDER", "TOTAL_ORDERS",
        "LIFETIME_VALUE", "VALUE_SEGMENT", "IS_CHURNED"
    ).show(10)


if __name__ == "__main__":
    session = get_session()
    try:
        build_customer_features(session)
    except Exception as e:
        print(f"Error: {e}")
        sys.exit(1)
    finally:
        session.close()
