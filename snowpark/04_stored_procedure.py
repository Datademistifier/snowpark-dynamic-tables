# =============================================================
# FILE: snowpark/04_stored_procedure.py
# PURPOSE: Deploy the full scoring pipeline as a Snowflake
#          Stored Procedure — callable from SQL or a Task
# =============================================================

from snowflake.snowpark import Session
from snowflake.snowpark import functions as F
from utils.snowpark_session import get_session


# =============================================================
# The stored procedure function
# This exact function gets deployed to Snowflake and runs there
# =============================================================
def run_scoring_pipeline(session: Session) -> str:
    """
    Full scoring pipeline as a stored procedure.
    Callable with: CALL RUN_CHURN_SCORING_PIPELINE();
    """

    results = []

    try:
        # Step 1: Rebuild features from latest CLEAN_ORDERS data
        orders_df = session.table("RETAIL_PIPELINE.ORDERS.CLEAN_ORDERS")
        row_count = orders_df.count()
        results.append(f"Source orders: {row_count}")

        ref_date = F.to_date(F.lit("2024-04-01"))

        customer_features = orders_df.group_by("CUSTOMER_ID").agg(
            F.datediff("day", F.max("ORDER_DATE"), ref_date).alias("DAYS_SINCE_LAST_ORDER"),
            F.count("ORDER_ID").alias("TOTAL_ORDERS"),
            F.countDistinct("PRODUCT_ID").alias("UNIQUE_PRODUCTS_ORDERED"),
            F.sum("ORDER_TOTAL").alias("LIFETIME_VALUE"),
            F.avg("ORDER_TOTAL").alias("AVG_ORDER_VALUE"),
            F.min("ORDER_TOTAL").alias("MIN_ORDER_VALUE"),
            F.max("ORDER_TOTAL").alias("MAX_ORDER_VALUE"),
            F.datediff("day", F.min("ORDER_DATE"), F.max("ORDER_DATE")).alias("CUSTOMER_TENURE_DAYS"),
            F.countDistinct("CATEGORY").alias("UNIQUE_CATEGORIES"),
            F.sum(F.when(F.col("STATUS") == "CANCELLED", 1).otherwise(0)).alias("CANCELLED_ORDERS"),
            F.max("SHIPPING_STATE").alias("SHIPPING_STATE"),
        ).with_column(
            "CANCELLATION_RATE",
            F.round(F.col("CANCELLED_ORDERS") / F.col("TOTAL_ORDERS"), 2)
        ).with_column(
            "ORDER_FREQUENCY_SCORE",
            F.when(F.col("TOTAL_ORDERS") >= 5, 3)
             .when(F.col("TOTAL_ORDERS") >= 2, 2)
             .otherwise(1)
        ).with_column(
            "VALUE_SEGMENT",
            F.when(F.col("LIFETIME_VALUE") >= 500, "High")
             .when(F.col("LIFETIME_VALUE") >= 200, "Medium")
             .otherwise("Low")
        ).with_column(
            "IS_CHURNED",
            F.when(F.col("DAYS_SINCE_LAST_ORDER") > 30, 1).otherwise(0)
        )

        customer_features.write.mode("overwrite").save_as_table(
            "RETAIL_PIPELINE.SNOWPARK_ML.CUSTOMER_FEATURES"
        )
        feature_count = customer_features.count()
        results.append(f"Features built: {feature_count} customers")

        # Step 2: Score with UDFs
        features_df = session.table("RETAIL_PIPELINE.SNOWPARK_ML.CUSTOMER_FEATURES")
        scored_df = features_df.with_column(
            "CHURN_RISK_SCORE",
            F.call_udf("udf_churn_risk_score",
                F.col("DAYS_SINCE_LAST_ORDER"), F.col("TOTAL_ORDERS"),
                F.col("LIFETIME_VALUE"),         F.col("CANCELLATION_RATE")
            )
        ).with_column(
            "CHURN_RISK_LABEL",
            F.call_udf("udf_churn_risk_label", F.col("CHURN_RISK_SCORE"))
        ).with_column("SCORED_AT", F.current_timestamp())

        scored_df.write.mode("overwrite").save_as_table(
            "RETAIL_PIPELINE.SNOWPARK_ML.CUSTOMER_CHURN_SCORES"
        )
        score_count = scored_df.count()
        results.append(f"Customers scored: {score_count}")

        return " | ".join(results) + " | STATUS: SUCCESS"

    except Exception as e:
        return f"Pipeline failed: {str(e)} | STATUS: ERROR"


# =============================================================
# Deploy the function as a Snowflake Stored Procedure
# =============================================================
def deploy_stored_procedure(session: Session) -> None:

    session.sproc.register(
        func=run_scoring_pipeline,
        name="RUN_CHURN_SCORING_PIPELINE",
        is_permanent=True,
        stage_location="@RETAIL_PIPELINE.SNOWPARK_ML.UDF_STAGE",
        replace=True,
        packages=["snowflake-snowpark-python"],
        return_type="string",
        comment="Full churn scoring pipeline — call with CALL RUN_CHURN_SCORING_PIPELINE()"
    )

    print("✅ Stored procedure RUN_CHURN_SCORING_PIPELINE deployed")
    print("\nTo run from SQL:")
    print("  CALL RUN_CHURN_SCORING_PIPELINE();")
    print("\nTo schedule with a Task:")
    print("  CREATE TASK DAILY_CHURN_SCORING")
    print("    WAREHOUSE = PROCESS_WH")
    print("    SCHEDULE  = 'USING CRON 0 6 * * * UTC'")
    print("  AS CALL RUN_CHURN_SCORING_PIPELINE();")

    # Test it immediately
    print("\nTesting stored procedure...")
    result = session.sql("CALL RUN_CHURN_SCORING_PIPELINE()").collect()
    print(f"Result: {result[0][0]}")


if __name__ == "__main__":
    session = get_session()
    try:
        deploy_stored_procedure(session)
    except Exception as e:
        print(f"Error: {e}")
        raise
    finally:
        session.close()
