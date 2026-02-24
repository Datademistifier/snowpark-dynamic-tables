# =============================================================
# FILE: snowpark/03_score_customers.py
# PURPOSE: Score all customers using a Python UDF
# Demonstrates: UDFs, Vectorized UDFs, writing predictions back
# =============================================================

from snowflake.snowpark import Session
from snowflake.snowpark import functions as F
from snowflake.snowpark.types import FloatType, StringType, IntegerType
from utils.snowpark_session import get_session
import sys

FEATURE_COLS = [
    "DAYS_SINCE_LAST_ORDER", "TOTAL_ORDERS", "UNIQUE_PRODUCTS_ORDERED",
    "LIFETIME_VALUE", "AVG_ORDER_VALUE", "CUSTOMER_TENURE_DAYS",
    "UNIQUE_CATEGORIES", "CANCELLATION_RATE", "ORDER_FREQUENCY_SCORE"
]


def register_udfs(session: Session) -> None:
    """
    Register Python UDFs that run inside Snowflake.
    These become callable SQL functions after registration.
    """

    # ── UDF 1: Churn Risk Score (rule-based, no ML dependency) ──
    # A simpler scoring function using business rules
    @F.udf(
        name="udf_churn_risk_score",
        is_permanent=True,
        stage_location="@RETAIL_PIPELINE.SNOWPARK_ML.UDF_STAGE",
        replace=True,
        session=session,
        return_type=FloatType(),
        input_types=[IntegerType(), IntegerType(), FloatType(), FloatType()],
        comment="Calculates churn risk score 0-100 based on RFM signals"
    )
    def churn_risk_score(
        days_since_last_order: int,
        total_orders: int,
        lifetime_value: float,
        cancellation_rate: float
    ) -> float:
        """
        Rule-based churn risk score from 0 (low risk) to 100 (high risk).
        Higher score = more likely to churn.
        """
        score = 0.0

        # Recency score (0-40 points)
        if days_since_last_order > 60:
            score += 40
        elif days_since_last_order > 30:
            score += 25
        elif days_since_last_order > 14:
            score += 10
        else:
            score += 0

        # Frequency score (0-30 points) — low orders = higher risk
        if total_orders == 1:
            score += 30
        elif total_orders <= 3:
            score += 15
        else:
            score += 0

        # Monetary score (0-20 points) — low value = higher risk
        if lifetime_value < 50:
            score += 20
        elif lifetime_value < 150:
            score += 10
        else:
            score += 0

        # Cancellation penalty (0-10 points)
        score += min(cancellation_rate * 10, 10)

        return round(min(score, 100.0), 2)


    # ── UDF 2: Risk Label ────────────────────────────────────
    @F.udf(
        name="udf_churn_risk_label",
        is_permanent=True,
        stage_location="@RETAIL_PIPELINE.SNOWPARK_ML.UDF_STAGE",
        replace=True,
        session=session,
        return_type=StringType(),
        input_types=[FloatType()],
        comment="Converts numeric churn score to a human-readable risk label"
    )
    def churn_risk_label(score: float) -> str:
        if score >= 70:
            return "High Risk"
        elif score >= 40:
            return "Medium Risk"
        else:
            return "Low Risk"


    print("✅ UDFs registered: udf_churn_risk_score, udf_churn_risk_label")


def score_all_customers(session: Session) -> None:
    """Score all customers and write results to CUSTOMER_CHURN_SCORES."""

    print("Loading customer features...")
    features_df = session.table("RETAIL_PIPELINE.SNOWPARK_ML.CUSTOMER_FEATURES")

    print("Applying UDFs to score customers...")

    scored_df = features_df.with_column(
        "CHURN_RISK_SCORE",
        F.call_udf("udf_churn_risk_score",
            F.col("DAYS_SINCE_LAST_ORDER"),
            F.col("TOTAL_ORDERS"),
            F.col("LIFETIME_VALUE"),
            F.col("CANCELLATION_RATE")
        )
    ).with_column(
        "CHURN_RISK_LABEL",
        F.call_udf("udf_churn_risk_label",
            F.col("CHURN_RISK_SCORE")
        )
    ).with_column(
        "SCORED_AT",
        F.current_timestamp()
    ).select(
        "CUSTOMER_ID",
        "LIFETIME_VALUE",
        "TOTAL_ORDERS",
        "DAYS_SINCE_LAST_ORDER",
        "VALUE_SEGMENT",
        "CHURN_RISK_SCORE",
        "CHURN_RISK_LABEL",
        "IS_CHURNED",
        "SCORED_AT"
    )

    # Show distribution
    print("\nChurn Risk Distribution:")
    scored_df.group_by("CHURN_RISK_LABEL").agg(
        F.count("*").alias("customer_count"),
        F.avg("CHURN_RISK_SCORE").alias("avg_score")
    ).show()

    # Write results
    scored_df.write.mode("overwrite").save_as_table(
        "RETAIL_PIPELINE.SNOWPARK_ML.CUSTOMER_CHURN_SCORES"
    )

    total = scored_df.count()
    print(f"\n✅ Scored {total} customers → CUSTOMER_CHURN_SCORES")


if __name__ == "__main__":
    session = get_session()
    try:
        # Create UDF stage if not exists
        session.sql("""
            CREATE STAGE IF NOT EXISTS RETAIL_PIPELINE.SNOWPARK_ML.UDF_STAGE
            COMMENT = 'Stage for UDF code files'
        """).collect()

        register_udfs(session)
        score_all_customers(session)
    except Exception as e:
        print(f"Error: {e}")
        raise
    finally:
        session.close()
