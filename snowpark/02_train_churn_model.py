# =============================================================
# FILE: snowpark/02_train_churn_model.py
# PURPOSE: Train a churn prediction model using Snowpark ML
# Model trains on data pulled from Snowflake, stored back in Snowflake
# =============================================================

from snowflake.snowpark import Session
from snowflake.snowpark import functions as F
from utils.snowpark_session import get_session

# Snowpark ML (installed with snowflake-ml-python)
from snowflake.ml.modeling.ensemble import RandomForestClassifier
from snowflake.ml.modeling.preprocessing import StandardScaler
from snowflake.ml.modeling.pipeline import Pipeline
from snowflake.ml.registry import Registry

import sys

# Feature columns used for training
FEATURE_COLS = [
    "DAYS_SINCE_LAST_ORDER",
    "TOTAL_ORDERS",
    "UNIQUE_PRODUCTS_ORDERED",
    "LIFETIME_VALUE",
    "AVG_ORDER_VALUE",
    "CUSTOMER_TENURE_DAYS",
    "UNIQUE_CATEGORIES",
    "CANCELLATION_RATE",
    "ORDER_FREQUENCY_SCORE"
]

LABEL_COL  = "IS_CHURNED"
OUTPUT_COL = "PREDICTED_CHURN"


def train_churn_model(session: Session) -> None:
    """
    Train a Random Forest churn classifier using Snowpark ML.
    The model trains inside Snowflake — data never leaves the platform.
    """

    print("Loading features from Snowflake...")
    features_df = session.table("RETAIL_PIPELINE.SNOWPARK_ML.CUSTOMER_FEATURES")
    print(f"Training data rows: {features_df.count()}")

    # ── Split train/test ─────────────────────────────────────
    train_df, test_df = features_df.random_split([0.8, 0.2], seed=42)
    print(f"Train: {train_df.count()} | Test: {test_df.count()}")

    # ── Build pipeline: scaler + classifier ──────────────────
    pipeline = Pipeline(steps=[
        ("scaler", StandardScaler(
            input_cols=FEATURE_COLS,
            output_cols=FEATURE_COLS    # overwrite with scaled values
        )),
        ("classifier", RandomForestClassifier(
            input_cols=FEATURE_COLS,
            label_cols=[LABEL_COL],
            output_cols=[OUTPUT_COL],
            n_estimators=100,
            max_depth=5,
            random_state=42
        ))
    ])

    # ── Train ────────────────────────────────────────────────
    print("Training Random Forest model inside Snowflake...")
    pipeline.fit(train_df)
    print("Model trained successfully")

    # ── Evaluate on test set ─────────────────────────────────
    predictions = pipeline.predict(test_df)

    # Calculate accuracy
    correct = predictions.filter(
        F.col(OUTPUT_COL) == F.col(LABEL_COL)
    ).count()
    total   = predictions.count()
    accuracy = round(correct / total * 100, 2) if total > 0 else 0

    print(f"\n Model Evaluation:")
    print(f"  Test accuracy: {accuracy}%")
    print(f"  Correct predictions: {correct} / {total}")

    # Show prediction sample
    predictions.select(
        "CUSTOMER_ID", LABEL_COL, OUTPUT_COL, "LIFETIME_VALUE"
    ).show(10)

    # ── Register model in Snowflake Model Registry ───────────
    print("\nRegistering model in Snowflake Model Registry...")

    registry = Registry(
        session=session,
        database_name="RETAIL_PIPELINE",
        schema_name="SNOWPARK_ML"
    )

    model_version = registry.log_model(
        model=pipeline,
        model_name="CUSTOMER_CHURN_MODEL",
        version_name="V1",
        sample_input_data=train_df.select(FEATURE_COLS).limit(10),
        comment=f"Random Forest churn model | Accuracy: {accuracy}% | Features: {len(FEATURE_COLS)}"
    )

    print(f"✅ Model registered: CUSTOMER_CHURN_MODEL version V1")
    print(f"   Accuracy: {accuracy}%")


if __name__ == "__main__":
    session = get_session()
    try:
        train_churn_model(session)
    except Exception as e:
        print(f"Error: {e}")
        raise
    finally:
        session.close()
