# ❄️ Project 4: Snowpark Python — Data Transformations & ML Scoring

> **An end-to-end Snowpark Python project that runs data transformations, feature engineering, and ML model scoring entirely inside Snowflake — no data ever leaves the platform.**

Built by **Sonal Mishra** — Data Engineer | Snowflake Squad Member | SnowPro Associate Certified | Snowflake Austin User Group Leader

📎 [LinkedIn](https://www.linkedin.com/in/mishrasonal) | 🔗 [Portfolio](https://github.com/Datademistifier)

---

## 📌 What This Project Demonstrates

This project uses Snowpark Python to run the entire data engineering and ML pipeline natively inside Snowflake — transformations, feature engineering, model training, and scoring all execute as Snowpark DataFrames without extracting data to a local machine.

| Snowpark Feature | Role in This Project |
|---|---|
| **Snowpark DataFrames** | Pandas-style transformations that run as Snowflake SQL |
| **User-Defined Functions (UDFs)** | Python logic deployed as reusable SQL functions |
| **Vectorized UDFs** | Batch processing with pandas for high performance |
| **Stored Procedures** | Full Python pipelines callable from SQL or tasks |
| **Python Sandbox** | scikit-learn model trained and scored inside Snowflake |
| **Dynamic Tables** | Auto-refreshing feature store and prediction table |
| **Streamlit in Snowflake** | Live scoring dashboard without external hosting |

---

## 🏗️ Architecture

```
CLEAN_ORDERS (from Project 2)
        │
        ▼  [Snowpark Python — feature engineering]
CUSTOMER_FEATURES table
        │
        ▼  [Snowpark Python — model training]
Trained scikit-learn model (stored as Snowflake model)
        │
        ▼  [Snowpark Python UDF — scoring]
CUSTOMER_CHURN_SCORES table
        │
        ▼  [Dynamic Table — auto-refresh]
DT_CHURN_RISK_SUMMARY
        │
        ▼  [Streamlit in Snowflake]
Churn Risk Dashboard
```

---

## 📁 Repo Structure

```
project4-snowpark-dynamic-tables/
│
├── README.md
├── sql/
│   ├── 01_setup.sql                    # Schema, warehouse for Snowpark
│   └── 02_dynamic_tables.sql           # Dynamic table definitions
├── snowpark/
│   ├── 01_feature_engineering.py       # Snowpark DataFrame transformations
│   ├── 02_train_churn_model.py         # Train + register ML model
│   ├── 03_score_customers.py           # Score all customers with UDF
│   ├── 04_stored_procedure.py          # Deploy full pipeline as stored proc
│   └── utils/
│       └── snowpark_session.py         # Session helper
├── streamlit/
│   └── app.py                          # Churn risk dashboard
└── docs/
    └── SCREENSHOTS.md
```

---

## 🚀 How to Run It

### Prerequisites
```bash
pip install snowflake-snowpark-python scikit-learn pandas numpy
```

### Run locally (Snowpark executes inside Snowflake)
```bash
# 1. Set up schema
# Run sql/01_setup.sql in a Snowflake worksheet

# 2. Build features
python snowpark/01_feature_engineering.py

# 3. Train model
python snowpark/02_train_churn_model.py

# 4. Score customers
python snowpark/03_score_customers.py

# 5. Deploy as stored procedure
python snowpark/04_stored_procedure.py

# 6. Run dynamic tables
# Run sql/02_dynamic_tables.sql in worksheet

# 7. Launch Streamlit dashboard
# Paste streamlit/app.py into Snowflake Streamlit editor
```

---

## 🧠 Skills Demonstrated

`Snowpark Python` `Snowpark DataFrames` `UDFs` `Vectorized UDFs`
`Stored Procedures` `Dynamic Tables` `scikit-learn` `Feature Engineering`
`ML Model Scoring in Snowflake` `Streamlit in Snowflake` `Python`

---

## 📬 Contact
**Sonal Mishra** — sonalmishrapachori@gmail.com | [LinkedIn](https://www.linkedin.com/in/mishrasonal)
