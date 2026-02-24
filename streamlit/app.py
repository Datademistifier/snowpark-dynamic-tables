# =============================================================
# FILE: streamlit/app.py
# PURPOSE: Churn Risk Dashboard — Streamlit in Snowflake
# Powered by Snowpark Python scoring + Dynamic Tables
# =============================================================

import streamlit as st
from snowflake.snowpark.context import get_active_session
import pandas as pd

session = get_active_session()
session.sql("USE DATABASE RETAIL_PIPELINE").collect()
session.sql("USE SCHEMA SNOWPARK_ML").collect()
session.sql("USE WAREHOUSE PROCESS_WH").collect()

st.set_page_config(page_title="Churn Risk Dashboard", layout="wide")

st.title("❄️ Customer Churn Risk Dashboard")
st.caption(
    "Powered by Snowpark Python UDFs + Dynamic Tables  "
    "| Built by Sonal Mishra · Snowflake Squad Member · SnowPro Associate"
)
st.divider()


# ── Load data ─────────────────────────────────────────────────
@st.cache_data(ttl=60)
def load_summary():
    return session.sql("SELECT * FROM DT_CHURN_RISK_SUMMARY ORDER BY CHURN_RISK_LABEL").to_pandas()

@st.cache_data(ttl=60)
def load_high_risk():
    return session.sql("SELECT * FROM DT_HIGH_RISK_CUSTOMERS ORDER BY OUTREACH_PRIORITY_RANK LIMIT 20").to_pandas()

@st.cache_data(ttl=60)
def load_all_scores():
    return session.sql("SELECT * FROM CUSTOMER_CHURN_SCORES ORDER BY CHURN_RISK_SCORE DESC").to_pandas()

@st.cache_data(ttl=60)
def load_scoring_meta():
    return session.sql("SELECT * FROM DT_SCORING_SUMMARY ORDER BY LAST_SCORED_AT DESC LIMIT 1").to_pandas()

summary_df   = load_summary()
high_risk_df = load_high_risk()
all_scores   = load_all_scores()
meta_df      = load_scoring_meta()


# ── KPIs ──────────────────────────────────────────────────────
st.subheader("📊 Pipeline Overview")

if not meta_df.empty:
    row = meta_df.iloc[0]
    col1, col2, col3, col4, col5 = st.columns(5)
    col1.metric("Total Customers",   int(row.get("TOTAL_CUSTOMERS_SCORED", 0)))
    col2.metric("🔴 High Risk",      int(row.get("HIGH_RISK_COUNT", 0)))
    col3.metric("🟡 Medium Risk",    int(row.get("MEDIUM_RISK_COUNT", 0)))
    col4.metric("🟢 Low Risk",       int(row.get("LOW_RISK_COUNT", 0)))
    col5.metric("Avg Risk Score",    float(row.get("AVG_CHURN_SCORE", 0)))
    st.caption(f"Last scored: {row.get('LAST_SCORED_AT', 'Unknown')} — powered by Dynamic Tables (auto-refreshes every 1 min)")

st.divider()


# ── Tabs ──────────────────────────────────────────────────────
tab1, tab2, tab3 = st.tabs([
    "🎯 High Risk Customers",
    "📈 Risk Distribution",
    "🔄 Re-Score Now"
])


# ── TAB 1: High Risk Customers ────────────────────────────────
with tab1:
    st.subheader("High Risk Customers — Outreach Priority List")
    st.markdown(
        "These customers have a **high churn risk score** calculated by a "
        "Snowpark Python UDF deployed inside Snowflake. "
        "Sorted by priority: highest lifetime value + highest risk first."
    )

    if high_risk_df.empty:
        st.info("No high-risk customers found. Run the scoring pipeline to populate data.")
    else:
        def highlight_risk(val):
            if val == "High Risk":   return "background-color: #f8d7da; color: #721c24"
            if val == "Medium Risk": return "background-color: #fff3cd; color: #856404"
            return "background-color: #d4edda; color: #155724"

        display_cols = [
            "OUTREACH_PRIORITY_RANK", "CUSTOMER_ID", "CHURN_RISK_SCORE",
            "CHURN_RISK_LABEL", "VALUE_SEGMENT", "LIFETIME_VALUE",
            "TOTAL_ORDERS", "DAYS_SINCE_LAST_ORDER"
        ]
        styled = high_risk_df[display_cols].style.applymap(
            highlight_risk, subset=["CHURN_RISK_LABEL"]
        ).format({
            "LIFETIME_VALUE":        "${:,.2f}",
            "CHURN_RISK_SCORE":      "{:.1f}",
            "OUTREACH_PRIORITY_RANK": "{:.0f}"
        })
        st.dataframe(styled, use_container_width=True)
        st.caption(f"Showing top {len(high_risk_df)} high-risk customers from DT_HIGH_RISK_CUSTOMERS Dynamic Table")


# ── TAB 2: Risk Distribution ──────────────────────────────────
with tab2:
    st.subheader("Churn Risk Distribution by Segment")

    if not summary_df.empty:
        col_a, col_b = st.columns(2)

        with col_a:
            st.markdown("**By Risk Label & Value Segment**")
            st.dataframe(
                summary_df[[
                    "CHURN_RISK_LABEL", "VALUE_SEGMENT",
                    "CUSTOMER_COUNT", "AVG_RISK_SCORE", "TOTAL_AT_RISK_REVENUE"
                ]].style.format({
                    "TOTAL_AT_RISK_REVENUE": "${:,.2f}",
                    "AVG_RISK_SCORE": "{:.1f}",
                }),
                use_container_width=True
            )

        with col_b:
            st.markdown("**Score Distribution**")
            dist = all_scores["CHURN_RISK_LABEL"].value_counts().reset_index()
            dist.columns = ["Risk Level", "Count"]
            st.dataframe(dist, use_container_width=True)

            st.markdown("**Revenue at Risk by Label**")
            rev_risk = all_scores.groupby("CHURN_RISK_LABEL")["LIFETIME_VALUE"].sum().reset_index()
            rev_risk.columns = ["Risk Level", "Total Revenue at Risk"]
            rev_risk["Total Revenue at Risk"] = rev_risk["Total Revenue at Risk"].map("${:,.2f}".format)
            st.dataframe(rev_risk, use_container_width=True)


# ── TAB 3: Re-Score ───────────────────────────────────────────
with tab3:
    st.subheader("🔄 Re-Score All Customers")
    st.markdown(
        "Click the button below to run the full Snowpark scoring pipeline "
        "via the `RUN_CHURN_SCORING_PIPELINE()` stored procedure. "
        "Dynamic Tables will auto-refresh within 1 minute."
    )

    if st.button("▶️ Run Scoring Pipeline Now", type="primary"):
        with st.spinner("Running Snowpark scoring pipeline inside Snowflake..."):
            try:
                result = session.sql("CALL RUN_CHURN_SCORING_PIPELINE()").collect()
                st.success(f"✅ Pipeline complete: {result[0][0]}")
                st.info("Dynamic Tables will refresh within 60 seconds. Reload the page to see updated scores.")
            except Exception as e:
                st.error(f"Pipeline error: {str(e)}")
                st.markdown(
                    "💡 Make sure you ran `04_stored_procedure.py` first to deploy the stored procedure."
                )

    st.divider()
    st.markdown("**How the scoring works:**")
    st.markdown("""
    1. `RUN_CHURN_SCORING_PIPELINE()` stored procedure runs inside Snowflake
    2. Snowpark Python rebuilds `CUSTOMER_FEATURES` from latest `CLEAN_ORDERS` data
    3. `udf_churn_risk_score()` UDF scores each customer using RFM logic (Recency + Frequency + Monetary)
    4. `udf_churn_risk_label()` UDF converts score to High / Medium / Low label
    5. Results written to `CUSTOMER_CHURN_SCORES`
    6. Dynamic Tables `DT_CHURN_RISK_SUMMARY` and `DT_HIGH_RISK_CUSTOMERS` auto-refresh
    7. This dashboard reads from Dynamic Tables — always shows fresh data
    """)

st.divider()
st.caption(
    "Built with ❄️ Snowpark Python · Dynamic Tables · Streamlit in Snowflake  |  "
    "github.com/Datademistifier/project4-snowpark-dynamic-tables  |  Sonal Mishra · Snowflake Squad Member"
)
