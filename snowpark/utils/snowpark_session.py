# =============================================================
# FILE: snowpark/utils/snowpark_session.py
# PURPOSE: Reusable Snowpark session builder
# Used by all other Snowpark scripts
# =============================================================

from snowflake.snowpark import Session
import os

def get_session() -> Session:
    """
    Build a Snowpark session from environment variables.
    Set these before running any Snowpark scripts:

        export SNOWFLAKE_ACCOUNT=your_account_identifier
        export SNOWFLAKE_USER=your_username
        export SNOWFLAKE_PASSWORD=your_password
        export SNOWFLAKE_ROLE=SYSADMIN
        export SNOWFLAKE_WAREHOUSE=PROCESS_WH
        export SNOWFLAKE_DATABASE=RETAIL_PIPELINE
        export SNOWFLAKE_SCHEMA=SNOWPARK_ML
    """
    connection_params = {
        "account":   os.environ["SNOWFLAKE_ACCOUNT"],
        "user":      os.environ["SNOWFLAKE_USER"],
        "password":  os.environ["SNOWFLAKE_PASSWORD"],
        "role":      os.environ.get("SNOWFLAKE_ROLE",      "SYSADMIN"),
        "warehouse": os.environ.get("SNOWFLAKE_WAREHOUSE", "PROCESS_WH"),
        "database":  os.environ.get("SNOWFLAKE_DATABASE",  "RETAIL_PIPELINE"),
        "schema":    os.environ.get("SNOWFLAKE_SCHEMA",    "SNOWPARK_ML"),
    }

    session = Session.builder.configs(connection_params).create()
    print(f"Connected to Snowflake: {session.get_current_account()}")
    print(f"Database: {session.get_current_database()} | Schema: {session.get_current_schema()}")
    return session
