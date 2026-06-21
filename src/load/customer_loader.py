"""
Load layer: writes transformed customer data into Snowflake.

Uses Airflow's SnowflakeHook when running inside Airflow (pulls credentials
from the Airflow Connection 'snowflake_customer_db', encrypted in the metadata DB).
Falls back to local .env-based config when run standalone (e.g. local testing
via src/pipeline.py, outside of Airflow).
"""
import pandas as pd
import logging

logger = logging.getLogger(__name__)

SNOWFLAKE_CONN_ID = "snowflake_customer_db"


def get_snowflake_connection():
    """
    Returns a live Snowflake connection.
    Tries Airflow's SnowflakeHook first (production path, inside Airflow).
    Falls back to direct snowflake-connector-python using .env config
    (local standalone path, outside Airflow).
    """
    try:
        from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        logger.info("Using Airflow SnowflakeHook connection")
        return hook.get_conn()
    except ImportError:
        # Not running inside Airflow (e.g. local pytest or standalone script run)
        logger.info("Airflow not available — falling back to local .env config")
        import snowflake.connector
        from config.settings import SnowflakeConfig
        SnowflakeConfig.validate()
        return snowflake.connector.connect(
            account=SnowflakeConfig.ACCOUNT,
            user=SnowflakeConfig.USER,
            password=SnowflakeConfig.PASSWORD,
            warehouse=SnowflakeConfig.WAREHOUSE,
            database=SnowflakeConfig.DATABASE,
            schema=SnowflakeConfig.SCHEMA,
            role=SnowflakeConfig.ROLE,
        )


def load_customers(df: pd.DataFrame) -> int:
    """
    Loads the transformed dataframe into the CUSTOMERS table.
    """
    if df.empty:
        logger.warning("No records to load — DataFrame is empty")
        return 0

    conn = get_snowflake_connection()
    cursor = conn.cursor()

    try:
        insert_sql = """
            INSERT INTO CUSTOMERS (customer_id, name, email, signup_date)
            VALUES (%s, %s, %s, %s)
        """
        records = list(
            df[["customer_id", "name", "email", "signup_date"]].itertuples(index=False, name=None)
        )
        cursor.executemany(insert_sql, records)
        conn.commit()
        logger.info(f"Loaded {len(records)} records into CUSTOMERS")
        return len(records)
    finally:
        cursor.close()
        conn.close()