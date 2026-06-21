"""
Load layer: writes transformed customer data into Snowflake.
"""
import pandas as pd
import logging
import snowflake.connector
from config.settings import SnowflakeConfig

logger = logging.getLogger(__name__)


def get_snowflake_connection():
    """Creates and returns a Snowflake connection using validated config."""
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
    Uses executemany for a simple, dependency-light insert pattern
    suitable for small batches.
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