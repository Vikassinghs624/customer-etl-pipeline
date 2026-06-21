"""
Transform layer: cleans and standardizes raw customer data
before it is loaded into Snowflake.
"""
import pandas as pd
import logging

logger = logging.getLogger(__name__)


def transform_customers(df: pd.DataFrame) -> pd.DataFrame:
    """
    Applies data quality rules:
    - Strip whitespace from names
    - Lowercase emails
    - Drop records missing a required field (name or email)
    - Flag and log dropped rows for visibility, instead of silently
      discarding bad data
    """
    logger.info("Starting transformation")
    original_count = len(df)

    df = df.copy()
    df["name"] = df["name"].str.strip()
    df["email"] = df["email"].str.lower()

    before_dropna = len(df)
    df = df.dropna(subset=["name", "email"])
    dropped = before_dropna - len(df)

    if dropped > 0:
        logger.warning(f"Dropped {dropped} record(s) due to missing name/email")

    df["signup_date"] = pd.to_datetime(df["signup_date"])

    logger.info(f"Transformation complete: {len(df)}/{original_count} records retained")
    return df