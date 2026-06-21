"""
Unit tests for the extract and transform layers.
Load is intentionally excluded here — it requires a live Snowflake
connection and belongs in a separate integration test suite, not
in fast-running unit tests that execute on every push.
"""
import pandas as pd
from src.extract.customer_extractor import extract_customers
from src.transform.customer_transformer import transform_customers


def test_extract_returns_dataframe():
    df = extract_customers()
    assert isinstance(df, pd.DataFrame)
    assert len(df) == 4
    assert "customer_id" in df.columns


def test_transform_strips_whitespace_from_name():
    raw_df = extract_customers()
    clean_df = transform_customers(raw_df)
    # Alice's name had leading/trailing spaces in the raw data
    alice_row = clean_df[clean_df["customer_id"] == 1]
    assert alice_row.iloc[0]["name"] == "Alice Johnson"


def test_transform_lowercases_email():
    raw_df = extract_customers()
    clean_df = transform_customers(raw_df)
    alice_row = clean_df[clean_df["customer_id"] == 1]
    assert alice_row.iloc[0]["email"] == "alice@mail.com"


def test_transform_drops_rows_with_missing_required_fields():
    raw_df = extract_customers()
    clean_df = transform_customers(raw_df)
    # Customer 3 has no name, customer 4 has no email — both should be dropped
    remaining_ids = set(clean_df["customer_id"])
    assert 3 not in remaining_ids
    assert 4 not in remaining_ids
    assert len(clean_df) == 2


def test_transform_converts_signup_date_to_datetime():
    raw_df = extract_customers()
    clean_df = transform_customers(raw_df)
    assert pd.api.types.is_datetime64_any_dtype(clean_df["signup_date"])