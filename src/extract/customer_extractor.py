"""
Extract layer: pulls raw customer data.
For this small demo, we simulate a source system using an in-memory
dataset instead of a real API/database, so the pipeline runs end-to-end
without external dependencies. Swap this for a real source call later.
"""
import pandas as pd
import logging

logger = logging.getLogger(__name__)


def extract_customers() -> pd.DataFrame:
    """
    Simulates extracting raw customer records from a source system.
    In a real pipeline this might call an API, read a file from S3,
    or query an upstream operational database.
    """
    logger.info("Starting customer data extraction")

    raw_data = [
        {"customer_id": 1, "name": "  Alice Johnson ", "email": "ALICE@MAIL.COM", "signup_date": "2024-01-15"},
        {"customer_id": 2, "name": "Bob Smith", "email": "bob@mail.com", "signup_date": "2024-02-20"},
        {"customer_id": 3, "name": None, "email": "carol@mail.com", "signup_date": "2024-03-05"},
        {"customer_id": 4, "name": "David Lee", "email": None, "signup_date": "2024-03-10"},
    ]

    df = pd.DataFrame(raw_data)
    logger.info(f"Extracted {len(df)} customer records")
    return df