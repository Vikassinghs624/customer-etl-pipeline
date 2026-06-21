"""
Standalone pipeline runner.
Lets you run and test the full ETL flow locally, independent of Airflow.
Airflow's DAG will later just call run_pipeline() — it won't contain
any ETL logic itself.
"""
import logging
from src.extract.customer_extractor import extract_customers
from src.transform.customer_transformer import transform_customers
from src.load.customer_loader import load_customers

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")


def run_pipeline():
    raw_df = extract_customers()
    clean_df = transform_customers(raw_df)
    loaded_count = load_customers(clean_df)
    return loaded_count


if __name__ == "__main__":
    run_pipeline()