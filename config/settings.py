"""
Central configuration loader.
Reads Snowflake credentials and connection settings from environment
variables (populated via .env locally, or real env vars in CI/CD).
Never hardcode credentials directly in code.
"""
import os
from dotenv import load_dotenv

load_dotenv()  # loads .env file into environment variables (local dev only)


class SnowflakeConfig:
    ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
    USER = os.getenv("SNOWFLAKE_USER")
    PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
    WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE")
    DATABASE = os.getenv("SNOWFLAKE_DATABASE")
    SCHEMA = os.getenv("SNOWFLAKE_SCHEMA")
    ROLE = os.getenv("SNOWFLAKE_ROLE")

    @classmethod
    def validate(cls):
        """Fail fast if required config is missing, instead of failing
        deep inside a connection attempt with a confusing error."""
        missing = [
            name for name in
            ["ACCOUNT", "USER", "PASSWORD", "WAREHOUSE", "DATABASE", "SCHEMA"]
            if not getattr(cls, name)
        ]
        if missing:
            raise EnvironmentError(
                f"Missing required Snowflake config: {', '.join(missing)}"
            )