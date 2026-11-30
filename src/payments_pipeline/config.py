from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration, read from environment variables (prefix PIPELINE_)."""

    model_config = SettingsConfigDict(env_prefix="PIPELINE_", env_file=".env", extra="ignore")

    kafka_bootstrap_servers: str = "localhost:29092"
    topic_payments: str = "payments.events"
    topic_dlq: str = "payments.events.dlq"
    topic_partitions: int = 3
    # None = broker default (7 days). Production uses short retention: the data is synthetic.
    topic_retention_ms: int | None = None
    dlq_retention_ms: int | None = None
    consumer_group: str = "payments-consumer"

    database_url: str = "postgresql://payments:payments@localhost:55432/payments"

    # Rows older than this are deleted by `payments prune` (demo database, synthetic data).
    prune_after_days: int = 7

    max_retries: int = 3
    retry_backoff_seconds: float = 0.5

    metrics_port: int = 8000
    log_level: str = "INFO"
    log_json: bool = True


@lru_cache
def get_settings() -> Settings:
    return Settings()
