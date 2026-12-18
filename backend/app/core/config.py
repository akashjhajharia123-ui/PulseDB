"""All settings come from environment variables prefixed with PULSEDB_ (see .env.example)."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="PULSEDB_", env_file=".env", extra="ignore")

    env: str = "dev"
    database_url: str = "sqlite+aiosqlite:///./pulsedb.db"

    # Kafka / Redpanda
    broker_bootstrap: str = "localhost:9092"
    broker_topic: str = "pulsedb.events"
    dlq_topic: str = "pulsedb.events.dlq"
    consumer_group: str = "pulsedb-workers"

    # API limits
    api_keys: str = "demo-key"
    max_payload_bytes: int = 65536
    max_batch_size: int = 100
    rate_per_sec: float = 200
    rate_burst: int = 400
    max_replay_size: int = 1000

    # Outbox relay
    relay_batch_size: int = 200
    relay_poll_seconds: float = 0.2

    # Worker
    worker_max_attempts: int = 3
    retry_base_seconds: float = 0.2
    retry_cap_seconds: float = 5.0
    max_lateness_minutes: int = 10

    # Chaos/testing only. Never enable in production.
    failure_injection: bool = False
    commit_delay_ms: int = 0


settings = Settings()


def api_key_list() -> set[str]:
    return {k.strip() for k in settings.api_keys.split(",") if k.strip()}
