"""Test settings from environment variables (pydantic-settings).

Read from the project's .env (or the environment): BASE_URL, API_KEY, CB_USER, CB_PASS.
Real environment variables win over .env.

BASE_URL is the API address (.env.example: http://localhost:8000). The other host-side
addresses default to: Kafka localhost:9094, Couchbase couchbase://localhost?network=external,
Redis redis://localhost:6380/0. Override them with HOST_KAFKA_BOOTSTRAP, HOST_CB_URL, HOST_REDIS_URL.
"""

from functools import lru_cache
from pathlib import Path

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

# tests/config.py -> project root, so it works whatever directory pytest runs from
ENV_FILE = Path(__file__).resolve().parent.parent / ".env"


class AppSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=ENV_FILE,
        env_file_encoding="utf-8",
        extra="ignore",  # .env holds container settings this class doesn't declare
    )

    # Read from .env (or the environment): BASE_URL, API_KEY, CB_USER, CB_PASS
    base_url: str  # the API, as seen from the host
    api_key: SecretStr
    cb_user: str = "Administrator"
    cb_pass: SecretStr = SecretStr("password")

    # Host-side addresses. Deliberately NOT named KAFKA_BOOTSTRAP / CB_URL / REDIS_URL:
    # .env holds the container values under those names (kafka:9092, ...).
    host_kafka_bootstrap: str = "localhost:9094"
    host_cb_url: str = "couchbase://localhost?network=external"
    host_redis_url: str = "redis://localhost:6380/0"


@lru_cache
def get_settings() -> AppSettings:
    # api_key comes from .env / the environment, which type checkers cannot see.
    return AppSettings()  # pyright: ignore[reportCallIssue]
