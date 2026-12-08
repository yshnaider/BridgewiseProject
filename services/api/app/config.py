"""All configuration comes from environment variables."""

import logging
import os

log = logging.getLogger("api")


def _flag(name: str) -> bool:
    return os.getenv(name, "0").strip().lower() in {"1", "true", "yes", "on"}


API_KEY = os.environ["API_KEY"]
KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
CB_URL = os.environ["CB_URL"]
CB_USER = os.environ["CB_USER"]
CB_PASS = os.environ["CB_PASS"]
REDIS_URL = os.environ["REDIS_URL"]

BUCKET = "stockpulse"
PRICES_TOPIC = "prices"
CACHE_TTL_SECONDS = 60
DELIVERY_TIMEOUT_MS = 5000  # how long POST /v1/prices waits for the broker's ack

# Bug switches (all off by default). Used to check that the test suite catches them.
BUG_CACHE_NO_TTL = _flag("BUG_CACHE_NO_TTL")  # cache entries never expire
BUG_LIST_NO_AUTH = _flag("BUG_LIST_NO_AUTH")  # list endpoint skips the API key check


def warn_enabled_bugs() -> None:
    for name in ("BUG_CACHE_NO_TTL", "BUG_LIST_NO_AUTH"):
        if _flag(name):
            log.warning("BUG SWITCH ON: %s", name)
