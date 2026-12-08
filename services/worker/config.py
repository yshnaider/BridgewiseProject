"""All configuration comes from environment variables."""

import logging
import os

log = logging.getLogger("worker")


def _flag(name: str) -> bool:
    return os.getenv(name, "0").strip().lower() in {"1", "true", "yes", "on"}


KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
CB_URL = os.environ["CB_URL"]
CB_USER = os.environ["CB_USER"]
CB_PASS = os.environ["CB_PASS"]
REDIS_URL = os.environ["REDIS_URL"]

BUCKET = "stockpulse"
PRICES_TOPIC = "prices"
DLQ_TOPIC = "prices.dlq"
GROUP_ID = "analyzer"

# The worker must call poll() at least this often or it is removed from the group.
# Worst case between two polls: 6 Couchbase attempts (~2.5 s timeout each) plus
# 15.5 s of backoff (~31 s), or a 10 s DLQ flush. Both stay well below 60 s.
MAX_POLL_INTERVAL_MS = 60_000
CB_WRITE_RETRIES = 5  # retries after the first attempt, then exit non-zero
CB_RETRY_BACKOFF_S = 0.5  # doubles each retry: 0.5, 1, 2, 4, 8
MAX_CAS_CONFLICTS = 10  # re-read + recompute attempts on a concurrent write
DLQ_FLUSH_TIMEOUT_S = 10

# Touched after every poll while partitions are assigned; the healthcheck reads it.
HEARTBEAT_FILE = "/tmp/worker-alive"

# Bug switches (all off by default). Used to check that the test suite catches them.
BUG_SWITCHES = (
    "BUG_NO_DEDUP",  # a duplicate event_id is processed again
    "BUG_ACCEPT_STALE",  # ticks older than last_ts are accepted
    "BUG_WINDOW_6",  # the window keeps 6 prices
    "BUG_NO_CLAMP",  # score is not clamped to 0-10
    "BUG_SUMMARY_SIGN",  # summary says "up" for a drop
    "BUG_SWALLOW_INVALID",  # invalid messages are dropped, not sent to the DLQ
    "BUG_NO_CACHE_INVALIDATION",  # the Redis key is never deleted
)
BUG_NO_DEDUP = _flag("BUG_NO_DEDUP")
BUG_ACCEPT_STALE = _flag("BUG_ACCEPT_STALE")
BUG_WINDOW_6 = _flag("BUG_WINDOW_6")
BUG_NO_CLAMP = _flag("BUG_NO_CLAMP")
BUG_SUMMARY_SIGN = _flag("BUG_SUMMARY_SIGN")
BUG_SWALLOW_INVALID = _flag("BUG_SWALLOW_INVALID")
BUG_NO_CACHE_INVALIDATION = _flag("BUG_NO_CACHE_INVALIDATION")


def warn_enabled_bugs() -> None:
    for name in BUG_SWITCHES:
        if _flag(name):
            log.warning("BUG SWITCH ON: %s", name)
