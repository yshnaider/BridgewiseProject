"""Redis access: cache keys analysis:{TICKER}, TTLs."""

import logging
from typing import cast

import redis

from tests.report import action

log = logging.getLogger("test.redis")


class RedisCache:
    def __init__(self, url: str) -> None:
        self.client = redis.Redis.from_url(url, decode_responses=True)

    @staticmethod
    def key(ticker: str) -> str:
        return f"analysis:{ticker}"

    def get(self, ticker: str) -> str | None:
        """The cached JSON string, or None on a miss."""
        # redis-py types get() as bytes | str | None; decode_responses=True means str here.
        value = cast(str | None, self.client.get(self.key(ticker)))
        action(log, f"Redis: GET {self.key(ticker)}: {'no key' if value is None else 'found'}", value=value)
        return value

    def ttl(self, ticker: str) -> int:
        """Seconds left; -1 = no expiry, -2 = no such key."""
        ttl = self.client.ttl(self.key(ticker))
        action(log, f"Redis: TTL {self.key(ticker)}: {ttl}")
        return ttl

    def delete(self, ticker: str) -> None:
        deleted = self.client.delete(self.key(ticker))
        action(log, f"Redis: DEL {self.key(ticker)}: {'deleted' if deleted else 'no key'}")

    def close(self) -> None:
        self.client.close()
