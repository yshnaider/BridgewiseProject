"""Valid random ticks for one ticker, with control over the shape of the series.

Randomness comes from the `random` module, which pytest-randomly reseeds before
every test: replay a failure with `pytest -p randomly --randomly-seed=<seed>`.
event_id uses uuid4(), so ids stay unique across xdist workers.

The factory does not feed the oracle: the test calls oracle.accept(tick.price)
only for ticks the worker must accept, so the dedup and stale rules stay in the test.
"""

import random
import time
import uuid
from dataclasses import dataclass

MIN_PRICE = 0.01
RANDOM_STEP_PCT = 2.0  # a random step moves the price by up to +/-2%
MAX_TS_STEP_MS = 1000


@dataclass(frozen=True)
class Tick:
    ticker: str
    price: float
    ts: int  # epoch ms
    event_id: str  # uuid4 string

    def api_body(self) -> dict:
        """Body for POST /v1/prices. The API makes its own event_id."""
        return {"ticker": self.ticker, "price": self.price, "ts": self.ts}

    def kafka_message(self) -> dict:
        """Raw message for the `prices` topic. Here the test sets event_id."""
        return {"event_id": self.event_id, "ticker": self.ticker, "price": self.price, "ts": self.ts}


class TickFactory:
    """Valid random ticks for one ticker: price > 0 with 2 decimals, ts never goes back.

    Each new price is a step from the previous one; the first step starts from
    start_price. Only ticks the worker accepts move the factory forward:
    duplicate_of() and stale() leave it where it was.
    """

    def __init__(self, ticker: str, start_price: float | None = None) -> None:
        self.ticker = ticker
        self.last_price = round(random.uniform(10, 500), 2) if start_price is None else start_price
        self.last_ts: int | None = None  # no tick yet
        self.accepted_ids: set[str] = set()  # event_ids of ticks the worker must have accepted

    # ------------------------------------------------------------ accepted ticks
    def next(self, change_pct: float | None = None) -> Tick:
        """The next tick. change_pct=None means a random step of up to +/-2%."""
        if change_pct is None:
            change_pct = random.uniform(-RANDOM_STEP_PCT, RANDOM_STEP_PCT)
        return self._accept(self._step(change_pct), self._next_ts())

    def series(self, n: int) -> list[Tick]:
        """n ticks of a random walk."""
        return [self.next() for _ in range(n)]

    def rising(self, n: int) -> list[Tick]:
        """n ticks, each price strictly higher than the one before."""
        ticks = []
        for _ in range(n):
            price = max(self._step(random.uniform(0.5, 3.0)), round(self.last_price + 0.01, 2))
            ticks.append(self._accept(price, self._next_ts()))
        return ticks

    def falling(self, n: int) -> list[Tick]:
        """n ticks, each price strictly lower than the one before."""
        ticks = []
        for _ in range(n):
            if self.last_price <= MIN_PRICE:
                raise ValueError(f"{self.ticker}: price is already {MIN_PRICE}, it cannot fall further")
            price = min(self._step(random.uniform(-3.0, -0.5)), round(self.last_price - 0.01, 2))
            ticks.append(self._accept(price, self._next_ts()))
        return ticks

    def jump(self, pct: float) -> Tick:
        """One tick pct% away from the last price, e.g. jump(30) pushes the score past 10."""
        return self.next(change_pct=pct)

    def same_ts(self) -> Tick:
        """A new tick with the same ts as the last one. Rule 6: it must be accepted."""
        return self._accept(self._step(random.uniform(-RANDOM_STEP_PCT, RANDOM_STEP_PCT)), self._require_last_ts())

    # ------------------------------------------------------------ ignored ticks
    def duplicate_of(self, tick: Tick) -> Tick:
        """Rule 5: same event_id as `tick`, with a new price and a newer ts.

        Only the event_id makes it a duplicate, so a test can see that it was ignored.
        Kafka only: the API always makes a new event_id.
        """
        if tick.event_id not in self.accepted_ids:
            raise ValueError(f"{self.ticker}: {tick.event_id} was never accepted, so a copy is not a duplicate")
        return Tick(self.ticker, self._different_price(), self._require_last_ts() + 1, tick.event_id)

    def stale(self) -> Tick:
        """Rule 6: a new tick with ts strictly older than the last one, and a different price."""
        ts = self._require_last_ts() - random.randint(1, MAX_TS_STEP_MS)
        return Tick(self.ticker, self._different_price(), ts, str(uuid.uuid4()))

    # ------------------------------------------------------------ helpers
    def _step(self, change_pct: float) -> float:
        return max(round(self.last_price * (1 + change_pct / 100), 2), MIN_PRICE)

    def _different_price(self) -> float:
        """A price that differs from the last one, so an ignored tick would be noticed if accepted."""
        return round(self.last_price + random.uniform(1, 5), 2)

    def _next_ts(self) -> int:
        if self.last_ts is None:
            return time.time_ns() // 1_000_000
        return self.last_ts + random.randint(1, MAX_TS_STEP_MS)

    def _require_last_ts(self) -> int:
        if self.last_ts is None:
            raise ValueError(f"{self.ticker}: no tick yet; call next() first")
        return self.last_ts

    def _accept(self, price: float, ts: int) -> Tick:
        self.last_price, self.last_ts = price, ts
        tick = Tick(self.ticker, price, ts, str(uuid.uuid4()))
        self.accepted_ids.add(tick.event_id)
        return tick
