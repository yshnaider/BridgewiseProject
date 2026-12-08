"""Expected analysis values, computed from SPEC.md independently of the worker.

The oracle knows only what the test sent: the ticks the worker should accept.
It never imports the worker's code and never reads the actual document, so a
bug in the worker cannot leak into the expected values.

expected() covers 10 of the 11 document fields. updated_at is the time of the
write, so no exact value can be expected: assert_updated_at_between() checks it
falls between "before the send" and "after the read" (AnalysisDocument checks
its format).

Arithmetic is exact (Fraction on the prices' decimal text) and rounding is
half-up, away from zero: 0.125 -> 0.13, -0.125 -> -0.13.
"""

import math
from datetime import datetime, timedelta
from fractions import Fraction

from tests.factories import Tick

WINDOW_SIZE = 5  # rule 1
CLOCK_SKEW = timedelta(seconds=2)  # host clock vs the Docker VM's clock


def round_half_up(value: Fraction, places: int) -> float:
    """Round to `places` decimals; a tie goes away from zero."""
    scale = 10**places
    magnitude = math.floor(abs(value) * scale + Fraction(1, 2))
    if magnitude == 0:
        return 0.0  # never -0.0
    result = float(Fraction(magnitude, scale))
    return result if value > 0 else -result


class Oracle:
    """Expected analysis document for one ticker.

    Call accept() only for ticks the worker must accept. Duplicate and stale
    ticks are not passed in: those rules stay visible in the test.

        oracle = Oracle(ticker)
        oracle.accept(tick)                                    # sent to Kafka
        oracle.accept(tick, event_id=resp.json()["event_id"])  # sent to the API
        oracle.assert_matches(cb_repo.get_analysis(ticker))
    """

    def __init__(self, ticker: str) -> None:
        self.ticker = ticker.upper()  # the API uppercases the ticker
        self.prices: list[float] = []
        self.event_ids: list[str] = []
        self.last_ts: int | None = None

    def accept(self, tick: Tick, event_id: str | None = None) -> None:
        """Record one tick the worker must accept.

        event_id: pass the id from the API's 202 response when the tick went through
        POST /v1/prices, because the API makes its own. Default: tick.event_id (Kafka).
        """
        self.prices.append(float(tick.price))
        self.event_ids.append(event_id if event_id is not None else tick.event_id)
        self.last_ts = tick.ts

    @property
    def window(self) -> list[float]:
        """Rule 1: the last 5 accepted prices, oldest first."""
        return self.prices[-WINDOW_SIZE:]

    @property
    def sma_5(self) -> float:
        """Rule 2: mean of the window, 2 decimals."""
        values = [Fraction(str(p)) for p in self.window]
        return round_half_up(sum(values, Fraction(0)) / len(values), 2)

    @property
    def change_pct(self) -> float:
        """Rule 3: (last - first) / first * 100, 2 decimals; 0 for a single tick."""
        if len(self.window) == 1:
            return 0.0
        first, last = Fraction(str(self.window[0])), Fraction(str(self.window[-1]))
        return round_half_up((last - first) / first * 100, 2)

    @property
    def score(self) -> float:
        """Rule 4: clamp(5 + change_pct / 2, 0, 10), 1 decimal. Uses the rounded change_pct."""
        raw = 5 + Fraction(str(self.change_pct)) / 2
        return round_half_up(min(max(raw, Fraction(0)), Fraction(10)), 1)

    @property
    def summary(self) -> str:
        """Rule 8: "{T} is up|down|flat {abs(change):.2f}% over the last {n} ticks. Score: {score}/10." """
        change = self.change_pct
        direction = "up" if change > 0 else "down" if change < 0 else "flat"
        return (
            f"{self.ticker} is {direction} {abs(change):.2f}% "
            f"over the last {len(self.window)} ticks. Score: {self.score}/10."
        )

    def expected(self) -> dict:
        """Every field the oracle can predict, keyed like the analysis document."""
        if not self.prices:
            raise ValueError(f"Oracle({self.ticker!r}): no accepted prices yet")
        return {
            "ticker": self.ticker,
            "window": self.window,
            "last_price": self.prices[-1],
            "last_ts": self.last_ts,
            "ticks_count": len(self.prices),
            "source_event_ids": list(self.event_ids),  # every accepted id, in order
            "sma_5": self.sma_5,
            "change_pct": self.change_pct,
            "score": self.score,
            "summary": self.summary,
        }

    def assert_matches(self, doc: dict | None) -> None:
        """Assert the document's 10 predictable fields equal expected().

        doc: the analysis document, read by the test from Couchbase or the API.
        updated_at is not compared here: see assert_updated_at_between().
        """
        assert doc is not None, f"no analysis document for {self.ticker}"
        expected = self.expected()
        actual = {key: doc.get(key) for key in expected}
        assert actual == expected


def parse_updated_at(doc: dict) -> datetime:
    """The document's updated_at as an aware UTC datetime."""
    return datetime.fromisoformat(doc["updated_at"])


def assert_updated_at_between(doc: dict, sent_at: datetime, read_at: datetime) -> None:
    """updated_at must be no earlier than the send and no later than the read.

    sent_at, read_at: aware datetimes, e.g. datetime.now(UTC), taken just before
    the send and just after the read. The worker writes whole seconds, so sent_at
    is rounded down to the second. CLOCK_SKEW allows for the container clock being
    slightly off the host clock.
    """
    updated_at = parse_updated_at(doc)
    earliest = sent_at.replace(microsecond=0) - CLOCK_SKEW
    latest = read_at + CLOCK_SKEW
    assert earliest <= updated_at <= latest, (
        f"updated_at {doc['updated_at']} is outside the send/read window "
        f"[{earliest.isoformat()}, {latest.isoformat()}]"
    )
