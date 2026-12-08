"""Business rules of the worker, as pure functions (no I/O).

All arithmetic is done in Decimal on the prices' decimal text, and rounding is
half-up, so results match a calculation by hand: 0.125 -> 0.13 (Python's
round() would give 0.12).
"""

import json
import math
import re
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal, localcontext

WINDOW_SIZE = 5
TICKER_RE = re.compile(r"^[A-Za-z][A-Za-z0-9]{0,9}$")  # same rule as the API
UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
REQUIRED_FIELDS = ("event_id", "ticker", "price", "ts")


class InvalidMessage(Exception):
    """The message breaks rule 7 and goes to the DLQ."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Bugs:
    """Bug switches that change a business rule (all off = correct behaviour).

    Passed in by main.py from the BUG_* env vars, so these functions stay pure.
    BUG_SWALLOW_INVALID and BUG_NO_CACHE_INVALIDATION are I/O, so they live in main.py.
    """

    no_dedup: bool = False  # BUG_NO_DEDUP: skip the event_id check (rule 5)
    accept_stale: bool = False  # BUG_ACCEPT_STALE: accept ticks older than last_ts (rule 6)
    window_6: bool = False  # BUG_WINDOW_6: keep 6 prices in the window (rule 1)
    no_clamp: bool = False  # BUG_NO_CLAMP: score not clamped to 0-10 (rule 4)
    summary_sign: bool = False  # BUG_SUMMARY_SIGN: summary says "up" for a drop (rule 10)


NO_BUGS = Bugs()


@dataclass(frozen=True)
class Tick:
    event_id: str
    ticker: str  # uppercased
    price: float
    ts: int


# ------------------------------------------------------------------ rule 7: validation
def parse_tick(raw: bytes | None) -> Tick:
    """Parse and validate a Kafka message value. Raises InvalidMessage."""
    if raw is None:
        raise InvalidMessage("empty message")
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise InvalidMessage("not JSON")
    if not isinstance(data, dict):
        raise InvalidMessage("not a JSON object")
    for field in REQUIRED_FIELDS:
        if field not in data:
            raise InvalidMessage(f"missing field: {field}")

    event_id, ticker, price, ts = (data[f] for f in REQUIRED_FIELDS)

    if not isinstance(event_id, str):
        raise InvalidMessage("wrong type: event_id must be a string")
    if not UUID_RE.match(event_id):
        raise InvalidMessage("invalid event_id: not a UUID")

    if not isinstance(ticker, str):
        raise InvalidMessage("wrong type: ticker must be a string")
    if not TICKER_RE.match(ticker):
        raise InvalidMessage("invalid ticker: must be 1-10 letters or digits, starting with a letter")

    # bool is a subclass of int in Python, so it is excluded explicitly.
    if isinstance(price, bool) or not isinstance(price, (int, float)):
        raise InvalidMessage("wrong type: price must be a number")
    if not math.isfinite(price) or price <= 0:
        raise InvalidMessage("invalid price: must be > 0")

    if isinstance(ts, bool) or not isinstance(ts, int):
        raise InvalidMessage("wrong type: ts must be an integer")

    return Tick(event_id=event_id, ticker=ticker.upper(), price=float(price), ts=ts)


# ------------------------------------------------------------------ rules 5 and 6: skip?
def check_tick(current: dict | None, tick: Tick, bugs: Bugs = NO_BUGS) -> str | None:
    """Return "duplicate" or "stale" if the tick must be ignored, else None."""
    if current is None:
        return None
    if not bugs.no_dedup and tick.event_id in current["source_event_ids"]:
        return "duplicate"
    if not bugs.accept_stale and tick.ts < current["last_ts"]:  # strictly older; an equal ts is accepted
        return "stale"
    return None


# ------------------------------------------------------------------ rules 1-4 and 10
def _dec(value: float) -> Decimal:
    return Decimal(str(value))


def _round(value: Decimal, places: int) -> float:
    rounded = value.quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)
    return float(rounded) + 0.0  # + 0.0 turns -0.0 into 0.0


def compute_metrics(window: list[float], bugs: Bugs = NO_BUGS) -> tuple[float, float, float]:
    """Return (sma_5, change_pct, score) for a non-empty window."""
    with localcontext() as ctx:
        ctx.prec = 700  # exact enough for any float price, even 1e308
        values = [_dec(p) for p in window]
        sma = _round(sum(values) / len(values), 2)
        if len(values) == 1:
            change = 0.0
        else:
            change = _round((values[-1] - values[0]) / values[0] * 100, 2)
        # The score uses the rounded change_pct, so it can be checked from the document.
        raw_score = Decimal(5) + _dec(change) / 2
        clamped = raw_score if bugs.no_clamp else min(max(raw_score, Decimal(0)), Decimal(10))
        score = _round(clamped, 1)
    return sma, change, score


def make_summary(ticker: str, change_pct: float, n: int, score: float, bugs: Bugs = NO_BUGS) -> str:
    """Rule 10. n is len(window)."""
    if change_pct > 0:
        direction = "up"
    elif change_pct < 0:
        direction = "up" if bugs.summary_sign else "down"
    else:
        direction = "flat"
    return f"{ticker} is {direction} {abs(change_pct):.2f}% over the last {n} ticks. Score: {score}/10."


def build_document(current: dict | None, tick: Tick, updated_at: str, bugs: Bugs = NO_BUGS) -> dict:
    """The analysis document after accepting `tick` (rules 1-4, 10)."""
    previous_window = current["window"] if current else []
    size = WINDOW_SIZE + 1 if bugs.window_6 else WINDOW_SIZE
    window = (previous_window + [tick.price])[-size:]
    sma, change, score = compute_metrics(window, bugs)
    if not all(math.isfinite(v) for v in (sma, change, score)):
        # e.g. a jump from 1e-300 to 1e300: the result does not fit in a float
        raise InvalidMessage("invalid price: analysis out of range")
    return {
        "ticker": tick.ticker,
        "window": window,
        "last_price": tick.price,
        "last_ts": tick.ts,
        "sma_5": sma,
        "change_pct": change,
        "score": score,
        "ticks_count": (current["ticks_count"] if current else 0) + 1,
        "source_event_ids": (current["source_event_ids"] if current else []) + [tick.event_id],
        "summary": make_summary(tick.ticker, change, len(window), score, bugs),
        "updated_at": updated_at,
    }
