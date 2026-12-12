"""Business rules 5, 6 and 7 at the Kafka level: which ticks the worker ignores or rejects.

Ticks are sent straight to `prices`, so the test sets each event_id. All ticks
share the ticker as key, so they land on one partition and the worker handles
them in order: one wait after the last send is enough.
"""

import json

import pytest

from tests.factories import Tick, TickFactory
from tests.oracle import Oracle
from tests.wait import wait_for_worker


def without(field):
    """A valid message with `field` removed, as raw JSON text."""
    def make(msg: dict) -> str:
        del msg[field]
        return json.dumps(msg)
    return make


def changed(**fields):
    """A valid message with `fields` overwritten, as raw JSON text."""
    return lambda msg: json.dumps({**msg, **fields})


# Each case breaks exactly one thing in a valid message, so the worker rejects it
# for that reason and not an earlier one. Every case keeps the ticker in the raw
# text: the test finds its own DLQ record by it.
INVALID_MESSAGES = [
    pytest.param(lambda m: f"not json {m['ticker']}", id="not-json"),
    pytest.param(without("event_id"), id="missing-event_id"),
    pytest.param(without("price"), id="missing-price"),
    pytest.param(changed(price="abc"), id="price-string"),
    pytest.param(changed(price=0), id="price-zero"),
    pytest.param(changed(price=-1), id="price-negative"),
    pytest.param(changed(event_id="not-a-uuid"), id="event_id-not-uuid"),
    pytest.param(lambda m: json.dumps({**m, "ticker": "1" + m["ticker"]}), id="ticker-starts-with-digit"),
]


def send(kafka, *ticks: Tick) -> None:
    for tick in ticks:
        kafka.send_to_prices(tick.kafka_message(), key=tick.ticker)


def test_duplicate_event_id_is_ignored(kafka, cb_repo, ticker):
    """Rule 5: an event_id already in source_event_ids changes nothing, even with a new price and ts."""
    factory, oracle = TickFactory(ticker), Oracle(ticker)
    ticks = factory.series(3)
    for tick in ticks:
        oracle.accept(tick)

    send(kafka, *ticks, factory.duplicate_of(ticks[0]))  # a copy of the FIRST id, not just the last
    wait_for_worker(kafka)

    oracle.assert_matches(cb_repo.get_analysis(ticker))


def test_tick_older_than_last_ts_is_ignored(kafka, cb_repo, ticker):
    """Rule 6: a tick with ts strictly older than last_ts changes nothing."""
    factory, oracle = TickFactory(ticker), Oracle(ticker)
    ticks = factory.series(3)
    for tick in ticks:
        oracle.accept(tick)

    send(kafka, *ticks, factory.stale())
    wait_for_worker(kafka)

    oracle.assert_matches(cb_repo.get_analysis(ticker))


def test_tick_with_equal_ts_is_accepted(kafka, cb_repo, ticker):
    """Rule 6: an equal ts is not stale, so the tick is accepted."""
    factory, oracle = TickFactory(ticker), Oracle(ticker)
    ticks = [*factory.series(2), factory.same_ts()]
    for tick in ticks:
        oracle.accept(tick)

    send(kafka, *ticks)
    wait_for_worker(kafka)

    oracle.assert_matches(cb_repo.get_analysis(ticker))


@pytest.mark.parametrize("make_raw", INVALID_MESSAGES)
def test_invalid_message_goes_to_dlq(kafka, cb_repo, ticker, make_raw):
    """Rule 7: an invalid message goes to prices.dlq as {error, original}, and nothing is written."""
    raw = make_raw(TickFactory(ticker).next().kafka_message())
    start = kafka.dlq_end_offset()

    kafka.send_to_prices(raw, key=ticker)
    wait_for_worker(kafka)

    mine = [r for r in kafka.read_dlq(start) if ticker in r["original"]]
    assert len(mine) == 1
    assert set(mine[0]) == {"error", "original"}
    assert mine[0]["original"] == raw                       # the raw text, unchanged
    assert isinstance(mine[0]["error"], str) and mine[0]["error"]
    assert cb_repo.get_analysis(ticker) is None


@pytest.mark.sanity
def test_window_keeps_last_5_prices_in_order(kafka, cb_repo, ticker):
    """Rule 1: 20 ticks sent quickly leave the last 5 prices in the window, oldest first."""
    factory, oracle = TickFactory(ticker), Oracle(ticker)
    ticks = factory.rising(20)  # all prices distinct, so any wrong slice or order shows
    for tick in ticks:
        oracle.accept(tick)

    send(kafka, *ticks)  # back to back: no wait for the worker in between
    wait_for_worker(kafka)

    doc = cb_repo.get_analysis(ticker)
    assert doc is not None, f"no analysis document for {ticker}"
    assert doc["window"] == [t.price for t in ticks[-5:]]  # the last 5, oldest first
    oracle.assert_matches(doc)
