import json

import pytest

from tests.factories import Tick, TickFactory
from tests.oracle import Oracle
from tests.wait import wait_for_worker


def post_tick(api_client, tick: Tick) -> str:
    """POST the tick and return the event_id the API assigned."""
    response = api_client.post_price(tick.api_body())
    assert response.status_code == 202, response.text
    return response.json()["event_id"]


def get_analysis_ok(api_client, ticker: str):
    """GET the analysis and assert 200, so a 404 fails with the body, not a header KeyError."""
    response = api_client.get_analysis(ticker)
    assert response.status_code == 200, response.text
    return response


@pytest.mark.smoke
def test_first_miss_second_hit_api_header(api_client, kafka, ticker):
    tick = TickFactory(ticker).next()
    assert api_client.post_price(tick.api_body()).status_code == 202
    wait_for_worker(kafka)                    # document written, cache key deleted

    first = api_client.get_analysis(ticker)
    second = api_client.get_analysis(ticker)

    assert first.headers["X-Cache"] == "MISS"
    assert second.headers["X-Cache"] == "HIT"
    assert second.json() == first.json()      # the cache returns the same document


def test_first_miss_second_hit_redis(api_client, kafka, redis_cache, ticker):
    """The MISS stores the document in Redis with a TTL; the HIT is served from it."""
    tick = TickFactory(ticker).next()
    assert api_client.post_price(tick.api_body()).status_code == 202
    wait_for_worker(kafka)                    # document written, cache key deleted

    # Key by the fixture's ticker (uppercase, like the API's key), not tick.ticker.
    assert redis_cache.get(ticker) is None    # nothing cached before the first GET

    first = api_client.get_analysis(ticker)
    assert first.headers["X-Cache"] == "MISS"
    cached = redis_cache.get(ticker)
    assert cached is not None                 # the MISS stored the document
    assert json.loads(cached) == first.json()
    assert 0 < redis_cache.ttl(ticker) <= 60  # with an expiry (-1 would mean none)

    second = api_client.get_analysis(ticker)
    assert second.headers["X-Cache"] == "HIT"
    assert second.json() == first.json()      # the cache returns the same document


@pytest.mark.sanity
def test_new_tick_invalidates_cache(api_client, kafka, redis_cache, ticker):
    """A new tick deletes the cached document: the next GET is a MISS with the new values."""
    factory, oracle = TickFactory(ticker), Oracle(ticker)
    first_tick = factory.next()
    oracle.accept(first_tick, event_id=post_tick(api_client, first_tick))
    wait_for_worker(kafka)

    get_analysis_ok(api_client, ticker)                    # MISS: caches the 1-tick document
    assert get_analysis_ok(api_client, ticker).headers["X-Cache"] == "HIT"

    second_tick = factory.jump(10)                      # a clearly different price
    oracle.accept(second_tick, event_id=post_tick(api_client, second_tick))
    wait_for_worker(kafka)                              # the worker wrote, then DELeted the key

    after = get_analysis_ok(api_client, ticker)
    assert after.headers["X-Cache"] == "MISS"           # a HIT here would serve stale data
    assert after.json()["ticks_count"] == 2
    assert after.json()["last_price"] == second_tick.price
    oracle.assert_matches(after.json())


def test_deleted_key_is_rebuilt_from_couchbase(api_client, kafka, redis_cache, cb_repo, ticker):
    """Deleting the Redis key by hand gives a MISS that is rebuilt from Couchbase."""
    post_tick(api_client, TickFactory(ticker).next())
    wait_for_worker(kafka)
    get_analysis_ok(api_client, ticker)                    # MISS: fills the cache
    assert redis_cache.get(ticker) is not None

    redis_cache.delete(ticker)
    assert redis_cache.get(ticker) is None

    rebuilt = get_analysis_ok(api_client, ticker)
    assert rebuilt.headers["X-Cache"] == "MISS"
    assert rebuilt.json() == cb_repo.get_analysis(ticker)     # read from Couchbase
    cached = redis_cache.get(ticker)
    assert cached is not None                                 # and cached again
    assert json.loads(cached) == rebuilt.json()
    assert 0 < redis_cache.ttl(ticker) <= 60

    again = get_analysis_ok(api_client, ticker)
    assert again.headers["X-Cache"] == "HIT"
    assert again.json() == rebuilt.json()
