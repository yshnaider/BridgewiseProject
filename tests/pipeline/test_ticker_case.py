"""Ticker case: the API uppercases the ticker, so the worker stores it under the uppercase key."""

import time
from http import HTTPStatus

import pytest

from tests.wait import wait_for_analysis


@pytest.mark.smoke
def test_lowercase_ticker_is_stored_uppercased(api_client, cb_repo, ticker):
    """A lowercase ticker in POST /v1/prices is stored and served under its uppercase form."""
    event = {"ticker": ticker.lower(), "price": 10.0, "ts": int(time.time() * 1000)}

    post = api_client.post_price(event)
    assert post.status_code == HTTPStatus.ACCEPTED, post.text

    # Read back with the UPPERCASE ticker: SPEC.md only says POST uppercases.
    analysis = wait_for_analysis(api_client, ticker)
    assert analysis["ticker"] == ticker
    # Couchbase keys are case-sensitive: the document must be under analysis::{TICKER}.
    assert cb_repo.get_analysis(ticker) is not None
