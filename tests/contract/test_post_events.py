import math
import sys
import time
from http import HTTPStatus
import pytest

from tests.models import PostPriceResponse

NOW_MS = int(time.time() * 1000)

# Valid ticks: regular values plus the edges of each field's contract.
# "ticker" is a function of the test's unique ticker (T + 8 hex), so no two tests,
# xdist workers or runs share a document. The worker never mixes extreme prices in one window.
VALID_TICKS = [
    # regular values
    pytest.param({"ticker": lambda t: t, "price": 187.5, "ts": NOW_MS}, id="regular", marks=pytest.mark.smoke),
    pytest.param({"ticker": lambda t: t, "price": 410, "ts": NOW_MS}, id="regular-int-price"),
    pytest.param({"ticker": str.lower, "price": 172.25, "ts": NOW_MS}, id="regular-lowercase-ticker"),
    # ticker: 1-10 letters or digits, starting with a letter
    # Length 1 cannot be unique; "Z" is used by this test only, and cleaned up like the others.
    pytest.param({"ticker": lambda _: "Z", "price": 10.0, "ts": NOW_MS}, id="ticker-min-length-1"),
    pytest.param({"ticker": lambda t: t + "9", "price": 10.0, "ts": NOW_MS}, id="ticker-max-length-10"),
    pytest.param({"ticker": lambda t: "tA9" + t[1:8], "price": 10.0, "ts": NOW_MS}, id="ticker-mixed-case-and-digits"),
    # price: any finite JSON number > 0
    pytest.param({"ticker": lambda t: t, "price": math.ulp(0.0), "ts": NOW_MS}, id="price-smallest-positive-float"),
    pytest.param({"ticker": lambda t: t, "price": 0.01, "ts": NOW_MS}, id="price-one-cent"),
    pytest.param({"ticker": lambda t: t, "price": 1, "ts": NOW_MS}, id="price-int-1"),
    pytest.param({"ticker": lambda t: t, "price": sys.float_info.max, "ts": NOW_MS}, id="price-largest-float"),
    # ts: any JSON integer (epoch milliseconds)
    pytest.param({"ticker": lambda t: t, "price": 10.0, "ts": 0}, id="ts-zero-epoch"),
    pytest.param({"ticker": lambda t: t, "price": 10.0, "ts": 2**63 - 1}, id="ts-int64-max"),
    # unknown extra fields are ignored
    pytest.param({"ticker": lambda t: t, "price": 10.0, "ts": NOW_MS, "currency": "USD"}, id="extra-field-ignored"),
]

# Tickers that break the rule (1-10 ASCII letters or digits, starting with a letter).
# Fixed strings, not unique ones: a rejected POST never reaches Kafka, so nothing is stored.
INVALID_TICKERS = [
    pytest.param("ABCDEFGHIJK", id="too-long-11"),
    pytest.param("1ABC", id="starts-with-digit"),
    pytest.param("", id="empty"),
    pytest.param("AB&C", id="special-char"),
    pytest.param("AAPL\n", id="trailing-newline"),  # a regex $ can match before a final newline
    pytest.param(" AAPL", id="leading-space"),
    pytest.param("AAPL ", id="trailing-space"),
    pytest.param("ÉTAT", id="non-ascii-letter"),  # "ÉTAT": a \w pattern would accept it
    pytest.param("A١", id="non-ascii-digit"),  # Arabic-Indic one: a \d pattern would accept it
    pytest.param(123, id="number"),
    pytest.param(None, id="null"),
    pytest.param(["A"], id="list"),
]


@pytest.mark.parametrize("event", VALID_TICKS)
def test_valid_events(api_client, ticker, tickers_to_clean, event):
    """POST /v1/prices with a valid tick returns 202 and a UUID4 event_id."""
    sent = event["ticker"](ticker)
    tickers_to_clean.append(sent.upper())  # the API stores it uppercased
    body = {**event, "ticker": sent}

    response = api_client.post_price(body)

    assert response.status_code == HTTPStatus.ACCEPTED, response.text
    # Schema check: exactly one key, event_id, a canonical UUID4 string.
    # Raises pydantic.ValidationError (listing every problem) if the body breaks the contract.
    PostPriceResponse.model_validate_json(response.content)

@pytest.mark.parametrize("bad_ticker", INVALID_TICKERS)
def test_invalid_ticker_is_rejected(api_client, bad_ticker):
    """POST /v1/prices with a ticker that breaks the rule returns 422, blaming the ticker."""
    response = api_client.post_price({"ticker": bad_ticker, "price": 10.0, "ts": NOW_MS})

    assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY, response.text
    assert response.json()["detail"][0]["loc"] == ["body", "ticker"]


def test_missing_ticker_is_rejected(api_client):
    """POST /v1/prices without a ticker returns 422, reporting the field as missing."""
    response = api_client.post_price({"price": 10.0, "ts": NOW_MS})

    assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY, response.text
    error = response.json()["detail"][0]
    assert (error["type"], error["loc"]) == ("missing", ["body", "ticker"])
