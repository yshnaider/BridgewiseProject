"""X-API-Key authentication, across all endpoints.

Catches BUG_LIST_NO_AUTH (the list endpoint skips the key check).
"""

import pytest
from http import HTTPStatus
from tests.config import get_settings

AUTH_ERROR = {"detail": "missing or invalid X-API-Key"}

# Every endpoint that requires the key, as call(client, headers) -> response.
# Request details are valid, so only the key can fail.
PROTECTED = [
    pytest.param(lambda c, h: c.post_price({"ticker": "AAPL", "price": 1.0, "ts": 1}, headers=h), id="post-prices"),
    pytest.param(lambda c, h: c.get_analysis("AAPL", headers=h), id="get-analysis"),
    pytest.param(lambda c, h: c.list_analysis(headers=h), id="list-analysis"),
]

# None = no X-API-Key header at all (anon_client never has one).
BAD_KEYS = [
    pytest.param(None, id="missing"),
    pytest.param("", id="empty"),
    pytest.param("wrong-key", id="wrong"),
]

# Requests that would be 422 with a valid key: auth must still answer first.
INVALID_REQUESTS = [
    pytest.param(lambda c: c.post_price({"ticker": "1"}), id="post-prices-invalid-body"),
    pytest.param(lambda c: c.list_analysis(min_score=99), id="list-analysis-out-of-range"),
]


@pytest.mark.parametrize("call", PROTECTED)
@pytest.mark.parametrize("key", BAD_KEYS)
def test_protected_endpoint_rejects_bad_key(anon_client, call, key):
    """A missing, empty or wrong X-API-Key returns 401 with the auth error body."""
    headers = {} if key is None else {"X-API-Key": key}

    response = call(anon_client, headers)

    assert response.status_code == HTTPStatus.UNAUTHORIZED, response.text
    assert response.json() == AUTH_ERROR


@pytest.mark.parametrize("call", INVALID_REQUESTS)
def test_auth_is_checked_before_validation(anon_client, call):
    """No key plus an invalid request returns 401, not 422."""
    response = call(anon_client)

    assert response.status_code == HTTPStatus.UNAUTHORIZED, response.text
    assert response.json() == AUTH_ERROR


@pytest.mark.smoke
def test_health_needs_no_key(anon_client):
    """GET /health is open. Also shows the 401s above come from the key, not a dead API."""
    response = anon_client.health()

    assert response.status_code == HTTPStatus.OK, response.text


def test_header_name_is_case_insensitive(anon_client):
    """HTTP header names are case-insensitive: a valid key under 'x-api-key' is accepted."""
    key = get_settings().api_key.get_secret_value()

    response = anon_client.list_analysis(headers={"x-api-key": key})

    assert response.status_code == HTTPStatus.OK, response.text
