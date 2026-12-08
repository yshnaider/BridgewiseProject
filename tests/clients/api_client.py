"""HTTP client for the StockPulse API: one method per endpoint, so paths live only here.

Methods return the raw httpx.Response and assert nothing: contract tests need to
see 401/404/422 responses and their headers. For anything a method does not
cover (malformed body, other HTTP method), use self.client directly.

Every request is reported (logger "test.api" + an Allure step) with its status,
X-Cache header, and request and response bodies. Requests made through self.client
directly are reported too. The key itself is never reported.
"""
import logging
from urllib.parse import quote

import httpx

from tests.report import action

log = logging.getLogger("test.api")
logging.getLogger("httpx").setLevel(logging.WARNING)  # its one-line log would duplicate ours

PRICES = "/v1/prices"
ANALYSIS = "/v1/analysis"
HEALTH = "/health"


class ApiClient:
    def __init__(self, base_url: str, api_key: str | None = None) -> None:
        # api_key=None: no X-API-Key header at all (for auth tests).
        # httpx can't remove a client header per request, so "missing" needs its own client.
        headers = {"X-API-Key": api_key} if api_key is not None else {}
        self.client = httpx.Client(
            base_url=base_url, headers=headers, timeout=5.0,
            event_hooks={"response": [log_exchange]},
        )

    def post_price(self, body: dict, headers: dict | None = None) -> httpx.Response:
        """POST /v1/prices with `body` as JSON."""
        return self.client.post(PRICES, json=body, headers=headers)

    def get_analysis(self, ticker: str, headers: dict | None = None) -> httpx.Response:
        """GET /v1/analysis/{ticker}. The ticker is URL-escaped, so "A/B" or "A?x" stay one path segment."""
        return self.client.get(f"{ANALYSIS}/{quote(ticker, safe='')}", headers=headers)

    def list_analysis(self, headers: dict | None = None, **params) -> httpx.Response:
        """GET /v1/analysis with query parameters, e.g. list_analysis(min_score=5, limit=10)."""
        return self.client.get(ANALYSIS, params=params, headers=headers)

    def health(self) -> httpx.Response:
        """GET /health (needs no key)."""
        return self.client.get(HEALTH)

    def close(self) -> None:
        """Close the connection pool."""
        self.client.close()


def log_exchange(response: httpx.Response) -> None:
    """Report one request and its response: method, path -> status, X-Cache; both bodies."""
    request = response.request
    response.read()  # the hook runs before the body is read
    no_key = "" if "x-api-key" in request.headers else " (no X-API-Key)"
    cache = f" X-Cache: {response.headers['x-cache']}" if "x-cache" in response.headers else ""
    action(
        log,
        f"API: {request.method} {request.url.raw_path.decode()}{no_key} -> {response.status_code}{cache}",
        request=request.content,
        response=response.text,
    )
