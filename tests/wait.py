"""wait_until(fn, timeout, msg): poll until fn() is truthy, else fail with msg.

wait_for_worker(kafka): the default wait after sending ticks. Returns once the worker
has handled every message already in `prices`, accepted or ignored.

wait_for_analysis(api_client, ticker): black-box wait through the public API only.
Use it after a single tick: it returns as soon as the document exists, and its
200 GET stores the document in the Redis cache.
"""

import logging
import time
from collections.abc import Callable
from http import HTTPStatus

import allure
import pytest

from tests.clients.api_client import ApiClient
from tests.clients.kafka_client import KafkaClient

log = logging.getLogger("test.wait")


def wait_until(
    fn,
    timeout: float = 10.0,
    msg: str | Callable[[], str] = "condition not met",
    interval: float = 0.05,
):
    """Call fn() until it returns something truthy and return that value.

    Fails the test with msg (plus the timeout) if it never does. msg may be a
    function, so the message can include the last value seen.
    """
    deadline = time.monotonic() + timeout
    while True:
        result = fn()
        if result:
            return result
        if time.monotonic() >= deadline:
            text = msg() if callable(msg) else msg
            pytest.fail(f"{text} (after {timeout}s)")
        time.sleep(interval)


def wait_for_worker(kafka: KafkaClient, timeout: float = 15.0) -> None:
    """Wait until the worker has committed every message that is in `prices` now.

    Call it after the sends: each send waits for the broker's ack, so they are all
    inside the snapshot. The worker commits only after its Couchbase write and Redis
    DEL, so afterwards the document and the cache are final for those messages.
    It waits for the whole topic, including other xdist workers' messages.
    """
    end = kafka.prices_end_offsets()
    started = time.monotonic()
    with allure.step(f"Wait: worker commits prices up to end offsets {end}"):
        wait_until(
            lambda: kafka.worker_caught_up(end),
            timeout,
            msg=lambda: f"worker did not catch up with `prices`: end offsets {end}, "
            f"committed {kafka.worker_committed_offsets()}; is it running?",
        )
    log.info("Wait: worker caught up with prices end offsets %s in %.2f s", end, time.monotonic() - started)


def wait_for_analysis(api_client: ApiClient, ticker: str, timeout: float = 10.0) -> dict:
    """GET /v1/analysis/{ticker} until it returns 200, and return the JSON body."""
    responses = []  # wait_until calls ready() at least once, so responses[-1] always exists

    def ready() -> bool:
        responses.append(api_client.get_analysis(ticker))
        return responses[-1].status_code == HTTPStatus.OK

    started = time.monotonic()
    with allure.step(f"Wait: GET /v1/analysis/{ticker} returns 200"):  # the GETs become sub-steps
        wait_until(
            ready,
            timeout,
            msg=lambda: f"analysis for {ticker} never appeared; last GET: "
            f"{responses[-1].status_code} {responses[-1].text}",
        )
    log.info("Wait: analysis for %s appeared after %.2f s (%s GETs)", ticker, time.monotonic() - started, len(responses))
    return responses[-1].json()
