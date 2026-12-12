"""Shared pytest fixtures.

- Session-scoped clients: API, Kafka, Couchbase, Redis.
- Health gate: stop the session early when GET /health is not 200.
- Per-test unique ticker, plus cleanup of its documents and cache keys.
- Allure Environment panel: addresses, bug switches on, random seed.
"""

import re
import subprocess
import uuid
from pathlib import Path

import httpx
import pytest

# Must run before tests.oracle is first imported: gives its asserts pytest's
# detailed failure output (per-key dict diff), as in test files.
pytest.register_assert_rewrite("tests.oracle")

from tests.clients.api_client import ApiClient  # noqa: E402 (after the rewrite hook on purpose)
from tests.clients.couchbase_repo import CouchbaseRepo
from tests.clients.kafka_client import KafkaClient
from tests.clients.redis_client import RedisCache
from tests.config import get_settings
from tests.wait import wait_until

TESTS_DIR = Path(__file__).resolve().parent
ROOT = TESTS_DIR.parent  # where docker-compose.yml is


def group_folders() -> list[str]:
    """The folders under tests/ that hold test files: contract, kafka, cache, ..."""
    return sorted(p.parent.name for p in TESTS_DIR.glob("*/test_*.py"))


def pytest_configure(config):
    """Register a marker per test folder that pytest.ini does not list yet.

    pytest.ini lists the known groups with a description; this keeps a new folder
    usable with -m (and --strict-markers happy) before it is added there.
    """
    registered = {line.split(":")[0].strip() for line in config.getini("markers")}
    for group in set(group_folders()) - registered:
        config.addinivalue_line("markers", f"{group}: tests in tests/{group}/")


def pytest_itemcollected(item):
    """Add the markers that follow from where a test is and how it is tagged.

    - its folder name, so `pytest -m kafka` runs tests/kafka/;
    - sanity on every smoke test, and regression on every test: the levels are
      nested (smoke inside sanity inside regression), see pytest.ini.

    Runs during collection, before -m deselects anything.
    """
    parts = item.path.relative_to(TESTS_DIR).parts
    if len(parts) > 1:
        item.add_marker(parts[0])
    if item.get_closest_marker("smoke"):
        item.add_marker("sanity")
    item.add_marker("regression")


def pytest_sessionfinish(session):
    """Write the Allure Environment panel (environment.properties in the results folder).

    Only the main process writes it, once, after every xdist worker has finished.
    """
    config = session.config
    results = config.getoption("allure_report_dir", None)
    if not results or hasattr(config, "workerinput") or config.option.collectonly:
        return
    settings = get_settings()
    environment = {
        "API": settings.base_url,
        "KAFKA": settings.host_kafka_bootstrap,
        "COUCHBASE": settings.host_cb_url,
        "REDIS": re.sub(r"//[^/@]*@", "//", settings.host_redis_url),  # never a password
        "BUG_SWITCHES_ON": bug_switches_on(),
        "RANDOM_SEED": config.getoption("randomly_seed", "pytest-randomly off"),
        "XDIST_WORKERS": config.getoption("numprocesses", None) or "none",
    }
    lines = "".join(f"{key} = {value}\n" for key, value in environment.items())
    Path(results).mkdir(parents=True, exist_ok=True)
    (Path(results) / "environment.properties").write_text(lines, encoding="utf-8")


def bug_switches_on() -> str:
    """The switches the running api and worker logged at startup ("BUG SWITCH ON: X")."""
    try:
        logs = subprocess.run(
            ["docker", "compose", "logs", "--no-log-prefix", "api", "worker"],
            cwd=ROOT, capture_output=True, text=True, timeout=15, check=True,
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return "unknown (docker compose logs failed)"
    return ", ".join(sorted(set(re.findall(r"BUG SWITCH ON: ([A-Z_0-9]+)", logs)))) or "none"


@pytest.fixture(scope="session", autouse=True)
def health_check(anon_client):
    """Stop the whole session if the stack is not healthy.

    /health needs no API key, so anon_client keeps this gate independent of API_KEY.
    """
    try:
        response = anon_client.health()
    except httpx.HTTPError as exc:
        pytest.exit(f"Health check: API unreachable ({exc!r}). Run `make up`.", returncode=3)
    if response.status_code != 200:
        pytest.exit(
            f"Health check failed: {response.status_code} {response.text}",
            returncode=3,
        )

@pytest.fixture(scope="session")
def api_client():
    settings = get_settings()
    client = ApiClient(
        base_url=settings.base_url,
        api_key=settings.api_key.get_secret_value()
    )
    yield client
    client.close()


@pytest.fixture(scope="session")
def anon_client():
    """API client that sends no X-API-Key header. Use it for 401 tests,
    never pop the header from the shared api_client."""
    client = ApiClient(base_url=get_settings().base_url)
    yield client
    client.close()


@pytest.fixture(scope="session")
def cb_repo():
    settings = get_settings()
    repo = CouchbaseRepo(settings.host_cb_url, settings.cb_user, settings.cb_pass.get_secret_value())
    yield repo
    repo.close()


@pytest.fixture(scope="session")
def redis_cache():
    cache = RedisCache(get_settings().host_redis_url)
    yield cache
    cache.close()


@pytest.fixture(scope="session")
def kafka():
    client = KafkaClient(get_settings().host_kafka_bootstrap)
    yield client
    client.close()


@pytest.fixture
def tickers_to_clean(cb_repo, redis_cache, kafka):
    """List of tickers (as the API stores them, uppercase) to clean up after the test.

    Teardown first waits until the worker has handled every message that was in
    `prices` when the test ended. Otherwise a tick still in flight could re-create
    the document right after it was deleted. Then: Couchbase document, then Redis key
    (in that order, so a GET in between cannot re-cache the old document).
    """
    tickers: list[str] = []
    yield tickers
    if not tickers:
        return
    end_offsets = kafka.prices_end_offsets()
    wait_until(
        lambda: kafka.worker_caught_up(end_offsets),
        timeout=15,
        msg=f"cleanup of {tickers}: worker did not catch up with `prices`; is it running?",
    )
    for ticker in tickers:
        cb_repo.remove_analysis(ticker)
        redis_cache.delete(ticker)


@pytest.fixture
def ticker(tickers_to_clean):
    """A ticker no other test uses: T + 8 uppercase hex characters, cleaned up afterwards.

    uuid4 draws from os.urandom, so pytest-randomly's reseeding of `random`
    cannot make two tests (or two xdist workers) get the same value.
    """
    value = "T" + uuid.uuid4().hex[:8].upper()
    tickers_to_clean.append(value)
    return value
