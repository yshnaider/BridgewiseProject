"""StockPulse API: accepts price ticks and serves per-ticker analysis."""

import json
import logging
import secrets
import uuid
from contextlib import asynccontextmanager
from datetime import timedelta

import redis
from couchbase.cluster import Cluster
from couchbase.collection import Collection
from couchbase.exceptions import CouchbaseException, DocumentNotFoundException
from couchbase.n1ql import QueryScanConsistency
from couchbase.options import ExistsOptions, QueryOptions
from fastapi import Depends, FastAPI, Query, Request
from fastapi.responses import JSONResponse, Response
from fastapi.security import APIKeyHeader
from redis.exceptions import RedisError

from . import config
from .clients import KafkaPublisher, PublishError, connect_couchbase, connect_redis
from .models import PriceTick

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("api")

# Created at startup (see lifespan).
publisher: KafkaPublisher
cluster: Cluster
collection: Collection
cache: redis.Redis

LIST_QUERY = (
    f"SELECT s.* FROM `{config.BUCKET}` s "
    "WHERE META(s).id LIKE 'analysis::%' AND s.score >= $min_score "
    "ORDER BY s.score DESC, s.ticker ASC "
    "LIMIT $limit"
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global publisher, cluster, collection, cache
    config.warn_enabled_bugs()
    publisher = KafkaPublisher(config.KAFKA_BOOTSTRAP, config.DELIVERY_TIMEOUT_MS)
    cluster, collection = connect_couchbase(config.CB_URL, config.CB_USER, config.CB_PASS, config.BUCKET)
    cache = connect_redis(config.REDIS_URL)
    yield
    publisher.close()
    cluster.close()


app = FastAPI(
    title="StockPulse API",
    version="1.0.0",
    lifespan=lifespan,
    # Swagger UI (/docs) keeps the key entered under "Authorize" across page reloads.
    swagger_ui_parameters={"persistAuthorization": True},
)

# Documentation only: declares the X-API-Key header in the OpenAPI spec, so Swagger UI
# shows an "Authorize" button and sends the key. auto_error=False: it never rejects a
# request. The real check is the middleware below, which runs before validation.
api_key_doc = APIKeyHeader(name="X-API-Key", auto_error=False)
DOCUMENT_API_KEY = [Depends(api_key_doc)]


# ------------------------------------------------------------------ auth
# A middleware (not a dependency) so the key is checked before anything else:
# a request with a bad key AND a bad body gets 401, never 422.
@app.middleware("http")
async def require_api_key(request: Request, call_next):
    path = request.url.path.rstrip("/")
    needs_key = path.startswith("/v1/")
    if config.BUG_LIST_NO_AUTH and request.method == "GET" and path == "/v1/analysis":
        needs_key = False
    if needs_key:
        given = request.headers.get("x-api-key", "")
        if not secrets.compare_digest(given.encode(), config.API_KEY.encode()):
            return JSONResponse({"detail": "missing or invalid X-API-Key"}, status_code=401)
    return await call_next(request)


# ------------------------------------------------------------------ endpoints
# Plain `def` endpoints: FastAPI runs them in a thread pool, which suits the
# blocking Kafka/Couchbase/Redis clients.


@app.post("/v1/prices", status_code=202, dependencies=DOCUMENT_API_KEY)
def post_price(tick: PriceTick):
    event_id = str(uuid.uuid4())
    message = {"event_id": event_id, "ticker": tick.ticker, "price": tick.price, "ts": tick.ts}
    try:
        publisher.publish(config.PRICES_TOPIC, key=tick.ticker, value=json.dumps(message).encode())
    except PublishError as exc:
        log.error("could not publish %s: %s", event_id, exc)
        return JSONResponse({"detail": "could not publish the tick to Kafka"}, status_code=503)
    return {"event_id": event_id}


@app.get("/v1/analysis/{ticker}", dependencies=DOCUMENT_API_KEY)
def get_analysis(ticker: str):
    ticker = ticker.upper()
    cache_key = f"analysis:{ticker}"

    try:
        cached = cache.get(cache_key)
    except RedisError as exc:  # cache down: serve from Couchbase
        log.warning("redis GET %s failed: %s", cache_key, exc)
        cached = None
    if cached is not None:
        return Response(cached, media_type="application/json", headers={"X-Cache": "HIT"})

    try:
        doc = collection.get(f"analysis::{ticker}").content_as[dict]
    except DocumentNotFoundException:
        return JSONResponse(
            {"detail": f"no analysis for ticker {ticker}"},
            status_code=404,
            headers={"X-Cache": "MISS"},
        )
    except CouchbaseException as exc:
        log.error("couchbase GET analysis::%s failed: %s", ticker, exc)
        return JSONResponse({"detail": "couchbase unavailable"}, status_code=503)

    body = json.dumps(doc)
    try:
        if config.BUG_CACHE_NO_TTL:
            cache.set(cache_key, body)
        else:
            cache.set(cache_key, body, ex=config.CACHE_TTL_SECONDS)
    except RedisError as exc:
        log.warning("redis SET %s failed: %s", cache_key, exc)
    return Response(body, media_type="application/json", headers={"X-Cache": "MISS"})


@app.get("/v1/analysis", dependencies=DOCUMENT_API_KEY)
def list_analysis(
    min_score: float = Query(0, ge=0, le=10, allow_inf_nan=False),
    limit: int = Query(20, ge=1, le=100),
):
    try:
        # The "pyright: ignore" comments in this file silence a type-hint bug in the
        # Couchbase SDK: couchbase.options.QueryOptions (the documented class, used here)
        # is a different class from the one couchbase.cluster names in its signatures.
        result = cluster.query(
            LIST_QUERY,
            QueryOptions(  # pyright: ignore[reportArgumentType]
                named_parameters={"min_score": min_score, "limit": limit},
                scan_consistency=QueryScanConsistency.REQUEST_PLUS,
                timeout=timedelta(seconds=10),
            ),
        )
        items = list(result.rows())
    except CouchbaseException as exc:
        log.error("list query failed: %s", exc)
        return JSONResponse({"detail": "couchbase unavailable"}, status_code=503)
    return {"items": items, "count": len(items)}


@app.get("/health")
def health():
    checks = {
        "kafka": lambda: publisher.check(config.PRICES_TOPIC, timeout_s=2),
        "couchbase": lambda: (
            collection.exists("health::probe", ExistsOptions(timeout=timedelta(seconds=2))),  # pyright: ignore[reportArgumentType]
            cluster.query("SELECT 1", QueryOptions(timeout=timedelta(seconds=2))).execute(),  # pyright: ignore[reportArgumentType]
        ),
        "redis": lambda: cache.ping(),
    }
    status = {}
    for name, check in checks.items():
        try:
            check()
            status[name] = "ok"
        except Exception as exc:  # any failure means "down"
            log.warning("health: %s is down: %s", name, exc)
            status[name] = "error"
    code = 200 if all(v == "ok" for v in status.values()) else 503
    return JSONResponse(status, status_code=code)
