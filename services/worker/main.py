"""StockPulse worker: turns price ticks from Kafka into analysis documents in Couchbase.

Per message (one at a time, so order within a partition is kept):
  1. Parse and validate. Invalid -> DLQ, flush, commit.
  2. Read analysis::{T}. Duplicate or stale -> commit without a write.
  3. Write: insert (new document) or replace with CAS (update).
  4. DEL analysis:{T} in Redis (a failure is only a WARNING).
  5. Commit the offset synchronously.
Any Couchbase or DLQ failure that survives the retries stops the worker with
exit code 1 before the commit, so the message is redelivered after the restart.
"""

import json
import logging
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, TypeVar

import redis
from confluent_kafka import Consumer, KafkaException, Producer
from couchbase.auth import PasswordAuthenticator
from couchbase.cluster import Cluster
from couchbase.diagnostics import ServiceType
from couchbase.exceptions import (
    CasMismatchException,
    CouchbaseException,
    DocumentExistsException,
    DocumentNotFoundException,
)
from couchbase.options import ClusterOptions, ReplaceOptions, WaitUntilReadyOptions
from redis.exceptions import RedisError

import analysis
import config

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("worker")

T = TypeVar("T")

# Another writer changed the document between our read and our write.
WRITE_CONFLICTS = (DocumentExistsException, CasMismatchException, DocumentNotFoundException)


class FatalError(Exception):
    """Stop with exit code 1. The current message is not committed, so it is redelivered."""


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def connect_couchbase(attempts: int = 30):
    """Connect, open the bucket and wait until KV works. Returns the default collection."""
    for attempt in range(1, attempts + 1):
        try:
            # "pyright: ignore" here and below: the Couchbase SDK's type hints name a different
            # ClusterOptions/ReplaceOptions class than the documented couchbase.options ones.
            options = ClusterOptions(PasswordAuthenticator(config.CB_USER, config.CB_PASS))
            cluster = Cluster(config.CB_URL, options)  # pyright: ignore[reportArgumentType]
            bucket = cluster.bucket(config.BUCKET)
            cluster.wait_until_ready(timedelta(seconds=10), WaitUntilReadyOptions(service_types=[ServiceType.KeyValue]))
            log.info("connected to Couchbase at %s, bucket %s", config.CB_URL, config.BUCKET)
            return bucket.default_collection()
        except CouchbaseException as exc:
            log.warning("Couchbase not ready (attempt %d/%d): %s", attempt, attempts, exc)
            time.sleep(2)
    raise FatalError(f"could not connect to Couchbase at {config.CB_URL}")


class Worker:
    def __init__(self):
        self.collection = connect_couchbase()
        self.cache = redis.Redis.from_url(config.REDIS_URL, socket_timeout=2, socket_connect_timeout=2)
        self.dlq = Producer(
            {"bootstrap.servers": config.KAFKA_BOOTSTRAP, "acks": "all", "enable.idempotence": True}
        )
        self.consumer = Consumer(
            {
                "bootstrap.servers": config.KAFKA_BOOTSTRAP,
                "group.id": config.GROUP_ID,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",  # a new group starts at the oldest tick
                "max.poll.interval.ms": config.MAX_POLL_INTERVAL_MS,
                "session.timeout.ms": 10_000,  # a crashed worker leaves the group quickly
            }
        )
        self.bugs = analysis.Bugs(
            no_dedup=config.BUG_NO_DEDUP,
            accept_stale=config.BUG_ACCEPT_STALE,
            window_6=config.BUG_WINDOW_6,
            no_clamp=config.BUG_NO_CLAMP,
            summary_sign=config.BUG_SUMMARY_SIGN,
        )
        self.running = True
        self.assigned = False

    # ------------------------------------------------------------ main loop
    def run(self) -> None:
        self.consumer.subscribe([config.PRICES_TOPIC], on_assign=self._on_assign, on_revoke=self._on_revoke)
        while self.running:
            if self.assigned:
                Path(config.HEARTBEAT_FILE).touch()
            msg = self.consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log.warning("consumer error: %s", msg.error())
                continue
            self.handle(msg)

    def _on_assign(self, _consumer, partitions):
        self.assigned = True
        log.info("assigned partitions: %s", sorted(p.partition for p in partitions))

    def _on_revoke(self, _consumer, partitions):
        self.assigned = False
        log.info("revoked partitions: %s", sorted(p.partition for p in partitions))

    def close(self) -> None:
        self.consumer.close()  # leaves the group; commits nothing (auto commit is off)
        self.dlq.flush(5)

    # ------------------------------------------------------------ one message
    def handle(self, msg) -> None:
        where = f"partition={msg.partition()} offset={msg.offset()}"
        try:
            tick = analysis.parse_tick(msg.value())
            outcome, written = self.apply(tick)
        except analysis.InvalidMessage as exc:
            if config.BUG_SWALLOW_INVALID:
                self.commit(msg)
                log.info("outcome=dropped reason=%r %s (BUG_SWALLOW_INVALID)", exc.reason, where)
                return
            self.send_to_dlq(msg.value(), exc.reason)
            self.commit(msg)
            log.info("outcome=dlq reason=%r %s", exc.reason, where)
            return

        self.commit(msg)
        if written is not None:  # accepted
            log.info(
                "outcome=%s ticker=%s event_id=%s %s price=%s window=%s score=%s",
                outcome, tick.ticker, tick.event_id, where, tick.price, written["window"], written["score"],
            )
        else:
            log.info("outcome=%s ticker=%s event_id=%s ts=%s %s", outcome, tick.ticker, tick.event_id, tick.ts, where)

    def apply(self, tick: analysis.Tick) -> tuple[str, dict | None]:
        """Read, check, write.

        Returns ("accepted", the document just written), or ("duplicate" | "stale", None).
        """
        key = f"analysis::{tick.ticker}"
        for _ in range(config.MAX_CAS_CONFLICTS):
            current, cas = self._read(key)
            verdict = analysis.check_tick(current, tick, self.bugs)
            if verdict:
                return verdict, None
            new_doc = analysis.build_document(current, tick, utc_now(), self.bugs)
            try:
                if current is None:
                    self._with_retries(f"insert {key}", lambda: self.collection.insert(key, new_doc))
                else:
                    self._with_retries(
                        f"replace {key}",
                        lambda: self.collection.replace(
                            key, new_doc, ReplaceOptions(cas=cas)  # pyright: ignore[reportArgumentType]
                        ),
                    )
            except WRITE_CONFLICTS as exc:
                log.warning("write conflict on %s (%s): re-reading", key, type(exc).__name__)
                continue
            self._invalidate_cache(tick.ticker)
            return "accepted", new_doc
        raise FatalError(f"{config.MAX_CAS_CONFLICTS} write conflicts in a row on {key}")

    # ------------------------------------------------------------ Couchbase
    def _read(self, key: str) -> tuple[dict | None, int | None]:
        """Return (document, cas), or (None, None) if the document does not exist."""
        try:
            result = self._with_retries(f"get {key}", lambda: self.collection.get(key))
        except DocumentNotFoundException:
            return None, None
        return result.content_as[dict], result.cas

    def _with_retries(self, what: str, operation: Callable[[], T]) -> T:
        """Run a Couchbase operation, retrying CB_WRITE_RETRIES times with backoff."""
        delay = config.CB_RETRY_BACKOFF_S
        for attempt in range(config.CB_WRITE_RETRIES + 1):
            try:
                return operation()
            except WRITE_CONFLICTS:
                raise  # not a failure: the caller re-reads
            except CouchbaseException as exc:
                if attempt == config.CB_WRITE_RETRIES:
                    raise FatalError(f"{what} failed after {config.CB_WRITE_RETRIES} retries: {exc}") from exc
                log.warning(
                    "%s failed (retry %d/%d in %.1fs): %s", what, attempt + 1, config.CB_WRITE_RETRIES, delay, exc
                )
                time.sleep(delay)
                delay *= 2
        raise AssertionError("unreachable: the last attempt either returns or raises")

    # ------------------------------------------------------------ Redis
    def _invalidate_cache(self, ticker: str) -> None:
        if config.BUG_NO_CACHE_INVALIDATION:
            return
        key = f"analysis:{ticker}"
        try:
            self.cache.delete(key)
        except RedisError as exc:  # the 60 s TTL limits how long the cache can be stale
            log.warning("redis DEL %s failed, the cache may be stale for up to 60 s: %s", key, exc)

    # ------------------------------------------------------------ Kafka
    def send_to_dlq(self, raw: bytes | None, reason: str) -> None:
        original = raw.decode("utf-8", errors="replace") if raw is not None else ""
        errors = []
        try:
            self.dlq.produce(
                config.DLQ_TOPIC,
                value=json.dumps({"error": reason, "original": original}).encode(),
                on_delivery=lambda err, _msg: errors.append(err) if err else None,
            )
        except (BufferError, KafkaException) as exc:
            raise FatalError(f"DLQ produce failed: {exc}") from exc
        pending = self.dlq.flush(config.DLQ_FLUSH_TIMEOUT_S)
        if pending or errors:  # commit only if the DLQ message is really stored
            raise FatalError(f"DLQ publish failed: pending={pending} errors={errors}")

    def commit(self, msg) -> None:
        try:
            self.consumer.commit(message=msg, asynchronous=False)
        except KafkaException as exc:
            # The work is done; a redelivery is harmless (duplicates are ignored).
            log.error("commit failed for partition=%s offset=%s: %s", msg.partition(), msg.offset(), exc)


def main() -> int:
    config.warn_enabled_bugs()
    worker = Worker()

    def stop(signum, _frame):
        log.info("signal %s received, stopping", signum)
        worker.running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        worker.run()
        return 0
    except FatalError as exc:
        log.critical("stopping with exit code 1: %s", exc)
        return 1
    finally:
        worker.close()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except FatalError as exc:  # failed before the loop started (e.g. Couchbase unreachable)
        log.critical("could not start: %s", exc)
        sys.exit(1)
