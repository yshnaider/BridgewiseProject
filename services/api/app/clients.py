"""Thin wrappers around the Kafka, Couchbase and Redis clients."""

import logging
import threading
import time
from datetime import timedelta

import redis
from confluent_kafka import KafkaException, Producer
from couchbase.auth import PasswordAuthenticator
from couchbase.cluster import Cluster
from couchbase.diagnostics import ServiceType
from couchbase.exceptions import CouchbaseException
from couchbase.options import ClusterOptions, WaitUntilReadyOptions

log = logging.getLogger("api")


class PublishError(Exception):
    """The message was not confirmed by the broker."""


class KafkaPublisher:
    """Idempotent producer (acks=all) whose publish() blocks until the delivery report."""

    def __init__(self, bootstrap: str, delivery_timeout_ms: int):
        self._timeout_s = delivery_timeout_ms / 1000
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 5,
                "request.timeout.ms": delivery_timeout_ms - 1000,
                "delivery.timeout.ms": delivery_timeout_ms,
            }
        )
        # Delivery callbacks only run inside poll(), so one thread polls all the time.
        self._stop = threading.Event()
        self._poller = threading.Thread(target=self._poll_loop, name="kafka-poll", daemon=True)
        self._poller.start()

    def _poll_loop(self) -> None:
        while not self._stop.is_set():
            self._producer.poll(0.1)

    def publish(self, topic: str, key: str, value: bytes) -> None:
        """Send one message and wait for the broker's ack. Raises PublishError."""
        done = threading.Event()
        outcome = {}

        def on_delivery(err, msg):
            outcome["err"] = err
            done.set()

        try:
            self._producer.produce(topic, key=key.encode(), value=value, on_delivery=on_delivery)
        except (BufferError, KafkaException) as exc:
            raise PublishError(f"produce failed: {exc}") from exc

        # librdkafka gives up after delivery.timeout.ms and reports an error;
        # the extra second only covers the callback arriving late.
        if not done.wait(self._timeout_s + 1):
            raise PublishError("no delivery report before the timeout")
        if outcome["err"] is not None:
            raise PublishError(f"delivery failed: {outcome['err']}")

    def check(self, topic: str, timeout_s: float) -> None:
        """Raise unless the broker answers a metadata request for the topic."""
        md = self._producer.list_topics(topic=topic, timeout=timeout_s)
        if md.topics[topic].error is not None:
            raise KafkaException(md.topics[topic].error)

    def close(self) -> None:
        self._stop.set()
        self._poller.join(timeout=2)
        self._producer.flush(5)


def connect_couchbase(url: str, user: str, password: str, bucket: str, attempts: int = 30):
    """Connect, open the bucket and wait until KV and query work. Returns (cluster, collection)."""
    for attempt in range(1, attempts + 1):
        try:
            options = ClusterOptions(PasswordAuthenticator(user, password))
            # The SDK's type hints name a different ClusterOptions class than couchbase.options.
            cluster = Cluster(url, options)  # pyright: ignore[reportArgumentType]
            cb_bucket = cluster.bucket(bucket)  # opens the bucket (KV connections)
            cluster.wait_until_ready(
                timedelta(seconds=10),
                WaitUntilReadyOptions(service_types=[ServiceType.KeyValue, ServiceType.Query]),
            )
            log.info("connected to Couchbase at %s, bucket %s", url, bucket)
            return cluster, cb_bucket.default_collection()
        except CouchbaseException as exc:
            log.warning("Couchbase not ready (attempt %d/%d): %s", attempt, attempts, exc)
            time.sleep(2)
    raise RuntimeError(f"could not connect to Couchbase at {url}")


def connect_redis(url: str) -> redis.Redis:
    return redis.Redis.from_url(url, socket_timeout=2, socket_connect_timeout=2)
