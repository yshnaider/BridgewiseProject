"""Prove that the host machine can reach every StockPulse dependency.

The tests run on the host, so they must reach the containers through the
published ports:
  - Couchbase: KV on 11210 and query on 8093, via the "localhost" alternate address
  - Kafka:     the EXTERNAL listener localhost:9094
  - Redis:     localhost:6380

Usage:  python scripts/check_cb_host.py
Exit code 0 when every check passes, 1 otherwise.
"""

import os
import sys
import time
from datetime import timedelta

CB_URL = os.getenv("HOST_CB_URL", "couchbase://localhost?network=external")
CB_USER = os.getenv("CB_USER", "Administrator")
CB_PASS = os.getenv("CB_PASS", "password")
KAFKA_BOOTSTRAP = os.getenv("HOST_KAFKA_BOOTSTRAP", "localhost:9094")
REDIS_URL = os.getenv("HOST_REDIS_URL", "redis://localhost:6380/0")
BUCKET = "stockpulse"


def check_couchbase() -> None:
    from couchbase.auth import PasswordAuthenticator
    from couchbase.cluster import Cluster
    from couchbase.diagnostics import ServiceType
    from couchbase.exceptions import DocumentNotFoundException
    from couchbase.n1ql import QueryScanConsistency
    from couchbase.options import ClusterOptions, QueryOptions, WaitUntilReadyOptions

    cluster = Cluster(CB_URL, ClusterOptions(PasswordAuthenticator(CB_USER, CB_PASS)))
    cluster.wait_until_ready(
        timedelta(seconds=20),
        WaitUntilReadyOptions(service_types=[ServiceType.KeyValue, ServiceType.Query]),
    )

    # Show which addresses the SDK actually talks to: they must be localhost:*,
    # not couchbase:* (that would mean the alternate address is not used).
    for service, endpoints in cluster.ping().endpoints.items():
        for ep in endpoints:
            print(f"    ping {service.value:<6} -> {ep.remote}  {ep.state.value}")

    collection = cluster.bucket(BUCKET).default_collection()
    key = "analysis::__HOSTCHECK__"
    try:
        collection.upsert(key, {"ticker": "__HOSTCHECK__", "score": 99})
        doc = collection.get(key).content_as[dict]
        assert doc["score"] == 99, doc
        print("    KV upsert + get OK")

        # The document was just written; REQUEST_PLUS must make it visible.
        rows = list(
            cluster.query(
                f"SELECT META(s).id AS id FROM `{BUCKET}` s "
                "WHERE META(s).id LIKE 'analysis::%' AND s.score >= $min AND s.ticker = $t",
                QueryOptions(
                    named_parameters={"min": 99, "t": "__HOSTCHECK__"},
                    scan_consistency=QueryScanConsistency.REQUEST_PLUS,
                ),
            ).rows()
        )
        assert rows == [{"id": key}], rows
        print("    SQL++ query (REQUEST_PLUS, via idx_analysis_score) OK")
    finally:
        try:
            collection.remove(key)
        except DocumentNotFoundException:
            pass


def check_kafka() -> None:
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    md = admin.list_topics(timeout=10)
    for broker in md.brokers.values():
        print(f"    broker {broker.id} advertised as {broker.host}:{broker.port}")
    expected = {"prices": 3, "prices.dlq": 1}
    for topic, partitions in expected.items():
        assert topic in md.topics, f"topic {topic} missing; have {sorted(md.topics)}"
        actual = len(md.topics[topic].partitions)
        assert actual == partitions, f"{topic}: {actual} partitions, expected {partitions}"
        print(f"    topic {topic}: {actual} partition(s) OK")


def check_redis() -> None:
    import redis

    r = redis.Redis.from_url(REDIS_URL)
    assert r.ping()
    r.set("hostcheck", "1", ex=5)
    assert r.get("hostcheck") == b"1"
    r.delete("hostcheck")
    print("    PING + SET/GET OK")


def main() -> int:
    checks = [
        (f"Couchbase ({CB_URL})", check_couchbase),
        (f"Kafka ({KAFKA_BOOTSTRAP})", check_kafka),
        (f"Redis ({REDIS_URL})", check_redis),
    ]
    failed = 0
    for name, fn in checks:
        print(f"[....] {name}")
        start = time.monotonic()
        try:
            fn()
            print(f"[ OK ] {name} ({time.monotonic() - start:.1f}s)")
        except Exception as exc:  # report every failure, then keep going
            failed += 1
            print(f"[FAIL] {name}: {type(exc).__name__}: {exc}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
