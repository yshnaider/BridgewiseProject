"""Couchbase access: get / remove analysis documents, SQL++ helpers."""

import logging
from datetime import timedelta

from couchbase.auth import PasswordAuthenticator
from couchbase.cluster import Cluster
from couchbase.diagnostics import ServiceType
from couchbase.exceptions import DocumentNotFoundException
from couchbase.options import ClusterOptions, WaitUntilReadyOptions

from tests.report import action

BUCKET = "stockpulse"
log = logging.getLogger("test.couchbase")
logging.getLogger("couchbase.metrics").setLevel(logging.WARNING)  # SDK stats every 10 min, noise in a test log


class CouchbaseRepo:
    def __init__(self, url: str, user: str, password: str) -> None:
        # pyright: ignore: the SDK's type hints name a different ClusterOptions class than the
        # documented couchbase.options one, which is what works at runtime (same in the worker).
        options = ClusterOptions(PasswordAuthenticator(user, password))
        self.cluster = Cluster(url, options)  # pyright: ignore[reportArgumentType]
        self.cluster.wait_until_ready(
            timedelta(seconds=20),
            WaitUntilReadyOptions(service_types=[ServiceType.KeyValue, ServiceType.Query]),
        )
        self.collection = self.cluster.bucket(BUCKET).default_collection()

    @staticmethod
    def key(ticker: str) -> str:
        return f"analysis::{ticker}"

    def get_analysis(self, ticker: str) -> dict | None:
        """The analysis document, or None if it does not exist."""
        try:
            doc = self.collection.get(self.key(ticker)).content_as[dict]
        except DocumentNotFoundException:
            action(log, f"Couchbase: get {self.key(ticker)}: not found")
            return None
        action(log, f"Couchbase: get {self.key(ticker)}: found", document=doc)
        return doc

    def remove_analysis(self, ticker: str) -> None:
        """Delete the analysis document; a missing document is fine."""
        try:
            self.collection.remove(self.key(ticker))
            action(log, f"Couchbase: removed {self.key(ticker)}")
        except DocumentNotFoundException:
            action(log, f"Couchbase: remove {self.key(ticker)}: not found")

    def close(self) -> None:
        self.cluster.close()
