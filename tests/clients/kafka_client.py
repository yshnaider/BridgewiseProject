"""Kafka helpers: a producer for raw messages, and a tail consumer (assign + end offsets) for prices / prices.dlq.

- worker_caught_up(): whether the worker (consumer group "analyzer") has committed
  everything that was in `prices` at a given moment.
- dlq_end_offset() + read_dlq(): the records the worker wrote to `prices.dlq` since
  a given offset. Take the offset before sending, read after wait_for_worker().
"""

import json
import logging
import time

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, Producer, TopicPartition
# pyright ignores below: OffsetSpec is the documented public import, but confluent-kafka
# does not list it in __all__, and types OffsetSpec.latest() as Optional (it is always set).
from confluent_kafka.admin import AdminClient, OffsetSpec  # pyright: ignore[reportPrivateImportUsage]

from tests.report import action

log = logging.getLogger("test.kafka")

PRICES = "prices"
DLQ = "prices.dlq"  # 1 partition
DLQ_PARTITION = TopicPartition(DLQ, 0)
DLQ_READER_GROUP = "tests-dlq-reader"  # required by Consumer; never joined, never committed
WORKER_GROUP = "analyzer"
TIMEOUT_S = 10


class KafkaClient:
    def __init__(self, bootstrap: str) -> None:
        self.bootstrap = bootstrap
        self.admin = AdminClient({"bootstrap.servers": bootstrap})
        self.producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True})
        topic = self.admin.list_topics(topic=PRICES, timeout=TIMEOUT_S).topics[PRICES]
        self.prices_partitions = [TopicPartition(PRICES, p) for p in sorted(topic.partitions)]

    def prices_end_offsets(self) -> dict[int, int]:
        """Partition -> offset of the next message to be written to `prices`."""
        futures = self.admin.list_offsets(
            {tp: OffsetSpec.latest() for tp in self.prices_partitions},  # pyright: ignore[reportArgumentType]
            request_timeout=TIMEOUT_S,
        )
        return {tp.partition: f.result().offset for tp, f in futures.items()}

    def worker_committed_offsets(self) -> dict[int, int]:
        """Partition -> offset the worker has committed (0 if it never committed there)."""
        request = ConsumerGroupTopicPartitions(WORKER_GROUP, self.prices_partitions)
        futures = self.admin.list_consumer_group_offsets([request], request_timeout=TIMEOUT_S)
        result = futures[WORKER_GROUP].result()
        return {tp.partition: max(tp.offset, 0) for tp in result.topic_partitions}

    def worker_caught_up(self, end_offsets: dict[int, int]) -> bool:
        """True once the worker has committed up to end_offsets on every partition.

        The worker commits only after the Couchbase write (or the DLQ send), so after
        this every message produced before end_offsets was read has been fully handled.
        """
        committed = self.worker_committed_offsets()
        return all(committed.get(p, 0) >= end for p, end in end_offsets.items())

    def dlq_end_offset(self) -> int:
        """Offset of the next record to be written to prices.dlq. Take it before sending."""
        futures = self.admin.list_offsets(
            {DLQ_PARTITION: OffsetSpec.latest()},  # pyright: ignore[reportArgumentType]
            request_timeout=TIMEOUT_S,
        )
        offset = futures[DLQ_PARTITION].result().offset
        action(log, f"Kafka: {DLQ} end offset is {offset}")
        return offset

    def read_dlq(self, start: int) -> list[dict]:
        """Every DLQ record from offset `start` to the current end, as parsed JSON.

        Records from other tests are included too (DLQ records have no key): filter
        by a marker of your own in record["original"], e.g. the ticker.
        Uses a short-lived consumer with assign(): it never joins a group and never
        commits, so it changes nothing in Kafka.
        """
        end = self.dlq_end_offset()
        if end <= start:
            action(log, f"Kafka: read {DLQ} from offset {start}: no records")
            return []
        consumer = Consumer({
            "bootstrap.servers": self.bootstrap,
            "group.id": DLQ_READER_GROUP,
            "enable.auto.commit": False,
        })
        records = []
        try:
            consumer.assign([TopicPartition(DLQ, 0, start)])
            deadline = time.monotonic() + TIMEOUT_S
            while len(records) < end - start:
                if time.monotonic() > deadline:
                    raise AssertionError(
                        f"read {len(records)} of {end - start} {DLQ} records (offsets {start}..{end - 1}) "
                        f"in {TIMEOUT_S}s"
                    )
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    raise AssertionError(f"{DLQ} read error: {msg.error()}")
                raw = msg.value() or b""
                try:
                    records.append(json.loads(raw))
                except ValueError:
                    raise AssertionError(f"{DLQ} record at offset {msg.offset()} is not JSON: {raw!r}")
        finally:
            consumer.close()
        action(log, f"Kafka: read {DLQ} offsets {start}..{end - 1}: {len(records)} records", records=records)
        return records

    def send_to_prices(self, message: dict | str | bytes, key: str | None = None) -> None:
        """Publish one message to `prices`, like the API does, and wait for the broker's ack.

        A dict is sent as JSON; str/bytes are sent as-is (for invalid-message tests).
        """
        if isinstance(message, dict):
            message = json.dumps(message)
        errors, delivered = [], []

        def on_delivery(err, msg):
            (errors if err else delivered).append(err or msg)

        self.producer.produce(PRICES, value=message, key=key, on_delivery=on_delivery)  # pyright: ignore[reportArgumentType]
        self.producer.flush(TIMEOUT_S)
        assert not errors, f"delivery to {PRICES} failed: {errors}"
        where = f"partition {delivered[0].partition()} offset {delivered[0].offset()}" if delivered else "no ack"
        action(log, f"Kafka: sent to {PRICES} key={key} ({where})", message=message)

    def close(self) -> None:
        pass  # AdminClient holds no resources that need an explicit close
