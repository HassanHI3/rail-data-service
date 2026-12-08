"""Long-running Kafka consumer for the Darwin Push Port feed.

Runs as a single Fargate Spot task. Reads from the Rail Data Marketplace
Kafka topic, groups messages into gzipped batches and sends them to SQS.

Offsets are committed only after SQS has accepted the batch, so a crash or a
Spot interruption means some messages get sent twice (at-least-once), never
lost. The processor is idempotent per RID, so duplicates are harmless.

Config comes from environment variables. The Kafka username and password are
injected by ECS from SSM Parameter Store.
"""

from __future__ import annotations

import logging
import os
import signal
import sys
import time
from typing import Any

import boto3

from rail_data.batching import pack_batch

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("ingestor")


class Settings:
    def __init__(self, env: dict[str, str] | None = None) -> None:
        env = dict(os.environ if env is None else env)
        self.bootstrap = env["KAFKA_BOOTSTRAP_SERVERS"]
        self.topic = env["KAFKA_TOPIC"]
        self.group_id = env["KAFKA_GROUP_ID"]
        self.username = env["KAFKA_USERNAME"]
        self.password = env["KAFKA_PASSWORD"]
        self.queue_url = env["SQS_QUEUE_URL"]
        self.max_messages = int(env.get("BATCH_MAX_MESSAGES", "500"))
        self.max_bytes = int(env.get("BATCH_MAX_BYTES", "1500000"))
        self.max_seconds = float(env.get("BATCH_MAX_SECONDS", "5"))
        self.offset_reset = env.get("KAFKA_OFFSET_RESET", "latest")

    def kafka_config(self) -> dict[str, Any]:
        return {
            "bootstrap.servers": self.bootstrap,
            "security.protocol": "SASL_SSL",
            "sasl.mechanism": "PLAIN",
            "sasl.username": self.username,
            "sasl.password": self.password,
            "group.id": self.group_id,
            "auto.offset.reset": self.offset_reset,
            "enable.auto.commit": False,
            "session.timeout.ms": 45000,
            "client.id": "rail-data-service-ingestor",
        }


class Batcher:
    """Collects messages and says when it's time to flush."""

    def __init__(self, max_messages: int, max_bytes: int, max_seconds: float) -> None:
        self.max_messages = max_messages
        self.max_bytes = max_bytes
        self.max_seconds = max_seconds
        self.items: list[dict[str, Any]] = []
        self.size = 0
        self.started: float | None = None

    def add(self, item: dict[str, Any]) -> None:
        if not self.items:
            self.started = time.monotonic()
        self.items.append(item)
        self.size += len(item["v"])

    def due(self) -> bool:
        if not self.items:
            return False
        return (
            len(self.items) >= self.max_messages
            or self.size >= self.max_bytes
            or time.monotonic() - (self.started or 0) >= self.max_seconds
        )

    def take(self) -> list[dict[str, Any]]:
        items, self.items, self.size, self.started = self.items, [], 0, None
        return items


class Ingestor:
    def __init__(self, settings: Settings, consumer=None, sqs=None) -> None:
        self.settings = settings
        self.sqs = sqs or boto3.client("sqs")
        if consumer is None:
            from confluent_kafka import Consumer  # imported here so tests don't need it

            consumer = Consumer(settings.kafka_config())
        self.consumer = consumer
        self.batcher = Batcher(settings.max_messages, settings.max_bytes, settings.max_seconds)
        self.running = True
        self.sent_messages = 0
        self.last_report = time.monotonic()

    def stop(self, *_: Any) -> None:
        log.info("stop requested, flushing and shutting down")
        self.running = False

    def run(self) -> None:
        self.consumer.subscribe([self.settings.topic])
        log.info("subscribed to %s", self.settings.topic)
        try:
            while self.running:
                msg = self.consumer.poll(1.0)
                if msg is not None:
                    self._handle(msg)
                if self.batcher.due():
                    self.flush()
                self._report()
            self.flush()
        finally:
            self.consumer.close()

    def _handle(self, msg) -> None:
        if msg.error():
            log.warning("kafka error: %s", msg.error())
            return
        value = msg.value()
        if value is None:
            return
        _, ts = msg.timestamp()
        self.batcher.add(
            {
                "p": msg.partition(),
                "o": msg.offset(),
                "ts": ts,
                "v": value.decode("utf-8", errors="replace"),
            }
        )

    def flush(self) -> None:
        items = self.batcher.take()
        if not items:
            return
        for i, body in enumerate(pack_batch(items)):
            self._send(body, _dedup_id(items, i))
        # Everything up to here is safely in SQS.
        self.consumer.commit(asynchronous=False)
        self.sent_messages += len(items)

    def _send(self, body: str, dedup_id: str, attempts: int = 5) -> None:
        for attempt in range(attempts):
            try:
                # FIFO queue with a single group keeps Darwin's order end to
                # end. The dedup id stops a retried send being processed twice.
                self.sqs.send_message(
                    QueueUrl=self.settings.queue_url,
                    MessageBody=body,
                    MessageGroupId="darwin",
                    MessageDeduplicationId=dedup_id,
                )
                return
            except Exception:  # noqa: BLE001
                if attempt == attempts - 1:
                    raise
                wait = 2**attempt
                log.warning("sqs send failed, retrying in %ss", wait, exc_info=True)
                time.sleep(wait)

    def _report(self) -> None:
        if time.monotonic() - self.last_report >= 60:
            log.info("forwarded %d messages in the last minute", self.sent_messages)
            self.sent_messages = 0
            self.last_report = time.monotonic()


def _dedup_id(items: list[dict[str, Any]], part: int) -> str:
    first, last = items[0], items[-1]
    return f"{first['p']}-{first['o']}-{last['p']}-{last['o']}-{part}"


def main() -> int:
    ingestor = Ingestor(Settings())
    # ECS sends SIGTERM on deploys and Spot interruptions (2 min warning).
    signal.signal(signal.SIGTERM, ingestor.stop)
    signal.signal(signal.SIGINT, ingestor.stop)
    ingestor.run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
