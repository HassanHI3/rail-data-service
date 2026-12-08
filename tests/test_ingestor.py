from rail_data.batching import unpack_batch
from rail_data.ingestor import Batcher, Ingestor, Settings

ENV = {
    "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
    "KAFKA_TOPIC": "darwin",
    "KAFKA_GROUP_ID": "group",
    "KAFKA_USERNAME": "user",
    "KAFKA_PASSWORD": "pass",
    "SQS_QUEUE_URL": "https://sqs/queue",
    "BATCH_MAX_MESSAGES": "3",
}


class FakeMsg:
    def __init__(self, offset, value=b"<Pport/>"):
        self._offset = offset
        self._value = value

    def error(self):
        return None

    def value(self):
        return self._value

    def partition(self):
        return 0

    def offset(self):
        return self._offset

    def timestamp(self):
        return (1, 1765181702000)


class FakeConsumer:
    def __init__(self, messages):
        self.messages = list(messages)
        self.commits = 0
        self.closed = False
        self.ingestor = None

    def subscribe(self, topics):
        self.topics = topics

    def poll(self, timeout):
        if self.messages:
            return self.messages.pop(0)
        self.ingestor.running = False
        return None

    def commit(self, asynchronous=True):
        self.commits += 1

    def close(self):
        self.closed = True


class FakeSQS:
    def __init__(self, fail_first=0):
        self.bodies = []
        self.dedup_ids = []
        self.fail_first = fail_first

    def send_message(self, QueueUrl, MessageBody, MessageGroupId, MessageDeduplicationId):
        assert MessageGroupId == "darwin"
        self.dedup_ids.append(MessageDeduplicationId)
        if self.fail_first:
            self.fail_first -= 1
            raise ConnectionError("boom")
        self.bodies.append(MessageBody)


def _run(messages, sqs=None):
    consumer = FakeConsumer(messages)
    sqs = sqs or FakeSQS()
    ing = Ingestor(Settings(ENV), consumer=consumer, sqs=sqs)
    consumer.ingestor = ing
    ing.run()
    return consumer, sqs


def test_kafka_config_uses_sasl_plain():
    cfg = Settings(ENV).kafka_config()
    assert cfg["security.protocol"] == "SASL_SSL"
    assert cfg["sasl.mechanism"] == "PLAIN"
    assert cfg["enable.auto.commit"] is False


def test_batches_and_commits_after_send():
    consumer, sqs = _run([FakeMsg(i) for i in range(7)])
    sent = [m for b in sqs.bodies for m in unpack_batch(b)]
    assert [m["o"] for m in sent] == list(range(7))
    assert len(sqs.bodies) == 3  # 3 + 3 + final flush of 1
    assert consumer.commits == 3
    assert consumer.closed
    assert sqs.dedup_ids == ["0-0-0-2-0", "0-3-0-5-0", "0-6-0-6-0"]


def test_retries_sqs(monkeypatch):
    monkeypatch.setattr("rail_data.ingestor.time.sleep", lambda s: None)
    consumer, sqs = _run([FakeMsg(0)], sqs=FakeSQS(fail_first=2))
    assert len(sqs.bodies) == 1
    assert len(set(sqs.dedup_ids)) == 1  # retries reuse the same dedup id
    assert consumer.commits == 1


def test_batcher_flushes_on_size():
    b = Batcher(max_messages=100, max_bytes=10, max_seconds=60)
    b.add({"v": "x" * 5})
    assert not b.due()
    b.add({"v": "x" * 6})
    assert b.due()
    assert len(b.take()) == 2
    assert not b.due()
