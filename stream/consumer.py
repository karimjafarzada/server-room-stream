"""Kafka input, database transaction, then synchronous offset commit."""
import os
import signal
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from stream.config import BROKER, GROUP, PARTITIONS, POLICY, TOPIC, Source
from stream.db import connect
from stream.sink import Record, check_profile, store_batch

HEARTBEAT = Path("/tmp/consumer.alive")
CRASH = Path("/tmp/crash-after-db")
running = True


def stop(*_):
    global running
    running = False


def ensure_topic():
    admin = AdminClient({"bootstrap.servers": BROKER})
    spec = NewTopic(TOPIC, num_partitions=PARTITIONS, replication_factor=1)
    try:
        admin.create_topics([spec], request_timeout=30)[TOPIC].result()
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    info = admin.list_topics(topic=TOPIC, timeout=20).topics[TOPIC]
    if info.error or len(info.partitions) != PARTITIONS:
        raise RuntimeError("Unexpected topic metadata or partition count")


def as_record(msg):
    ref = f"{msg.topic()}:{msg.partition()}:{msg.offset()}"
    for key, value in msg.headers() or []:
        if key == "line" and value and len(value) <= 16 and value.isdigit():
            ref = "line:" + value.decode("ascii")
            break
    return Record(ref, msg.key(), msg.value())


def process(db, consumer, messages):
    offsets = {}
    records = []
    for msg in messages:
        if msg.error():
            raise KafkaException(msg.error())
        records.append(as_record(msg))
        partition = msg.partition()
        offsets[partition] = max(offsets.get(partition, 0), msg.offset() + 1)

    with db.transaction(), db.cursor() as cur:
        store_batch(cur, records, POLICY)
    # The SQL commit has succeeded. This optional, one-shot test simulates SIGKILL.
    if CRASH.exists():
        CRASH.unlink()
        print("TEST: database committed, exiting before offset commit", flush=True)
        os._exit(86)

    positions = [TopicPartition(TOPIC, p, n) for p, n in offsets.items()]
    result = consumer.commit(offsets=positions, asynchronous=False)
    for partition in result:
        if partition.error is not None:
            raise KafkaException(partition.error)


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    HEARTBEAT.unlink(missing_ok=True)
    ensure_topic()
    with connect() as db:
        with db.transaction(), db.cursor() as cur:
            check_profile(cur, Source.from_env().profile)
        consumer = Consumer({
            "bootstrap.servers": BROKER, "group.id": GROUP,
            "enable.auto.commit": False, "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest", "allow.auto.create.topics": False,
        })
        try:
            consumer.subscribe([TOPIC])
            print(f"Reading {TOPIC}: width={POLICY.width}s, grace={POLICY.allowance}s", flush=True)
            while running:
                messages = consumer.consume(num_messages=250, timeout=0.25)
                if messages:
                    process(db, consumer, messages)
                if consumer.assignment():
                    HEARTBEAT.touch()
        finally:
            consumer.close()
            HEARTBEAT.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
