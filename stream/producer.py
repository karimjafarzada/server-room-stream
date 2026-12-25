"""Generate a replay, publish in file order and measure up to the last group commit."""
import json
import time
from pathlib import Path

from confluent_kafka import Consumer, Producer, TopicPartition

from stream.config import BROKER, DATA, GROUP, REPLAY, TOPIC, Source, replay_speed
from stream.source import read_replay, save_replay

HEARTBEAT = Path("/tmp/producer.alive")
REPORT = DATA / "measurement.json"


def wait_for_commits(targets: dict[int, int], timeout: float = 180) -> None:
    # No subscribe or assign. This client only queries the group's committed offsets.
    observer = Consumer({"bootstrap.servers": BROKER, "group.id": GROUP,
                         "enable.auto.commit": False})
    try:
        until = time.monotonic() + timeout
        partitions = [TopicPartition(TOPIC, p) for p in targets]
        while time.monotonic() < until:
            HEARTBEAT.touch()
            current = observer.committed(partitions, timeout=10)
            if all(p.error is None and p.offset >= targets[p.partition] for p in current):
                return
            time.sleep(0.1)
        raise TimeoutError(f"consumer did not commit offsets {targets} within {timeout}s")
    finally:
        observer.close()


def publish(path: Path, speed: float) -> dict:
    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True,
                         "acks": "all", "partitioner": "murmur2_random", "linger.ms": 5})
    targets, failures = {}, []

    def delivered(error, msg):
        if error:
            failures.append(str(error))
            return
        part = msg.partition()
        targets[part] = max(targets.get(part, 0), msg.offset() + 1)

    start = time.perf_counter()
    count = 0
    for number, row in read_replay(path):
        if speed:
            due = start + row["send_at"] / speed
            while (remaining := due - time.perf_counter()) > 0:
                HEARTBEAT.touch()
                producer.poll(min(remaining, 0.5))
        if number % 100 == 1:
            HEARTBEAT.touch()
        while True:
            try:
                producer.produce(TOPIC, key=row["key"].encode(), value=row["payload"].encode(),
                                 headers=[("line", str(number).encode("ascii"))],
                                 on_delivery=delivered)
                break
            except BufferError:
                producer.poll(0.2)
        producer.poll(0)
        count += 1
    if producer.flush(60) or failures or not targets:
        raise RuntimeError(f"delivery incomplete: {failures[:3]}")
    print(f"Delivered {count} records. Waiting for group commits {targets}", flush=True)
    wait_for_commits(targets)
    elapsed = time.perf_counter() - start
    return {"records": count, "speed": speed, "seconds": round(elapsed, 4),
            "events_per_second": round(count / elapsed, 2), "end_offsets": targets}


def main():
    config, speed = Source.from_env(), replay_speed()
    REPORT.unlink(missing_ok=True)
    save_replay(REPLAY, config)
    HEARTBEAT.touch()
    report = {"profile": config.profile, **publish(REPLAY, speed)}
    tmp = REPORT.with_suffix(".tmp")
    tmp.write_text(json.dumps(report, indent=2), encoding="utf-8")
    tmp.replace(REPORT)
    print(json.dumps(report, indent=2), flush=True)


if __name__ == "__main__":
    main()
