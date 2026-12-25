"""Exercise the Kafka boundary without a broker using pytest fixtures."""
from contextlib import contextmanager, nullcontext
from unittest.mock import Mock


def message(offset):
    msg = Mock()
    msg.error.return_value = None
    msg.topic.return_value = "test"
    msg.partition.return_value = 2
    msg.offset.return_value = offset
    msg.headers.return_value = [("line", b"98")]
    msg.key.return_value = b"rack-01"
    msg.value.return_value = b"{"
    return msg


def test_commit_order_and_next_position(monkeypatch, tmp_path):
    from stream import consumer

    events = []
    db, client = Mock(), Mock()

    @contextmanager
    def transaction():
        events.append("begin")
        yield
        events.append("sql commit")

    db.transaction = transaction
    db.cursor.return_value = nullcontext(Mock())
    monkeypatch.setattr(consumer, "CRASH", tmp_path / "missing")
    monkeypatch.setattr(consumer, "store_batch", lambda *args: events.append("write"))

    def commit(offsets, asynchronous):
        assert not asynchronous
        assert [(p.partition, p.offset) for p in offsets] == [(2, 18)]
        events.append("offset commit")
        return offsets

    client.commit.side_effect = commit
    consumer.process(db, client, [message(16), message(17)])
    assert events == ["begin", "write", "sql commit", "offset commit"]


def test_failed_database_write_cannot_advance_offset(monkeypatch):
    import pytest
    from stream import consumer

    db, client = Mock(), Mock()
    db.transaction.return_value = nullcontext()
    db.cursor.return_value = nullcontext(Mock())
    monkeypatch.setattr(consumer, "store_batch", Mock(side_effect=RuntimeError("rollback")))
    with pytest.raises(RuntimeError, match="rollback"):
        consumer.process(db, client, [message(0)])
    client.commit.assert_not_called()
