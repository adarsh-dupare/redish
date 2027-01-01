"""Tests for append-only file persistence."""

import time

from redish.commands import CommandProcessor
from redish.persistence import AppendOnlyFile
from redish.protocol import SimpleString
from redish.store import Store


def run(processor, name, *args):
    return processor.execute(None, name, [a if isinstance(a, bytes) else str(a).encode() for a in args])


def replay_into(path):
    store = Store()
    processor = CommandProcessor(store)
    processor.replaying = True
    count = AppendOnlyFile(path).replay(lambda name, args: processor.execute(None, name, args))
    return store, processor, count


def test_mutations_are_logged_and_replayed(tmp_path):
    path = tmp_path / "redish.aof"
    aof = AppendOnlyFile(path)
    store = Store()
    processor = CommandProcessor(store, aof=aof)

    run(processor, "SET", "name", "Adarsh")
    run(processor, "RPUSH", "tasks", "a", "b")
    run(processor, "HSET", "user:1", "city", "Pune")
    run(processor, "SADD", "tags", "python", "redis")
    run(processor, "INCR", "visits")
    run(processor, "EXPIRE", "name", "1000")
    run(processor, "DEL", "tasks")  # logged too
    run(processor, "GET", "name")  # read-only: not logged
    run(processor, "PING")
    aof.close()

    replayed_store, _, count = replay_into(path)
    assert count == 7
    assert replayed_store.get(b"name").value == b"Adarsh"
    assert replayed_store.get(b"tasks") is None
    assert replayed_store.get(b"user:1").value == {b"city": b"Pune"}
    assert replayed_store.get(b"tags").value == {b"python", b"redis"}
    assert replayed_store.get(b"visits").value == b"1"


def test_expiry_survives_replay_as_absolute_deadline(tmp_path):
    path = tmp_path / "redish.aof"
    aof = AppendOnlyFile(path)
    processor = CommandProcessor(Store(), aof=aof)
    run(processor, "SET", "session", "abc", "EX", "1000")
    run(processor, "SET", "short", "x", "PX", "500")
    aof.close()

    replayed_store, _, count = replay_into(path)
    assert count == 2
    session = replayed_store.get(b"session")
    assert session is not None and session.expires_at is not None
    remaining = session.expires_at - time.time()
    assert 900 < remaining <= 1000

    short = replayed_store.get(b"short")
    assert short is not None and short.expires_at is not None
    assert 0 < short.expires_at - time.time() <= 0.5


def test_pexpire_is_logged_as_pexpireat(tmp_path):
    path = tmp_path / "redish.aof"
    aof = AppendOnlyFile(path)
    processor = CommandProcessor(Store(), aof=aof)
    run(processor, "SET", "key", "value")
    run(processor, "PEXPIRE", "key", "60000")
    aof.close()

    text = path.read_bytes()
    assert b"PEXPIREAT" in text
    assert b"PEXPIRE\r\n" not in text

    replayed_store, _, count = replay_into(path)
    assert count == 2
    entry = replayed_store.get(b"key")
    assert entry is not None and entry.expires_at is not None
    assert 50 < entry.expires_at - time.time() <= 60


def test_failed_commands_are_not_logged(tmp_path):
    path = tmp_path / "redish.aof"
    aof = AppendOnlyFile(path)
    processor = CommandProcessor(Store(), aof=aof)
    run(processor, "SET", "k", "not-a-number")
    is_error = run(processor, "INCR", "k")
    assert not isinstance(is_error, SimpleString)
    run(processor, "LPUSH", "k", "x")  # WRONGTYPE
    aof.close()

    _, _, count = replay_into(path)
    assert count == 1


def test_deleted_key_due_to_expire_is_logged_as_del(tmp_path):
    path = tmp_path / "redish.aof"
    aof = AppendOnlyFile(path)
    processor = CommandProcessor(Store(), aof=aof)
    run(processor, "SET", "k", "v")
    assert run(processor, "PEXPIREAT", "k", "1") == 1
    aof.close()

    replayed_store, _, count = replay_into(path)
    assert count == 2
    assert replayed_store.get(b"k") is None


def test_replay_ignores_torn_record_at_end(tmp_path):
    path = tmp_path / "redish.aof"
    aof = AppendOnlyFile(path)
    processor = CommandProcessor(Store(), aof=aof)
    run(processor, "SET", "a", "1")
    run(processor, "SET", "b", "2")
    aof.close()
    with open(path, "ab") as handle:
        handle.write(b"*3\r\n$3\r\nSET\r\n$1\r\nc")  # crash in the middle of a write

    replayed_store, _, count = replay_into(path)
    assert count == 2
    assert replayed_store.get(b"a").value == b"1"
    assert replayed_store.get(b"b").value == b"2"
    assert replayed_store.get(b"c") is None


def test_replay_missing_file(tmp_path):
    _, _, count = replay_into(tmp_path / "does-not-exist.aof")
    assert count == 0
