"""Tests for the in-memory store and key expiry."""

import time

from redish.store import Store


def test_set_and_get():
    store = Store()
    store.set(b"k", b"v")
    entry = store.get(b"k")
    assert entry is not None
    assert entry.value == b"v"
    assert entry.expires_at is None
    assert store.get(b"missing") is None


def test_delete_and_exists():
    store = Store()
    store.set(b"k", b"v")
    assert store.exists(b"k") is True
    assert store.delete(b"k") is True
    assert store.delete(b"k") is False
    assert store.exists(b"k") is False


def test_type_names():
    store = Store()
    store.set(b"s", b"text")
    store.set(b"l", [b"a"])
    store.set(b"h", {b"f": b"v"})
    store.set(b"set", {b"a"})
    assert store.type_of(b"s") == "string"
    assert store.type_of(b"l") == "list"
    assert store.type_of(b"h") == "hash"
    assert store.type_of(b"set") == "set"
    assert store.type_of(b"missing") is None


def test_expired_entry_is_removed_on_access():
    store = Store()
    store.set(b"k", b"v", expires_at=time.time() - 1)
    assert store.get(b"k") is None
    assert store.exists(b"k") is False


def test_entry_is_live_before_deadline():
    store = Store()
    store.set(b"k", b"v", expires_at=time.time() + 60)
    assert store.get(b"k") is not None
    assert store.exists(b"k") is True


def test_expired_key_cannot_be_deleted():
    store = Store()
    store.set(b"k", b"v", expires_at=time.time() - 1)
    assert store.delete(b"k") is False


def test_purge_expired_removes_only_expired_keys():
    store = Store()
    store.set(b"alive", b"1", expires_at=time.time() + 60)
    store.set(b"dead1", b"1", expires_at=time.time() - 5)
    store.set(b"dead2", b"1", expires_at=time.time() - 1)
    store.set(b"forever", b"1")
    assert store.purge_expired() == 2
    assert sorted(store.keys()) == [b"alive", b"forever"]
    assert store.size() == 2


def test_keys_and_size_skip_expired_keys():
    store = Store()
    store.set(b"a", b"1", expires_at=time.time() - 1)
    store.set(b"b", b"2")
    assert store.keys() == [b"b"]
    assert store.size() == 1


def test_clear():
    store = Store()
    store.set(b"a", b"1")
    store.set(b"b", b"2")
    store.clear()
    assert store.size() == 0
    assert store.keys() == []
