"""Tests for command behaviour, called directly on the processor."""

from redish.commands import WRONGTYPE, CommandError, CommandProcessor
from redish.protocol import ErrorReply, SimpleString
from redish.store import Store


def make_processor():
    return CommandProcessor(Store())


def run(processor, name, *args):
    return processor.execute(None, name, [a if isinstance(a, bytes) else str(a).encode() for a in args])


def is_error(reply, fragment):
    assert isinstance(reply, ErrorReply), reply
    assert fragment in reply.message, reply.message


# -- connection ---------------------------------------------------------


def test_ping_and_echo():
    processor = make_processor()
    assert run(processor, "PING") == SimpleString("PONG")
    assert run(processor, "PING", "hi") == b"hi"
    assert run(processor, "ECHO", "hello") == b"hello"
    is_error(run(processor, "ECHO"), "wrong number of arguments")


def test_select_only_zero():
    processor = make_processor()
    assert run(processor, "SELECT", "0") == SimpleString("OK")
    is_error(run(processor, "SELECT", "1"), "out of range")


def test_unknown_command_and_arity():
    processor = make_processor()
    reply = run(processor, "NOPE", "a", "b")
    assert isinstance(reply, ErrorReply)
    assert "unknown command 'NOPE'" in reply.message
    is_error(run(processor, "GET"), "wrong number of arguments")


# -- strings ------------------------------------------------------------


def test_set_get_and_case_insensitive_commands():
    processor = make_processor()
    assert run(processor, "set", "k", "v") == SimpleString("OK")
    assert run(processor, "GET", "k") == b"v"
    assert run(processor, "GET", "missing") is None


def test_set_overwrites_and_drops_ttl():
    processor = make_processor()
    run(processor, "SET", "k", "v1", "EX", "100")
    assert 95 <= run(processor, "TTL", "k") <= 100
    run(processor, "SET", "k", "v2")
    assert run(processor, "TTL", "k") == -1
    assert run(processor, "GET", "k") == b"v2"


def test_set_nx_and_xx():
    processor = make_processor()
    assert run(processor, "SET", "k", "v1", "NX") == SimpleString("OK")
    assert run(processor, "SET", "k", "v2", "NX") is None
    assert run(processor, "GET", "k") == b"v1"
    assert run(processor, "SET", "missing", "v", "XX") is None
    assert run(processor, "SET", "k", "v2", "XX") == SimpleString("OK")
    assert run(processor, "GET", "k") == b"v2"
    is_error(run(processor, "SET", "k", "v", "NX", "XX"), "syntax error")
    assert run(processor, "GET", "k") == b"v2"


def test_set_negative_expiry_is_rejected():
    processor = make_processor()
    is_error(run(processor, "SET", "k", "v", "EX", "0"), "invalid expire time")
    is_error(run(processor, "SET", "k", "v", "PX", "-5"), "invalid expire time")
    assert run(processor, "GET", "k") is None


def test_set_keepttl():
    processor = make_processor()
    run(processor, "SET", "k", "v1", "EX", "100")
    run(processor, "SET", "k", "v2", "KEEPTTL")
    assert run(processor, "GET", "k") == b"v2"
    assert 95 <= run(processor, "TTL", "k") <= 100


def test_append_and_strlen():
    processor = make_processor()
    assert run(processor, "APPEND", "k", "Hello") == 5
    assert run(processor, "APPEND", "k", " World") == 11
    assert run(processor, "GET", "k") == b"Hello World"
    assert run(processor, "STRLEN", "k") == 11
    assert run(processor, "STRLEN", "missing") == 0


def test_mget_and_mset():
    processor = make_processor()
    assert run(processor, "MSET", "a", "1", "b", "2") == SimpleString("OK")
    assert run(processor, "MGET", "a", "b", "missing") == [b"1", b"2", None]
    is_error(run(processor, "MSET", "a", "1", "b"), "wrong number of arguments")


def test_incr_decr_family():
    processor = make_processor()
    assert run(processor, "INCR", "counter") == 1
    assert run(processor, "INCR", "counter") == 2
    assert run(processor, "INCRBY", "counter", "10") == 12
    assert run(processor, "DECR", "counter") == 11
    assert run(processor, "DECRBY", "counter", "5") == 6
    assert run(processor, "GET", "counter") == b"6"


def test_incr_preserves_ttl():
    processor = make_processor()
    run(processor, "SET", "counter", "1", "EX", "100")
    assert run(processor, "INCR", "counter") == 2
    assert 95 <= run(processor, "TTL", "counter") <= 100


def test_incr_on_non_integer_fails():
    processor = make_processor()
    run(processor, "SET", "k", "abc")
    is_error(run(processor, "INCR", "k"), "not an integer")
    run(processor, "SET", "f", "1.5")
    is_error(run(processor, "INCR", "f"), "not an integer")


def test_incr_overflow_fails():
    processor = make_processor()
    run(processor, "SET", "big", str(2**63 - 1))
    is_error(run(processor, "INCR", "big"), "overflow")


def test_del_and_exists():
    processor = make_processor()
    run(processor, "MSET", "a", "1", "b", "2", "c", "3")
    assert run(processor, "DEL", "a", "b", "missing") == 2
    assert run(processor, "EXISTS", "c", "missing", "c") == 2


def test_type_command():
    processor = make_processor()
    run(processor, "SET", "s", "v")
    run(processor, "RPUSH", "l", "a")
    run(processor, "HSET", "h", "f", "v")
    run(processor, "SADD", "set", "a")
    assert run(processor, "TYPE", "s") == SimpleString("string")
    assert run(processor, "TYPE", "l") == SimpleString("list")
    assert run(processor, "TYPE", "h") == SimpleString("hash")
    assert run(processor, "TYPE", "set") == SimpleString("set")
    assert run(processor, "TYPE", "missing") == SimpleString("none")


def test_keys_patterns():
    processor = make_processor()
    run(processor, "MSET", "user:1", "a", "user:2", "b", "other", "c")
    assert sorted(run(processor, "KEYS", "user:*")) == [b"user:1", b"user:2"]
    assert sorted(run(processor, "KEYS", "*")) == [b"other", b"user:1", b"user:2"]
    assert run(processor, "KEYS", "nomatch*") == []


def test_rename():
    processor = make_processor()
    run(processor, "SET", "old", "v", "EX", "100")
    assert run(processor, "RENAME", "old", "new") == SimpleString("OK")
    assert run(processor, "GET", "old") is None
    assert run(processor, "GET", "new") == b"v"
    assert 95 <= run(processor, "TTL", "new") <= 100
    is_error(run(processor, "RENAME", "missing", "x"), "no such key")
    assert run(processor, "RENAME", "new", "new") == SimpleString("OK")


def test_dbsize_and_flushall():
    processor = make_processor()
    run(processor, "MSET", "a", "1", "b", "2")
    assert run(processor, "DBSIZE") == 2
    assert run(processor, "FLUSHALL") == SimpleString("OK")
    assert run(processor, "DBSIZE") == 0
    is_error(run(processor, "FLUSHALL", "LATER"), "syntax error")


# -- expiry -------------------------------------------------------------


def test_expire_ttl_persist():
    processor = make_processor()
    run(processor, "SET", "k", "v")
    assert run(processor, "TTL", "k") == -1
    assert run(processor, "EXPIRE", "k", "100") == 1
    assert 95 <= run(processor, "TTL", "k") <= 100
    assert 95_000 <= run(processor, "PTTL", "k") <= 100_000
    assert run(processor, "PERSIST", "k") == 1
    assert run(processor, "TTL", "k") == -1
    assert run(processor, "PERSIST", "k") == 0
    assert run(processor, "EXPIRE", "missing", "10") == 0
    assert run(processor, "TTL", "missing") == -2


def test_expire_with_past_deadline_deletes_key():
    processor = make_processor()
    run(processor, "SET", "k", "v")
    assert run(processor, "PEXPIREAT", "k", "1") == 1
    assert run(processor, "GET", "k") is None


def test_pexpire_and_expireat():
    processor = make_processor()
    run(processor, "SET", "k", "v")
    assert run(processor, "PEXPIRE", "k", "2000") == 1
    assert 1500 <= run(processor, "PTTL", "k") <= 2000
    assert run(processor, "EXPIREAT", "k", "1") == 1
    assert run(processor, "GET", "k") is None


# -- lists --------------------------------------------------------------


def test_list_push_pop_and_range():
    processor = make_processor()
    assert run(processor, "RPUSH", "tasks", "a", "b", "c") == 3
    assert run(processor, "LPUSH", "tasks", "z") == 4
    assert run(processor, "LRANGE", "tasks", "0", "-1") == [b"z", b"a", b"b", b"c"]
    assert run(processor, "LRANGE", "tasks", "1", "2") == [b"a", b"b"]
    assert run(processor, "LRANGE", "tasks", "-2", "-1") == [b"b", b"c"]
    assert run(processor, "LLEN", "tasks") == 4
    assert run(processor, "LPOP", "tasks") == b"z"
    assert run(processor, "RPOP", "tasks") == b"c"
    assert run(processor, "LPOP", "tasks", "2") == [b"a", b"b"]
    assert run(processor, "LLEN", "tasks") == 0
    assert run(processor, "TYPE", "tasks") == SimpleString("none")


def test_list_pop_missing_key():
    processor = make_processor()
    assert run(processor, "LPOP", "missing") is None
    assert run(processor, "LPOP", "missing", "2") is None
    assert run(processor, "LRANGE", "missing", "0", "-1") == []
    assert run(processor, "LLEN", "missing") == 0


def test_list_wrongtype():
    processor = make_processor()
    run(processor, "SET", "s", "text")
    is_error(run(processor, "LPUSH", "s", "x"), WRONGTYPE)


# -- hashes -------------------------------------------------------------


def test_hash_commands():
    processor = make_processor()
    assert run(processor, "HSET", "user:1", "name", "Adarsh", "city", "Pune") == 2
    assert run(processor, "HSET", "user:1", "name", "Adarsh") == 0
    assert run(processor, "HGET", "user:1", "name") == b"Adarsh"
    assert run(processor, "HGET", "user:1", "missing") is None
    assert run(processor, "HEXISTS", "user:1", "city") == 1
    assert run(processor, "HLEN", "user:1") == 2
    assert run(processor, "HGETALL", "user:1") == [b"name", b"Adarsh", b"city", b"Pune"]
    assert sorted(run(processor, "HKEYS", "user:1")) == [b"city", b"name"]
    assert sorted(run(processor, "HVALS", "user:1")) == [b"Adarsh", b"Pune"]
    assert run(processor, "HDEL", "user:1", "city", "missing") == 1
    assert run(processor, "HLEN", "user:1") == 1
    assert run(processor, "HDEL", "user:1", "name") == 1
    assert run(processor, "TYPE", "user:1") == SimpleString("none")


def test_hash_missing_key():
    processor = make_processor()
    assert run(processor, "HGET", "missing", "f") is None
    assert run(processor, "HGETALL", "missing") == []
    assert run(processor, "HDEL", "missing", "f") == 0
    is_error(run(processor, "HSET", "missing", "f"), "wrong number of arguments")


# -- sets ---------------------------------------------------------------


def test_set_commands():
    processor = make_processor()
    assert run(processor, "SADD", "tags", "a", "b", "a") == 2
    assert run(processor, "SCARD", "tags") == 2
    assert run(processor, "SISMEMBER", "tags", "a") == 1
    assert run(processor, "SISMEMBER", "tags", "z") == 0
    assert sorted(run(processor, "SMEMBERS", "tags")) == [b"a", b"b"]
    assert run(processor, "SREM", "tags", "a", "missing") == 1
    assert run(processor, "SCARD", "tags") == 1
    assert run(processor, "SREM", "tags", "b") == 1
    assert run(processor, "TYPE", "tags") == SimpleString("none")


def test_set_missing_key():
    processor = make_processor()
    assert run(processor, "SMEMBERS", "missing") == []
    assert run(processor, "SCARD", "missing") == 0
    assert run(processor, "SISMEMBER", "missing", "a") == 0
    assert run(processor, "SREM", "missing", "a") == 0


# -- server -------------------------------------------------------------


def test_info_contains_sections():
    processor = make_processor()
    info = run(processor, "INFO").decode()
    for section in ("# Server", "# Clients", "# Stats", "# Persistence", "# Keyspace"):
        assert section in info
    assert "redish_version:0.1.0" in info
    assert "aof_enabled:0" in info


def test_publish_without_pubsub_returns_zero():
    processor = make_processor()
    assert run(processor, "PUBLISH", "news", "hello") == 0


def test_command_error_is_not_leaked_as_exception():
    processor = make_processor()
    reply = run(processor, "SET", "k", "v", "BOGUS")
    assert isinstance(reply, ErrorReply)
    assert "syntax error" in reply.message
