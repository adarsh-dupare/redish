# Redish

**A Redis-compatible in-memory database server written in pure Python.**

Redish is a small, dependency-free database server that speaks the Redis wire protocol (RESP2). You can start it with one command, talk to it from a Python client or its CLI, and keep your data on disk with an append-only file. It is built for learning how real database servers work: sockets, a binary protocol, an event loop, key expiry, persistence and pub/sub — all in about 1,500 lines of readable Python.

```text
$ python -m redish --port 6380 --aof data/redish.aof
2027-01-01 18:00:00 INFO redish.server: Redish listening on 127.0.0.1:6380

$ python -m redish.cli --port 6380 SET greeting "hello"
OK
$ python -m redish.cli --port 6380 GET greeting
"hello"
```

## Highlights

- **Pure Python, zero runtime dependencies.** Only the standard library (`asyncio`, `socket`, `dataclasses`).
- **RESP2 protocol from scratch.** An incremental parser that handles split packets, pipelining, inline (telnet-style) commands and every RESP2 reply type.
- **51 commands** across strings, lists, hashes, sets, keys, expiry, pub/sub and server info.
- **Append-only file persistence.** Every mutation is logged as RESP and replayed at startup. TTLs are rewritten to absolute deadlines, so expiry survives a restart.
- **Concurrent by design.** One asyncio event loop runs commands one at a time, which gives Redis-style atomic commands without locks.
- **Tested.** 81 tests cover the protocol parser, the store, every command family, AOF replay and real TCP round trips.
- **Ready to run.** Dockerfile, docker-compose file, CLI client and a throughput benchmark are included.

## Architecture

```text
            TCP clients (Python client, CLI, raw sockets)
                              |
                              v
                 +---------------------------+
                 |      asyncio TCP server   |
                 |  one task per connection  |
                 +---------------------------+
                    |                    |
          RESP2 parser (incremental)    pub/sub fan-out
                    |                    |
                    v                    ^
          +-----------------------------------+
          |     CommandProcessor (dispatch)   |
          |  arity checks, errors, AOF logging |
          +-----------------------------------+
                    |                    |
                    v                    v
          +------------------+   +------------------+
          |   Store (dict)   |-->|  AppendOnlyFile  |
          |  TTL + 4 types   |   |  RESP log on disk|
          +------------------+   +------------------+
```

| Module | Responsibility |
| --- | --- |
| `redish/protocol.py` | RESP2 encoder and streaming parser (`RespParser`) |
| `redish/store.py` | In-memory key-value store with lazy expiry |
| `redish/commands.py` | All command handlers and the `CommandProcessor` dispatcher |
| `redish/persistence.py` | Append-only file writer and replay loader |
| `redish/server.py` | Asyncio TCP server, client connections, pub/sub, expiry sweep |
| `redish/client.py` | Blocking Python client (`RedishClient`) |
| `redish/cli.py` | Interactive / one-shot command-line client |

## Quick start

Requirements: Python 3.11 or newer. No packages to install.

```bash
# 1. Start the server (in-memory only)
python -m redish --port 6380

# 2. Or enable persistence on disk
python -m redish --port 6380 --aof data/redish.aof

# 3. Use the CLI
python -m redish.cli --port 6380 SET name Adarsh
python -m redish.cli --port 6380 GET name
python -m redish.cli --port 6380            # interactive prompt
```

### Python client

```python
from redish import RedishClient

with RedishClient("127.0.0.1", 6380) as client:
    client.set("user:1", "Adarsh")
    print(client.get("user:1"))            # b"Adarsh"

    client.execute("HSET", "profile:1", "city", "Pune", "role", "student")
    print(client.execute("HGETALL", "profile:1"))

    client.execute("RPUSH", "tasks", "learn", "build", "ship")
    print(client.execute("LRANGE", "tasks", "0", "-1"))

    client.set("session:1", "token", "EX", "300")   # expires in 5 minutes
    print(client.execute("TTL", "session:1"))
```

### Pub/Sub

```python
from redish import RedishClient

subscriber = RedishClient("127.0.0.1", 6380).connect()
publisher = RedishClient("127.0.0.1", 6380).connect()

print(subscriber.execute("SUBSCRIBE", "news"))   # [b"subscribe", b"news", 1]
print(publisher.publish("news", "hello world"))  # 1
print(subscriber.read_message())                 # [b"message", b"news", b"hello world"]
```

### Docker

```bash
docker build -t redish .
docker run --rm -p 6379:6379 -v redish-data:/data redish

# or
docker compose up --build
```

## Supported commands

| Group | Commands |
| --- | --- |
| Connection | `PING`, `ECHO`, `QUIT`, `SELECT` (DB 0) |
| Strings | `GET`, `SET` (`EX`, `PX`, `EXAT`, `PXAT`, `NX`, `XX`, `KEEPTTL`), `APPEND`, `STRLEN`, `MGET`, `MSET`, `DEL`, `INCR`, `DECR`, `INCRBY`, `DECRBY` |
| Expiry | `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST` |
| Keys | `EXISTS`, `TYPE`, `KEYS` (glob patterns), `RENAME`, `DBSIZE`, `FLUSHALL` |
| Lists | `LPUSH`, `RPUSH`, `LPOP` (with count), `RPOP` (with count), `LRANGE`, `LLEN` |
| Hashes | `HSET`, `HGET`, `HDEL`, `HGETALL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS` |
| Sets | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD` |
| Pub/Sub | `PUBLISH`, `SUBSCRIBE`, `UNSUBSCRIBE` |
| Server | `INFO` |

Command names are case-insensitive. Wrong argument counts, wrong types and bad integers return proper RESP error replies, for example:

```text
$ python -m redish.cli --port 6380 LPUSH greeting x
(error) WRONGTYPE Operation against a key holding the wrong kind of value
```

## Persistence

Enable the append-only file with `--aof PATH`. Every command that changes data is appended to the file as a RESP array, exactly as a client would have sent it. On the next start, Redish replays the log before it accepts connections.

Design details:

- **Absolute deadlines.** `EXPIRE`, `PEXPIRE`, `SET ... EX/PX` and `PEXPIREAT` are logged as `PEXPIREAT` (or `SET ... PXAT`) with an absolute millisecond timestamp. A restart does not give keys a fresh TTL.
- **Failed commands are not logged.** Errors never reach the file.
- **Safe against torn writes.** If the process crashes in the middle of a write, replay stops at the last complete command and ignores the broken tail.
- **Two durability levels.** The log is flushed to the operating system after every write. Add `--fsync` to also call `fsync(2)` after every write for power-loss safety (slower).

## Testing

```bash
pip install pytest
python -m pytest
```

The suite has 81 tests:

| File | What it covers |
| --- | --- |
| `tests/test_protocol.py` | Encoding, parsing, partial chunks, inline commands, protocol errors |
| `tests/test_store.py` | Data types, TTL, lazy and active expiry |
| `tests/test_commands.py` | Every command family, error cases, `WRONGTYPE`, overflow |
| `tests/test_persistence.py` | AOF logging, replay, absolute TTLs, torn records |
| `tests/test_server.py` | Real TCP connections, pipelining, pub/sub, INFO, restart recovery |
| `tests/test_cli.py` | CLI reply formatting |

`tests/test_server.py` starts a real server in a background thread on an ephemeral port, so the tests exercise the same sockets and parser that production traffic uses.

## Benchmarks

Measured with `python benchmarks/bench.py --port 6399` on a small 2-vCPU cloud VM (Python 3.12), server started with AOF enabled:

| Workload | Throughput |
| --- | --- |
| `GET` sequential, one client | ~4,100 ops/sec |
| `SET` 64-byte value, pipelined (250 per batch) | ~12,100 ops/sec |
| `GET` 64-byte value, pipelined (250 per batch) | ~20,800 ops/sec |
| `INCR`, pipelined (250 per batch) | ~11,300 ops/sec |

The sequential number is limited by one round trip per command. The pipelined numbers show throughput when commands are batched, and they include the cost of writing every mutation to the AOF. Run the benchmark on your own machine for comparable numbers.

## Project structure

```text
redish/
├── redish/
│   ├── __init__.py       # public API
│   ├── __main__.py       # python -m redish
│   ├── protocol.py       # RESP2 encoder + streaming parser
│   ├── store.py          # in-memory store with TTL
│   ├── commands.py       # command handlers and dispatcher
│   ├── persistence.py    # append-only file
│   ├── server.py         # asyncio TCP server + pub/sub
│   ├── client.py         # blocking Python client
│   └── cli.py            # command-line client
├── tests/                # 81 tests (pytest)
├── benchmarks/bench.py   # throughput benchmark
├── Dockerfile
├── docker-compose.yml
└── pyproject.toml
```

## Design notes and limits

- **Single event loop, single database.** Redish serves DB 0 only. `SELECT 0` succeeds; other indexes return an error.
- **No transactions, replication or clustering yet.** Commands are atomic per connection, but `MULTI`/`EXEC` and replication are not implemented.
- **Simple string values are immutable `bytes`.** Lists, hashes and sets are mutable containers owned by the store.
- **One process owns the AOF file.** Do not run two servers against the same log file.

## Roadmap

- [ ] `MULTI` / `EXEC` transactions and `WATCH`
- [ ] `SCAN` cursor iteration
- [ ] Sorted sets and streams
- [ ] Log compaction (rewriting the AOF as a compact snapshot)
- [ ] Key eviction under a memory limit (`maxmemory`)
- [ ] Optional TLS and password authentication

## License

MIT — see [LICENSE](LICENSE).
