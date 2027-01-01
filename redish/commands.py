"""Command implementations for the Redish server.

Each command is a ``cmd_<name>`` method on :class:`CommandProcessor`.  The
processor keeps a registry of all handlers, validates argument counts,
converts failures into RESP error replies and writes successful mutations
to the append-only file when one is attached.

Handlers are synchronous: the server runs them on its single asyncio event
loop, which gives Redis-style atomic commands without any locks.
"""

from __future__ import annotations

import fnmatch
import platform
import time
from typing import Any, Callable

from .protocol import ErrorReply, MultiReply, SimpleString
from .store import Store

INT64_MIN = -(2 ** 63)
INT64_MAX = 2 ** 63 - 1

WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value"

#: Commands that change data and therefore must be written to the AOF.
AOF_LOGGED = frozenset(
    {
        "SET",
        "DEL",
        "MSET",
        "INCR",
        "DECR",
        "INCRBY",
        "DECRBY",
        "APPEND",
        "EXPIRE",
        "PEXPIRE",
        "EXPIREAT",
        "PEXPIREAT",
        "PERSIST",
        "RENAME",
        "FLUSHALL",
        "LPUSH",
        "RPUSH",
        "LPOP",
        "RPOP",
        "HSET",
        "HDEL",
        "SADD",
        "SREM",
    }
)


class CommandError(Exception):
    """An error that is sent back to the client as a RESP error reply."""


def _wrong_args(name: str) -> CommandError:
    return CommandError(f"ERR wrong number of arguments for '{name.lower()}' command")


def _to_int(raw: bytes) -> int:
    try:
        value = int(raw)
    except (TypeError, ValueError):
        raise CommandError("ERR value is not an integer or out of range") from None
    if not INT64_MIN <= value <= INT64_MAX:
        raise CommandError("ERR value is not an integer or out of range")
    return value


class CommandProcessor:
    """Registry and dispatcher for all Redish commands."""

    def __init__(self, store: Store, *, aof: Any = None, pubsub: Any = None, server: Any = None) -> None:
        self.store = store
        self.aof = aof
        self.pubsub = pubsub
        self.server = server
        self.replaying = False
        self.total_commands = 0
        self._started_at = time.time()
        self._log_override: list[bytes] | None = None
        self._handlers: dict[str, Callable[[Any, list[bytes]], Any]] = {}
        for attr in dir(self):
            if attr.startswith("cmd_"):
                self._handlers[attr[4:].upper()] = getattr(self, attr)
        self.command_names = sorted(self._handlers)

    # ------------------------------------------------------------------
    # Dispatch
    # ------------------------------------------------------------------
    def execute(self, client: Any, name: str, args: list[bytes]) -> Any:
        """Run one command.  ``args`` does not include the command name."""
        name = name.upper()
        self.total_commands += 1
        handler = self._handlers.get(name)
        if handler is None:
            preview = " ".join(
                f"'{arg.decode('utf-8', 'replace')}'" for arg in args[:4]
            )
            return ErrorReply(
                f"ERR unknown command '{name}', with args beginning with: {preview}"
            )
        self._log_override = None
        try:
            reply = handler(client, args)
        except CommandError as exc:
            return ErrorReply(str(exc))
        if self.aof is not None and not self.replaying and name in AOF_LOGGED:
            self.aof.log(self._log_override or [name.encode("ascii"), *args])
        return reply

    def _require_type(self, key: bytes, expected: str) -> tuple[Any, float | None]:
        """Return ``(value, expires_at)`` for ``key``; None when missing."""
        entry = self.store.get(key)
        if entry is None:
            return None, None
        if Store.type_name(entry.value) != expected:
            raise CommandError(WRONGTYPE)
        return entry.value, entry.expires_at

    # ------------------------------------------------------------------
    # Connection
    # ------------------------------------------------------------------
    def cmd_ping(self, client: Any, args: list[bytes]) -> Any:
        if len(args) > 1:
            raise _wrong_args("ping")
        if not args:
            return SimpleString("PONG")
        return args[0]

    def cmd_echo(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("echo")
        return args[0]

    def cmd_quit(self, client: Any, args: list[bytes]) -> Any:
        return SimpleString("OK")

    def cmd_select(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("select")
        if _to_int(args[0]) != 0:
            raise CommandError("ERR DB index is out of range")
        return SimpleString("OK")

    # ------------------------------------------------------------------
    # Strings
    # ------------------------------------------------------------------
    def cmd_get(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("get")
        value, _ = self._require_type(args[0], "string")
        return value

    def cmd_set(self, client: Any, args: list[bytes]) -> Any:
        if len(args) < 2:
            raise _wrong_args("set")
        key, value = args[0], args[1]
        options = args[2:]
        nx = xx = keep_ttl = seen_expiry = False
        expires_at: float | None = None
        i = 0
        while i < len(options):
            opt = options[i].upper()
            if opt == b"NX":
                nx, i = True, i + 1
            elif opt == b"XX":
                xx, i = True, i + 1
            elif opt == b"KEEPTTL":
                if seen_expiry:
                    raise CommandError("ERR syntax error")
                keep_ttl, i = True, i + 1
            elif opt in (b"EX", b"PX", b"EXAT", b"PXAT"):
                if seen_expiry or keep_ttl or i + 1 >= len(options):
                    raise CommandError("ERR syntax error")
                amount = _to_int(options[i + 1])
                if amount <= 0:
                    raise CommandError("ERR invalid expire time in 'set' command")
                if opt == b"EX":
                    expires_at = time.time() + amount
                elif opt == b"PX":
                    expires_at = time.time() + amount / 1000
                elif opt == b"EXAT":
                    expires_at = float(amount)
                else:
                    expires_at = amount / 1000
                seen_expiry, i = True, i + 2
            else:
                raise CommandError("ERR syntax error")
        if nx and xx:
            raise CommandError("ERR syntax error")
        existing = self.store.get(key)
        if nx and existing is not None:
            return None
        if xx and existing is None:
            return None
        if keep_ttl and existing is not None:
            expires_at = existing.expires_at
        self.store.set(key, value, expires_at)
        if seen_expiry:
            assert expires_at is not None
            self._log_override = [
                b"SET",
                key,
                value,
                b"PXAT",
                str(int(expires_at * 1000)).encode("ascii"),
            ]
        return SimpleString("OK")

    def cmd_append(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 2:
            raise _wrong_args("append")
        value, expires_at = self._require_type(args[0], "string")
        combined = (value or b"") + args[1]
        self.store.set(args[0], combined, expires_at)
        return len(combined)

    def cmd_strlen(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("strlen")
        value, _ = self._require_type(args[0], "string")
        return len(value) if value is not None else 0

    def cmd_mget(self, client: Any, args: list[bytes]) -> Any:
        if not args:
            raise _wrong_args("mget")
        result = []
        for key in args:
            entry = self.store.get(key)
            if entry is None or Store.type_name(entry.value) != "string":
                result.append(None)
            else:
                result.append(bytes(entry.value))
        return result

    def cmd_mset(self, client: Any, args: list[bytes]) -> Any:
        if not args or len(args) % 2:
            raise _wrong_args("mset")
        for i in range(0, len(args), 2):
            self.store.set(args[i], args[i + 1])
        return SimpleString("OK")

    def cmd_del(self, client: Any, args: list[bytes]) -> Any:
        if not args:
            raise _wrong_args("del")
        return sum(1 for key in args if self.store.delete(key))

    def _incr_by(self, key: bytes, delta: int) -> int:
        value, expires_at = self._require_type(key, "string")
        current = 0 if value is None else _to_int(value)
        new_value = current + delta
        if not INT64_MIN <= new_value <= INT64_MAX:
            raise CommandError("ERR increment or decrement would overflow")
        self.store.set(key, str(new_value).encode("ascii"), expires_at)
        return new_value

    def cmd_incr(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("incr")
        return self._incr_by(args[0], 1)

    def cmd_decr(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("decr")
        return self._incr_by(args[0], -1)

    def cmd_incrby(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 2:
            raise _wrong_args("incrby")
        return self._incr_by(args[0], _to_int(args[1]))

    def cmd_decrby(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 2:
            raise _wrong_args("decrby")
        return self._incr_by(args[0], -_to_int(args[1]))

    # ------------------------------------------------------------------
    # Expiry
    # ------------------------------------------------------------------
    def _set_expiry(self, key: bytes, when: float) -> int:
        entry = self.store.get(key)
        if entry is None:
            return 0
        if when <= time.time():
            self.store.delete(key)
            self._log_override = [b"DEL", key]
            return 1
        entry.expires_at = when
        self._log_override = [
            b"PEXPIREAT",
            key,
            str(int(when * 1000)).encode("ascii"),
        ]
        return 1

    def cmd_expire(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 2:
            raise _wrong_args("expire")
        return self._set_expiry(args[0], time.time() + _to_int(args[1]))

    def cmd_pexpire(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 2:
            raise _wrong_args("pexpire")
        return self._set_expiry(args[0], time.time() + _to_int(args[1]) / 1000)

    def cmd_expireat(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 2:
            raise _wrong_args("expireat")
        return self._set_expiry(args[0], float(_to_int(args[1])))

    def cmd_pexpireat(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 2:
            raise _wrong_args("pexpireat")
        return self._set_expiry(args[0], _to_int(args[1]) / 1000)

    def cmd_ttl(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("ttl")
        entry = self.store.get(args[0])
        if entry is None:
            return -2
        if entry.expires_at is None:
            return -1
        remaining_ms = int((entry.expires_at - time.time()) * 1000)
        return max(0, (remaining_ms + 500) // 1000)

    def cmd_pttl(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("pttl")
        entry = self.store.get(args[0])
        if entry is None:
            return -2
        if entry.expires_at is None:
            return -1
        return max(0, int((entry.expires_at - time.time()) * 1000))

    def cmd_persist(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("persist")
        entry = self.store.get(args[0])
        if entry is None or entry.expires_at is None:
            return 0
        entry.expires_at = None
        return 1

    # ------------------------------------------------------------------
    # Keys
    # ------------------------------------------------------------------
    def cmd_exists(self, client: Any, args: list[bytes]) -> Any:
        if not args:
            raise _wrong_args("exists")
        return sum(1 for key in args if self.store.exists(key))

    def cmd_type(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("type")
        return SimpleString(self.store.type_of(args[0]) or "none")

    def cmd_keys(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("keys")
        pattern = args[0].decode("latin-1")
        return [
            key
            for key in self.store.keys()
            if fnmatch.fnmatchcase(key.decode("latin-1"), pattern)
        ]

    def cmd_rename(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 2:
            raise _wrong_args("rename")
        source, destination = args
        entry = self.store.get(source)
        if entry is None:
            raise CommandError("ERR no such key")
        if source != destination:
            self.store.set(destination, entry.value, entry.expires_at)
            self.store.delete(source)
        return SimpleString("OK")

    def cmd_dbsize(self, client: Any, args: list[bytes]) -> Any:
        if args:
            raise _wrong_args("dbsize")
        return self.store.size()

    def cmd_flushall(self, client: Any, args: list[bytes]) -> Any:
        if len(args) > 1 or (args and args[0].upper() not in (b"SYNC", b"ASYNC")):
            raise CommandError("ERR syntax error")
        self.store.clear()
        return SimpleString("OK")

    # ------------------------------------------------------------------
    # Lists
    # ------------------------------------------------------------------
    def _push(self, key: bytes, items: list[bytes], *, left: bool) -> int:
        value, _ = self._require_type(key, "list")
        if value is None:
            value = []
            self.store.set(key, value)
        if left:
            for item in items:
                value.insert(0, item)
        else:
            value.extend(items)
        return len(value)

    def cmd_lpush(self, client: Any, args: list[bytes]) -> Any:
        if len(args) < 2:
            raise _wrong_args("lpush")
        return self._push(args[0], args[1:], left=True)

    def cmd_rpush(self, client: Any, args: list[bytes]) -> Any:
        if len(args) < 2:
            raise _wrong_args("rpush")
        return self._push(args[0], args[1:], left=False)

    def _pop(self, key: bytes, count: int | None, *, left: bool) -> Any:
        value, _ = self._require_type(key, "list")
        if value is None:
            return None
        if count is None:
            item = value.pop(0 if left else -1)
            if not value:
                self.store.delete(key)
            return item
        popped: list[bytes] = []
        for _ in range(min(count, len(value))):
            popped.append(value.pop(0 if left else -1))
        if not value:
            self.store.delete(key)
        return popped

    def cmd_lpop(self, client: Any, args: list[bytes]) -> Any:
        if len(args) not in (1, 2):
            raise _wrong_args("lpop")
        count = None
        if len(args) == 2:
            count = _to_int(args[1])
            if count < 0:
                raise CommandError("ERR value is out of range, must be positive")
        return self._pop(args[0], count, left=True)

    def cmd_rpop(self, client: Any, args: list[bytes]) -> Any:
        if len(args) not in (1, 2):
            raise _wrong_args("rpop")
        count = None
        if len(args) == 2:
            count = _to_int(args[1])
            if count < 0:
                raise CommandError("ERR value is out of range, must be positive")
        return self._pop(args[0], count, left=False)

    def cmd_lrange(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 3:
            raise _wrong_args("lrange")
        start, stop = _to_int(args[1]), _to_int(args[2])
        value, _ = self._require_type(args[0], "list")
        if value is None:
            return []
        size = len(value)
        if start < 0:
            start = max(size + start, 0)
        if stop < 0:
            stop = size + stop
        stop = min(stop, size - 1)
        if start > stop or start >= size:
            return []
        return list(value[start : stop + 1])

    def cmd_llen(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("llen")
        value, _ = self._require_type(args[0], "list")
        return len(value) if value is not None else 0

    # ------------------------------------------------------------------
    # Hashes
    # ------------------------------------------------------------------
    def cmd_hset(self, client: Any, args: list[bytes]) -> Any:
        if len(args) < 3 or len(args) % 2 == 0:
            raise _wrong_args("hset")
        value, _ = self._require_type(args[0], "hash")
        if value is None:
            value = {}
            self.store.set(args[0], value)
        added = 0
        for i in range(1, len(args), 2):
            field = args[i]
            if field not in value:
                added += 1
            value[field] = args[i + 1]
        return added

    def cmd_hget(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 2:
            raise _wrong_args("hget")
        value, _ = self._require_type(args[0], "hash")
        if value is None:
            return None
        return value.get(args[1])

    def cmd_hdel(self, client: Any, args: list[bytes]) -> Any:
        if len(args) < 2:
            raise _wrong_args("hdel")
        value, _ = self._require_type(args[0], "hash")
        if value is None:
            return 0
        removed = 0
        for field in args[1:]:
            if value.pop(field, None) is not None:
                removed += 1
        if not value:
            self.store.delete(args[0])
        return removed

    def cmd_hgetall(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("hgetall")
        value, _ = self._require_type(args[0], "hash")
        if value is None:
            return []
        flat: list[bytes] = []
        for field, item in value.items():
            flat.extend((field, item))
        return flat

    def cmd_hexists(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 2:
            raise _wrong_args("hexists")
        value, _ = self._require_type(args[0], "hash")
        return int(value is not None and args[1] in value)

    def cmd_hlen(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("hlen")
        value, _ = self._require_type(args[0], "hash")
        return len(value) if value is not None else 0

    def cmd_hkeys(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("hkeys")
        value, _ = self._require_type(args[0], "hash")
        return list(value) if value is not None else []

    def cmd_hvals(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("hvals")
        value, _ = self._require_type(args[0], "hash")
        return list(value.values()) if value is not None else []

    # ------------------------------------------------------------------
    # Sets
    # ------------------------------------------------------------------
    def cmd_sadd(self, client: Any, args: list[bytes]) -> Any:
        if len(args) < 2:
            raise _wrong_args("sadd")
        value, _ = self._require_type(args[0], "set")
        if value is None:
            value = set()
            self.store.set(args[0], value)
        before = len(value)
        value.update(args[1:])
        return len(value) - before

    def cmd_srem(self, client: Any, args: list[bytes]) -> Any:
        if len(args) < 2:
            raise _wrong_args("srem")
        value, _ = self._require_type(args[0], "set")
        if value is None:
            return 0
        before = len(value)
        value.difference_update(args[1:])
        removed = before - len(value)
        if not value:
            self.store.delete(args[0])
        return removed

    def cmd_smembers(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("smembers")
        value, _ = self._require_type(args[0], "set")
        return list(value) if value is not None else []

    def cmd_sismember(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 2:
            raise _wrong_args("sismember")
        value, _ = self._require_type(args[0], "set")
        return int(value is not None and args[1] in value)

    def cmd_scard(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 1:
            raise _wrong_args("scard")
        value, _ = self._require_type(args[0], "set")
        return len(value) if value is not None else 0

    # ------------------------------------------------------------------
    # Pub/Sub
    # ------------------------------------------------------------------
    def cmd_publish(self, client: Any, args: list[bytes]) -> Any:
        if len(args) != 2:
            raise _wrong_args("publish")
        if self.pubsub is None:
            return 0
        return self.pubsub.publish(args[0], args[1])

    def cmd_subscribe(self, client: Any, args: list[bytes]) -> Any:
        if not args:
            raise _wrong_args("subscribe")
        if client is None or self.pubsub is None:
            raise CommandError("ERR pub/sub is not available")
        replies = []
        for channel in args:
            count = self.pubsub.subscribe(client, channel)
            replies.append([b"subscribe", channel, count])
        return MultiReply(replies)

    def cmd_unsubscribe(self, client: Any, args: list[bytes]) -> Any:
        if client is None or self.pubsub is None:
            raise CommandError("ERR pub/sub is not available")
        channels = list(args) if args else list(client.subscribed)
        if not channels:
            return MultiReply([[b"unsubscribe", None, 0]])
        replies = []
        for channel in channels:
            count = self.pubsub.unsubscribe(client, channel)
            replies.append([b"unsubscribe", channel, count])
        return MultiReply(replies)

    # ------------------------------------------------------------------
    # Server
    # ------------------------------------------------------------------
    def cmd_info(self, client: Any, args: list[bytes]) -> Any:
        if len(args) > 1:
            raise _wrong_args("info")
        keys = self.store.keys()
        expires = sum(
            1
            for key in keys
            if (entry := self.store.get(key)) is not None and entry.expires_at is not None
        )
        uptime = int(time.time() - self._started_at)
        clients = self.server.client_count if self.server is not None else 0
        aof_enabled = 1 if self.aof is not None else 0
        aof_path = str(self.aof.path) if self.aof is not None else ""
        lines = [
            "# Server",
            "redish_version:0.1.0",
            f"python_version:{platform.python_version()}",
            f"os:{platform.system()} {platform.release()}",
            f"uptime_in_seconds:{uptime}",
            "",
            "# Clients",
            f"connected_clients:{clients}",
            "",
            "# Stats",
            f"total_commands_processed:{self.total_commands}",
            "",
            "# Persistence",
            f"aof_enabled:{aof_enabled}",
            f"aof_path:{aof_path}",
            "",
            "# Keyspace",
            f"db0:keys={len(keys)},expires={expires},avg_ttl=0",
            "",
            "",
        ]
        return "\n".join(lines).encode("utf-8")
