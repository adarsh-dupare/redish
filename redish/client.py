"""Synchronous Python client for Redish.

Usage::

    from redish import RedishClient

    with RedishClient("127.0.0.1", 6380) as client:
        client.set("greeting", "hello")
        print(client.get("greeting"))   # b"hello"
"""

from __future__ import annotations

import socket
from collections import deque
from typing import Any

from .protocol import ErrorReply, RespParser, SimpleString, encode


class RedishError(Exception):
    """Raised when the server returns a RESP error reply."""


class RedishClient:
    """Small blocking client that speaks RESP2 over a TCP socket."""

    def __init__(self, host: str = "127.0.0.1", port: int = 6380, timeout: float | None = 5.0) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self._sock: socket.socket | None = None
        self._parser = RespParser()
        self._pending: deque[Any] = deque()

    # ------------------------------------------------------------------
    # Connection management
    # ------------------------------------------------------------------
    def connect(self) -> "RedishClient":
        if self._sock is None:
            self._sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
            self._parser = RespParser()
            self._pending.clear()
        return self

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            finally:
                self._sock = None

    def __enter__(self) -> "RedishClient":
        return self.connect()

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ------------------------------------------------------------------
    # Command execution
    # ------------------------------------------------------------------
    def execute(self, *args: Any) -> Any:
        """Send one command and return its decoded reply.

        Bulk strings come back as ``bytes``, simple strings as ``str``,
        integers as ``int`` and missing values as ``None``.  Error replies
        raise :class:`RedishError`.
        """
        if self._sock is None:
            self.connect()
        assert self._sock is not None
        payload = encode([_to_bytes(arg) for arg in args])
        try:
            self._sock.sendall(payload)
        except OSError as exc:
            self.close()
            raise ConnectionError(f"cannot send to {self.host}:{self.port}: {exc}") from exc
        return self._convert(self._read_value())

    def read_message(self) -> Any:
        """Read the next message pushed by the server (pub/sub delivery)."""
        return self._convert(self._read_value())

    def _read_value(self) -> Any:
        if self._pending:
            return self._pending.popleft()
        assert self._sock is not None
        while True:
            try:
                data = self._sock.recv(65536)
            except OSError as exc:
                self.close()
                raise ConnectionError(f"read from {self.host}:{self.port} failed: {exc}") from exc
            if not data:
                self.close()
                raise ConnectionError("server closed the connection")
            values = self._parser.feed(data)
            if values:
                self._pending.extend(values[1:])
                return values[0]

    @staticmethod
    def _convert(value: Any) -> Any:
        if isinstance(value, ErrorReply):
            raise RedishError(value.message)
        if isinstance(value, SimpleString):
            return value.value
        if isinstance(value, (bytes, bytearray)):
            return bytes(value)
        if isinstance(value, list):
            return [RedishClient._convert(item) for item in value]
        return value

    # ------------------------------------------------------------------
    # Convenience helpers
    # ------------------------------------------------------------------
    def ping(self) -> str:
        return self.execute("PING")

    def get(self, key: str | bytes) -> bytes | None:
        return self.execute("GET", key)

    def set(self, key: str | bytes, value: Any, *options: Any) -> str | None:
        return self.execute("SET", key, value, *options)

    def delete(self, *keys: str | bytes) -> int:
        return self.execute("DEL", *keys)

    def exists(self, key: str | bytes) -> int:
        return self.execute("EXISTS", key)

    def keys(self, pattern: str | bytes = "*") -> list[bytes]:
        return self.execute("KEYS", pattern)

    def incr(self, key: str | bytes) -> int:
        return self.execute("INCR", key)

    def publish(self, channel: str | bytes, message: Any) -> int:
        return self.execute("PUBLISH", channel, message)

    def flushall(self) -> str:
        return self.execute("FLUSHALL")

    def info(self, section: str | bytes | None = None) -> str:
        reply = self.execute("INFO", section) if section else self.execute("INFO")
        return reply.decode("utf-8", "replace") if isinstance(reply, bytes) else str(reply)


def _to_bytes(value: Any) -> bytes:
    if isinstance(value, bytes):
        return value
    if isinstance(value, bytearray):
        return bytes(value)
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, (int, float)):
        return str(value).encode("ascii")
    raise TypeError(f"unsupported argument type: {type(value).__name__}")
