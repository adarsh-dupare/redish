"""Append-only file (AOF) persistence for Redish.

Every mutating command is appended to a log file as a RESP array, exactly as
a client would have sent it.  The log is replayed on startup, which rebuilds
the exact state of the database, including key expiry: commands that set a
TTL are rewritten to absolute millisecond deadlines (``PEXPIREAT``/``PXAT``)
before they are logged, so a restart does not reset the clock.

A torn record at the end of the file (for example after a crash in the
middle of a write) is ignored: the parser keeps the incomplete bytes and
replay stops at the last complete command.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Callable

from .protocol import ProtocolError, RespParser, encode


class AppendOnlyFile:
    """Durable write-ahead log: every mutation is appended as RESP."""

    def __init__(self, path: str | Path, fsync: bool = False) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fsync = fsync
        self._file = open(self.path, "ab")
        self.commands_logged = 0

    def __enter__(self) -> "AppendOnlyFile":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def log(self, args: list[bytes]) -> None:
        """Append one command to the log and flush it to the OS."""
        self._file.write(encode([bytes(arg) for arg in args]))
        self._file.flush()
        if self._fsync:
            os.fsync(self._file.fileno())
        self.commands_logged += 1

    def replay(self, execute: Callable[[str, list[bytes]], object]) -> int:
        """Replay every complete command in the log, in order.

        ``execute(name, args)`` is called once per command.  Returns the
        number of commands replayed.  Raises ``ProtocolError`` if the log is
        corrupted before its last record.
        """
        if not self.path.exists():
            return 0
        data = self.path.read_bytes()
        parser = RespParser()
        try:
            values = parser.feed(data)
        except ProtocolError as exc:
            raise ProtocolError(f"corrupted append-only file {self.path}: {exc}") from None
        replayed = 0
        for item in values:
            if not isinstance(item, list) or not item:
                continue
            name = _as_bytes(item[0]).decode("latin-1").upper()
            args = [_as_bytes(arg) for arg in item[1:]]
            execute(name, args)
            replayed += 1
        return replayed

    def close(self) -> None:
        if not self._file.closed:
            self._file.close()


def _as_bytes(value: object) -> bytes:
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    if isinstance(value, str):
        return value.encode("utf-8")
    return str(value).encode("utf-8")
