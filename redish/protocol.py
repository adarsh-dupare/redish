"""RESP2 wire protocol encoder and streaming decoder.

RESP2 (REdis Serialization Protocol) is the protocol that Redis clients use
to talk to a server.  This module implements everything Redish needs:

* an incremental parser that turns incoming bytes into commands or replies,
* an encoder that turns Python values into RESP2 replies.

Five reply types are supported: simple strings, errors, integers, bulk
strings and arrays.  Null bulk strings (``$-1``) and null arrays (``*-1``)
decode to ``None``.  Plain-text "inline" commands (as typed in a telnet
session) are also accepted.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Union

CRLF = b"\r\n"
_MAX_LINE = 64 * 1024


class ProtocolError(Exception):
    """Raised when incoming bytes are not valid RESP2."""


class Incomplete(Exception):
    """Internal signal: more bytes are needed to parse the next value."""


@dataclass(frozen=True)
class SimpleString:
    """RESP simple string reply, for example ``+OK``."""

    value: str


@dataclass(frozen=True)
class ErrorReply:
    """RESP error reply, for example ``-ERR unknown command``."""

    message: str


@dataclass(frozen=True)
class MultiReply:
    """Several replies sent back to back (used by SUBSCRIBE/UNSUBSCRIBE)."""

    replies: list[Any]


RESPValue = Union[SimpleString, ErrorReply, bytes, int, None, list]


def encode(value: Any) -> bytes:
    """Encode a Python value as a RESP2 reply."""
    if isinstance(value, SimpleString):
        return b"+" + value.value.encode("utf-8", "replace") + CRLF
    if isinstance(value, ErrorReply):
        return b"-" + value.message.encode("utf-8", "replace") + CRLF
    if isinstance(value, MultiReply):
        return b"".join(encode(item) for item in value.replies)
    if isinstance(value, bool):
        return encode(int(value))
    if isinstance(value, int):
        return b":" + str(value).encode() + CRLF
    if value is None:
        return b"$-1" + CRLF
    if isinstance(value, str):
        value = value.encode("utf-8")
    if isinstance(value, (bytes, bytearray)):
        raw = bytes(value)
        return b"$" + str(len(raw)).encode() + CRLF + raw + CRLF
    if isinstance(value, (list, tuple)):
        return b"*" + str(len(value)).encode() + CRLF + b"".join(encode(item) for item in value)
    raise TypeError(f"cannot encode {type(value).__name__!r} as RESP2")


class RespParser:
    """Incremental RESP2 parser.

    Feed it bytes as they arrive from the socket.  ``feed`` returns a list of
    complete values; any trailing partial value stays buffered until the next
    call.  The parser is deliberately small and allocation-light because it
    sits on the hot path of every connection.
    """

    def __init__(self) -> None:
        self._buffer = bytearray()

    def feed(self, data: bytes) -> list[Any]:
        self._buffer.extend(data)
        values: list[Any] = []
        while self._buffer:
            try:
                value, used = _parse(self._buffer, 0)
            except Incomplete:
                break
            except ProtocolError:
                self._buffer.clear()
                raise
            values.append(value)
            del self._buffer[:used]
        return values

    def ready(self) -> bool:
        """Return True when a complete value is buffered and can be parsed."""
        if not self._buffer:
            return False
        try:
            _parse(self._buffer, 0)
            return True
        except Incomplete:
            return False
        except ProtocolError:
            return True

    def buffered(self) -> int:
        return len(self._buffer)


def _read_line(buf: bytearray, pos: int) -> tuple[bytes, int]:
    index = buf.find(CRLF, pos)
    if index == -1:
        if len(buf) - pos > _MAX_LINE:
            raise ProtocolError("line too long")
        raise Incomplete
    return bytes(buf[pos:index]), index + 2


def _parse_int(line: bytes) -> int:
    try:
        return int(line)
    except ValueError:
        raise ProtocolError("expected an integer") from None


def _parse(buf: bytearray, pos: int) -> tuple[Any, int]:
    if pos >= len(buf):
        raise Incomplete
    prefix = buf[pos]
    if prefix == ord("+"):
        line, end = _read_line(buf, pos + 1)
        return SimpleString(line.decode("utf-8", "replace")), end
    if prefix == ord("-"):
        line, end = _read_line(buf, pos + 1)
        return ErrorReply(line.decode("utf-8", "replace")), end
    if prefix == ord(":"):
        line, end = _read_line(buf, pos + 1)
        return _parse_int(line), end
    if prefix == ord("$"):
        line, end = _read_line(buf, pos + 1)
        length = _parse_int(line)
        if length == -1:
            return None, end
        if length < 0:
            raise ProtocolError("invalid bulk string length")
        if len(buf) < end + length + 2:
            raise Incomplete
        if buf[end + length : end + length + 2] != CRLF:
            raise ProtocolError("bulk string is not terminated by CRLF")
        return bytes(buf[end : end + length]), end + length + 2
    if prefix == ord("*"):
        line, end = _read_line(buf, pos + 1)
        count = _parse_int(line)
        if count == -1:
            return None, end
        if count < 0:
            raise ProtocolError("invalid array length")
        items: list[Any] = []
        cursor = end
        for _ in range(count):
            item, cursor = _parse(buf, cursor)
            items.append(item)
        return items, cursor
    # Not a RESP2 type prefix: treat the line as an inline command.
    line, end = _read_line(buf, pos)
    return line.split(), end
