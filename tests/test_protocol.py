"""Tests for the RESP2 encoder and streaming parser."""

import pytest

from redish.protocol import (
    ErrorReply,
    MultiReply,
    ProtocolError,
    RespParser,
    SimpleString,
    encode,
)


def test_encode_simple_string():
    assert encode(SimpleString("OK")) == b"+OK\r\n"


def test_encode_error():
    assert encode(ErrorReply("ERR bad")) == b"-ERR bad\r\n"


def test_encode_integers_and_booleans():
    assert encode(42) == b":42\r\n"
    assert encode(-7) == b":-7\r\n"
    assert encode(True) == b":1\r\n"
    assert encode(False) == b":0\r\n"


def test_encode_bulk_strings():
    assert encode(b"hello") == b"$5\r\nhello\r\n"
    assert encode("hello") == b"$5\r\nhello\r\n"
    assert encode(b"") == b"$0\r\n\r\n"


def test_encode_null_bulk():
    assert encode(None) == b"$-1\r\n"


def test_encode_arrays():
    assert encode([b"a", b"bb"]) == b"*2\r\n$1\r\na\r\n$2\r\nbb\r\n"
    assert encode([]) == b"*0\r\n"
    assert encode([1, [b"x", None]]) == b"*2\r\n:1\r\n*2\r\n$1\r\nx\r\n$-1\r\n"


def test_encode_multi_reply():
    reply = MultiReply([[b"subscribe", b"news", 1], [b"subscribe", b"sport", 2]])
    assert encode(reply) == (
        b"*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n"
        b"*3\r\n$9\r\nsubscribe\r\n$5\r\nsport\r\n:2\r\n"
    )


def test_encode_rejects_unknown_type():
    with pytest.raises(TypeError):
        encode(object())


def test_parse_command():
    parser = RespParser()
    data = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"
    assert parser.feed(data) == [[b"SET", b"key", b"value"]]
    assert parser.buffered() == 0


def test_parse_handles_partial_chunks():
    parser = RespParser()
    data = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n"
    values = []
    for index in range(len(data)):
        values.extend(parser.feed(data[index : index + 1]))
        if index < len(data) - 1:
            assert values == []
            assert parser.ready() is False
    assert values == [[b"GET", b"key"]]


def test_parse_multiple_commands_in_one_chunk():
    parser = RespParser()
    data = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n"
    assert parser.feed(data) == [[b"PING"], [b"PING"]]


def test_parse_inline_commands():
    parser = RespParser()
    assert parser.feed(b"PING\r\n") == [[b"PING"]]
    assert parser.feed(b"SET greeting hello world\r\n") == [
        [b"SET", b"greeting", b"hello", b"world"]
    ]


def test_parse_replies():
    parser = RespParser()
    data = (
        b"+OK\r\n"
        b":42\r\n"
        b"$3\r\nhey\r\n"
        b"$-1\r\n"
        b"*2\r\n:1\r\n$1\r\na\r\n"
        b"-ERR bad\r\n"
    )
    assert parser.feed(data) == [
        SimpleString("OK"),
        42,
        b"hey",
        None,
        [1, b"a"],
        ErrorReply("ERR bad"),
    ]


def test_parse_null_array():
    parser = RespParser()
    assert parser.feed(b"*-1\r\n") == [None]


def test_bad_bulk_length_raises():
    parser = RespParser()
    with pytest.raises(ProtocolError):
        parser.feed(b"$abc\r\n")


def test_bulk_string_without_crlf_terminator_raises():
    parser = RespParser()
    with pytest.raises(ProtocolError):
        parser.feed(b"$3\r\nhelloXX")


def test_incomplete_bulk_waits_for_more_bytes():
    parser = RespParser()
    assert parser.feed(b"$5\r\nhel") == []
    assert parser.feed(b"lo\r\n") == [b"hello"]


def test_parser_recovers_after_protocol_error():
    parser = RespParser()
    with pytest.raises(ProtocolError):
        parser.feed(b"$bad\r\n")
    assert parser.buffered() == 0
    assert parser.feed(b"+OK\r\n") == [SimpleString("OK")]
