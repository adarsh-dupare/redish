"""Tests for the CLI reply formatter."""

from redish.cli import format_reply


def test_format_reply_scalars():
    assert format_reply("OK") == "OK"
    assert format_reply(None) == "(nil)"
    assert format_reply(42) == "(integer) 42"
    assert format_reply(b"hello") == '"hello"'
    assert format_reply(b"") == '""'


def test_format_reply_non_utf8_bytes():
    assert format_reply(b"\xff\xfe") == "b'\\xff\\xfe'"


def test_format_reply_lists():
    assert format_reply([]) == "(empty array)"
    assert format_reply([b"GET", b"key"]) == '1) "GET"\n2) "key"'
    assert format_reply([1, 2]) == "1) (integer) 1\n2) (integer) 2"
    nested = format_reply([b"a", [b"b"]])
    assert nested == '1) "a"\n2) 1) "b"'
