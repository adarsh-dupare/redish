"""Command-line client for Redish: ``python -m redish.cli``.

Run one command::

    python -m redish.cli --port 6380 SET greeting hello
    python -m redish.cli --port 6380 GET greeting

Or leave out the command to get an interactive prompt.
"""

from __future__ import annotations

import argparse
import shlex
import sys
from typing import Any

from .client import RedishClient, RedishError


def _format_scalar(value: Any) -> str:
    if isinstance(value, str):
        return value
    if value is None:
        return "(nil)"
    if isinstance(value, bool):
        return "(integer) 1" if value else "(integer) 0"
    if isinstance(value, int):
        return f"(integer) {value}"
    if isinstance(value, (bytes, bytearray)):
        raw = bytes(value)
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            return repr(raw)
        return f'"{text}"'
    return str(value)


def _format_lines(value: Any, pad: str) -> list[str]:
    if isinstance(value, list):
        if not value:
            return [pad + "(empty array)"]
        lines: list[str] = []
        for index, item in enumerate(value, 1):
            prefix = f"{pad}{index}) "
            inner = _format_lines(item, "")
            first, *rest = inner
            lines.append(prefix + first)
            lines.extend(" " * len(prefix) + line for line in rest)
        return lines
    return [pad + _format_scalar(value)]


def format_reply(value: Any, indent: int = 0) -> str:
    """Format a decoded reply the way redis-cli does."""
    return "\n".join(_format_lines(value, " " * indent))


def run_line(client: RedishClient, line: str) -> int:
    """Execute one command line and print the reply.  Returns an exit code."""
    try:
        tokens = shlex.split(line)
    except ValueError as exc:
        print(f"parse error: {exc}", file=sys.stderr)
        return 1
    if not tokens:
        return 0
    try:
        reply = client.execute(*tokens)
    except RedishError as exc:
        print(f"(error) {exc}")
        return 1
    except (OSError, ConnectionError) as exc:
        print(f"connection error: {exc}", file=sys.stderr)
        return 1
    print(format_reply(reply))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="redish-cli", description="Command-line client for Redish.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6380)
    parser.add_argument("command", nargs="*", help="run one command and exit")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    client = RedishClient(args.host, args.port)
    try:
        client.connect()
    except OSError as exc:
        print(f"could not connect to {args.host}:{args.port}: {exc}", file=sys.stderr)
        return 1
    try:
        if args.command:
            return run_line(client, " ".join(args.command))
        print(f"redish-cli connected to {args.host}:{args.port} (type a command, or 'exit')")
        while True:
            try:
                line = input(f"{args.host}:{args.port}> ")
            except (EOFError, KeyboardInterrupt):
                print()
                break
            line = line.strip()
            if not line:
                continue
            if line.lower() in ("exit", "quit"):
                break
            run_line(client, line)
        return 0
    finally:
        client.close()


if __name__ == "__main__":
    raise SystemExit(main())
