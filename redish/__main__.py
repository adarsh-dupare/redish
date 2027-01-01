"""Entry point: ``python -m redish`` starts the server."""

from __future__ import annotations

import argparse
import asyncio
import logging

from .server import RedishServer


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="redish",
        description="Redish: a Redis-compatible in-memory database server written in pure Python.",
    )
    parser.add_argument("--host", default="127.0.0.1", help="address to bind (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=6380, help="TCP port to listen on (default: 6380)")
    parser.add_argument(
        "--aof",
        metavar="PATH",
        default=None,
        help="enable append-only file persistence and write it to PATH",
    )
    parser.add_argument(
        "--fsync",
        action="store_true",
        help="fsync the append-only file after every write (slower, safer)",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="logging level (default: INFO)",
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=args.log_level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    server = RedishServer(args.host, args.port, aof_path=args.aof, fsync=args.fsync)
    try:
        asyncio.run(server.serve_forever())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
