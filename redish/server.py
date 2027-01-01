"""Asyncio TCP server for Redish.

One task per connection reads bytes, parses RESP2 commands and hands them
to the shared :class:`~redish.commands.CommandProcessor`.  Because commands
run on a single event loop they are atomic with respect to each other, the
same guarantee Redis gives its clients.  A background task sweeps expired
keys every 100 ms.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import time
from typing import Any

from .commands import CommandProcessor
from .persistence import AppendOnlyFile
from .protocol import ErrorReply, ProtocolError, RespParser, encode
from .store import Store

logger = logging.getLogger("redish.server")

#: Commands a client may still send while it is in subscribe mode.
SUBSCRIBE_MODE_COMMANDS = frozenset({b"SUBSCRIBE", b"UNSUBSCRIBE", b"PING", b"QUIT"})

EXPIRY_SWEEP_INTERVAL = 0.1


class ClientConnection:
    """State for one connected client."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader = reader
        self.writer = writer
        self.subscribed: set[bytes] = set()
        self.parser = RespParser()
        self.closed = False

    @property
    def peer(self) -> str:
        peer = self.writer.get_extra_info("peername")
        return f"{peer[0]}:{peer[1]}" if peer else "unknown"

    def send(self, value: Any) -> None:
        if self.closed:
            return
        self.writer.write(encode(value))

    def push(self, value: Any) -> None:
        """Deliver a pub/sub message to this connection."""
        self.send(value)

    async def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            self.writer.close()
            await asyncio.wait_for(self.writer.wait_closed(), timeout=1.0)
        except (ConnectionError, RuntimeError, asyncio.TimeoutError):
            pass


class PubSub:
    """Channel subscriptions and message fan-out."""

    def __init__(self) -> None:
        self._channels: dict[bytes, set[ClientConnection]] = {}

    def subscribe(self, conn: ClientConnection, channel: bytes) -> int:
        self._channels.setdefault(channel, set()).add(conn)
        conn.subscribed.add(channel)
        return len(conn.subscribed)

    def unsubscribe(self, conn: ClientConnection, channel: bytes) -> int:
        subscribers = self._channels.get(channel)
        if subscribers is not None:
            subscribers.discard(conn)
            if not subscribers:
                del self._channels[channel]
        conn.subscribed.discard(channel)
        return len(conn.subscribed)

    def remove(self, conn: ClientConnection) -> None:
        for channel in list(conn.subscribed):
            self.unsubscribe(conn, channel)

    def publish(self, channel: bytes, message: bytes) -> int:
        subscribers = self._channels.get(channel)
        if not subscribers:
            return 0
        delivered = 0
        payload = [b"message", channel, message]
        for conn in list(subscribers):
            if conn.closed:
                continue
            conn.push(payload)
            delivered += 1
        return delivered

    def channels(self) -> list[bytes]:
        return list(self._channels)


class RedishServer:
    """The Redish server.  Create one, then ``await start()``."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 6380,
        *,
        aof_path: str | None = None,
        fsync: bool = False,
        log_commands: bool = False,
    ) -> None:
        self.host = host
        self.port = port
        self.store = Store()
        self.pubsub = PubSub()
        self.aof = AppendOnlyFile(aof_path, fsync=fsync) if aof_path else None
        self.processor = CommandProcessor(
            self.store, aof=self.aof, pubsub=self.pubsub, server=self
        )
        self._connections: set[ClientConnection] = set()
        self._tasks: set[asyncio.Task[Any]] = set()
        self._server: asyncio.AbstractServer | None = None
        self._expiry_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self.started_at: float | None = None
        self.log_commands = log_commands
        self.replayed_commands = 0

    @property
    def client_count(self) -> int:
        return len(self._connections)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    async def start(self) -> None:
        if self._server is not None:
            return
        if self.aof is not None:
            self.processor.replaying = True
            try:
                self.replayed_commands = self.aof.replay(
                    lambda name, args: self.processor.execute(None, name, args)
                )
            finally:
                self.processor.replaying = False
            logger.info(
                "Replayed %d command(s) from %s", self.replayed_commands, self.aof.path
            )
        self._server = await asyncio.start_server(
            self._handle_client, self.host, self.port
        )
        sockname = self._server.sockets[0].getsockname()
        self.port = sockname[1]
        self.started_at = time.time()
        self._stop_event = asyncio.Event()
        self._expiry_task = asyncio.create_task(self._expiry_loop(), name="redish-expiry")
        logger.info("Redish listening on %s:%d", self.host, self.port)

    async def stop(self) -> None:
        if self._server is None:
            return
        # Python 3.12's Server.wait_closed() waits for active handlers, so
        # stop accepting first, then cancel handlers and close connections,
        # and only then wait for the server to report itself closed.
        self._server.close()
        if self._expiry_task is not None:
            self._expiry_task.cancel()
            await asyncio.gather(self._expiry_task, return_exceptions=True)
            self._expiry_task = None
        tasks = [task for task in self._tasks if not task.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for conn in list(self._connections):
            await conn.close()
        self._connections.clear()
        await self._server.wait_closed()
        self._server = None
        if self.aof is not None:
            self.aof.close()
        logger.info("Redish stopped")

    async def serve_forever(self) -> None:
        """Start the server and block until SIGINT/SIGTERM."""
        await self.start()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self._stop_event.set)
            except (NotImplementedError, RuntimeError):
                pass
        await self._stop_event.wait()
        await self.stop()

    # ------------------------------------------------------------------
    # Connection handling
    # ------------------------------------------------------------------
    async def _expiry_loop(self) -> None:
        while True:
            await asyncio.sleep(EXPIRY_SWEEP_INTERVAL)
            try:
                self.store.purge_expired()
            except Exception:  # pragma: no cover - defensive
                logger.exception("expiry sweep failed")

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        conn = ClientConnection(reader, writer)
        self._connections.add(conn)
        task = asyncio.current_task()
        if task is not None:
            self._tasks.add(task)
        logger.debug("client connected: %s", conn.peer)
        try:
            await self._serve_connection(conn)
        except asyncio.CancelledError:
            raise
        except ConnectionError:
            pass
        except Exception:  # pragma: no cover - defensive
            logger.exception("unhandled error for client %s", conn.peer)
        finally:
            self.pubsub.remove(conn)
            self._connections.discard(conn)
            if task is not None:
                self._tasks.discard(task)
            await conn.close()
            logger.debug("client disconnected: %s", conn.peer)

    async def _serve_connection(self, conn: ClientConnection) -> None:
        while True:
            data = await conn.reader.read(65536)
            if not data:
                return
            try:
                values = conn.parser.feed(data)
            except ProtocolError as exc:
                conn.send(ErrorReply(f"ERR Protocol error: {exc}"))
                await conn.writer.drain()
                return
            for value in values:
                if not isinstance(value, list) or not value:
                    continue
                if not all(isinstance(item, (bytes, bytearray)) for item in value):
                    conn.send(ErrorReply("ERR Protocol error: expected bulk string"))
                    continue
                args = [bytes(item) for item in value]
                name = args[0].decode("latin-1").upper()
                if conn.subscribed and name.encode("latin-1") not in SUBSCRIBE_MODE_COMMANDS:
                    conn.send(
                        ErrorReply(
                            f"ERR Can't execute '{name.lower()}': only "
                            "(P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT / RESET "
                            "are allowed in this context"
                        )
                    )
                    continue
                reply = self.processor.execute(conn, name, args[1:])
                conn.send(reply)
                if self.log_commands:
                    rendered = " ".join(arg.decode("utf-8", "replace") for arg in args[:4])
                    logger.info("%s -> %r", rendered, reply)
                if name == "QUIT":
                    await conn.writer.drain()
                    return
            await conn.writer.drain()
