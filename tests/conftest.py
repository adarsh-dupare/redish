"""Shared test fixtures: run a real Redish server in a background thread."""

from __future__ import annotations

import asyncio
import threading
from typing import Any

import pytest

from redish.server import RedishServer


class RunningServer:
    """A RedishServer running on its own event loop in a daemon thread."""

    def __init__(self, **kwargs: Any) -> None:
        self.loop = asyncio.new_event_loop()
        self.server = RedishServer("127.0.0.1", 0, **kwargs)
        self._ready = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self.error: BaseException | None = None

    def _run(self) -> None:
        asyncio.set_event_loop(self.loop)
        try:
            self.loop.run_until_complete(self.server.start())
        except BaseException as exc:  # pragma: no cover - only on startup failure
            self.error = exc
            self._ready.set()
            return
        self._ready.set()
        try:
            self.loop.run_forever()
        finally:
            self.loop.close()

    def start(self) -> "RunningServer":
        self._thread.start()
        if not self._ready.wait(5):
            raise TimeoutError("server did not start within 5 seconds")
        if self.error is not None:
            raise self.error
        return self

    @property
    def port(self) -> int:
        return self.server.port

    def stop(self) -> None:
        if not self._thread.is_alive():
            return
        future = asyncio.run_coroutine_threadsafe(self.server.stop(), self.loop)
        future.result(5)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self._thread.join(5)


@pytest.fixture
def server_factory():
    """Yield a factory that starts servers and stops them after the test."""
    running: list[RunningServer] = []

    def factory(**kwargs: Any) -> RunningServer:
        server = RunningServer(**kwargs).start()
        running.append(server)
        return server

    yield factory

    for server in running:
        server.stop()
