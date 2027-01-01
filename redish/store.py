"""In-memory data store with key expiry.

The store owns four data types: strings (``bytes``), lists (``list``),
hashes (``dict``) and sets (``set``).  Every key can carry an expiry
deadline.  Expired keys are removed lazily on access and also by a
periodic sweep started by the server, so expired keys never show up in
``KEYS`` or ``DBSIZE``.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any


def _now() -> float:
    return time.time()


@dataclass
class Entry:
    """One stored value together with its optional expiry deadline."""

    value: Any
    expires_at: float | None = None

    def is_expired(self, now: float) -> bool:
        return self.expires_at is not None and self.expires_at <= now


class Store:
    """Key-value database.  Not thread-safe: one event loop owns it."""

    def __init__(self) -> None:
        self._data: dict[bytes, Entry] = {}

    @staticmethod
    def type_name(value: Any) -> str:
        if isinstance(value, (bytes, bytearray)):
            return "string"
        if isinstance(value, list):
            return "list"
        if isinstance(value, dict):
            return "hash"
        if isinstance(value, set):
            return "set"
        return "unknown"

    def get(self, key: bytes, now: float | None = None) -> Entry | None:
        """Return the live entry for ``key``, or None if missing/expired."""
        entry = self._data.get(key)
        if entry is None:
            return None
        if entry.is_expired(_now() if now is None else now):
            del self._data[key]
            return None
        return entry

    def set(self, key: bytes, value: Any, expires_at: float | None = None) -> None:
        self._data[key] = Entry(value=value, expires_at=expires_at)

    def delete(self, key: bytes) -> bool:
        if self.get(key) is None:
            return False
        del self._data[key]
        return True

    def exists(self, key: bytes) -> bool:
        return self.get(key) is not None

    def type_of(self, key: bytes) -> str | None:
        entry = self.get(key)
        return self.type_name(entry.value) if entry is not None else None

    def keys(self) -> list[bytes]:
        self.purge_expired()
        return list(self._data)

    def size(self) -> int:
        self.purge_expired()
        return len(self._data)

    def clear(self) -> None:
        self._data.clear()

    def purge_expired(self, now: float | None = None) -> int:
        """Remove every expired key.  Returns the number of removed keys."""
        moment = _now() if now is None else now
        expired = [key for key, entry in self._data.items() if entry.is_expired(moment)]
        for key in expired:
            del self._data[key]
        return len(expired)
