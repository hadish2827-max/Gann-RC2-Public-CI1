"""Shared cross-process transaction lock for provider stores and snapshots."""
from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
import threading
from typing import Iterator

from storage.datafeed_cache import CacheError, CacheIOError, _exclusive_file_lock


_STATE = threading.local()


class ProviderStoreTransaction:
    """Coordinate Ledger -> Outbox -> cache admission against backup snapshots.

    Every participant acquires this root-level lock before store-local locks.
    Network I/O must happen before entering the transaction.
    """

    def __init__(self, data_root: str | Path) -> None:
        self.data_root = Path(data_root)
        self.lock_path = self.data_root / ".provider-store-transaction.lock"

    @contextmanager
    def acquire(self) -> Iterator[None]:
        try:
            self.data_root.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise CacheIOError(
                f"Unable to create provider data root {self.data_root}: "
                f"{exc.__class__.__name__}: {exc}."
            ) from exc
        if self.data_root.is_symlink() or not self.data_root.is_dir():
            raise CacheError("Provider data root must be a real directory.")
        key = str(self.lock_path.resolve())
        held = getattr(_STATE, "held", None)
        if held is None:
            held = {}
            _STATE.held = held
        if key in held:
            held[key] += 1
            try:
                yield
            finally:
                held[key] -= 1
            return
        with _exclusive_file_lock(self.lock_path):
            held[key] = 1
            try:
                yield
            finally:
                held.pop(key, None)
