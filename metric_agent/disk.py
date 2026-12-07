"""Byte-accounted disk simulation plus a real on-disk managed store.

The node is disk constrained.  :class:`SimDisk` models a filesystem with a
hard capacity and external consumption (the runaway logs that fill the node
disk in the scenario); every byte the agent writes is counted and a write
past capacity raises :class:`DiskFull`.  :class:`ManagedFS` additionally
persists the agent's files under a real state directory, so the cache and
ledger are genuine artifacts rather than in-memory playthings.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Union


class DiskFull(RuntimeError):
    """Raised when a write would exceed the simulated filesystem capacity."""


class SimDisk:
    def __init__(self, capacity_bytes: int, external_used_bytes: int = 0):
        if external_used_bytes > capacity_bytes:
            raise ValueError("external usage already exceeds capacity")
        self.capacity_bytes = int(capacity_bytes)
        self.external_used_bytes = int(external_used_bytes)
        self.agent_used_bytes = 0
        self.write_count = 0
        self.free_count = 0
        self.enospc_count = 0

    @property
    def free_bytes(self) -> int:
        return self.capacity_bytes - self.external_used_bytes - self.agent_used_bytes

    @property
    def used_bytes(self) -> int:
        return self.external_used_bytes + self.agent_used_bytes

    def write(self, n_bytes: int) -> None:
        n = int(n_bytes)
        if n < 0:
            raise ValueError("negative write")
        self.write_count += 1
        if self.agent_used_bytes + n + self.external_used_bytes > self.capacity_bytes:
            self.enospc_count += 1
            raise DiskFull(
                f"ENOSPC: need {n} B, free {self.free_bytes} B "
                f"(capacity {self.capacity_bytes}, external {self.external_used_bytes}, "
                f"agent {self.agent_used_bytes})"
            )
        self.agent_used_bytes += n

    def free(self, n_bytes: int) -> None:
        n = int(n_bytes)
        if n < 0:
            raise ValueError("negative free")
        self.free_count += 1
        self.agent_used_bytes = max(0, self.agent_used_bytes - n)


class ManagedFS:
    """Small filesystem helper that accounts every persisted byte via SimDisk."""

    def __init__(self, root: Union[str, Path], disk: SimDisk):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.disk = disk
        self._sizes: dict[str, int] = {}
        for path in self.root.rglob("*"):
            if path.is_file():
                rel = str(path.relative_to(self.root))
                size = path.stat().st_size
                self._sizes[rel] = size
                disk.agent_used_bytes += size

    def _path(self, rel: str) -> Path:
        p = (self.root / rel).resolve()
        if not str(p).startswith(str(self.root.resolve())):
            raise ValueError(f"path escapes state dir: {rel}")
        return p

    def write_text(self, rel: str, text: str) -> int:
        data = text.encode("utf-8")
        old = self._sizes.get(rel, 0)
        if old:
            self.disk.free(old)
        self.disk.write(len(data))
        p = self._path(rel)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_name(p.name + ".tmp")
        tmp.write_bytes(data)
        os.replace(tmp, p)
        self._sizes[rel] = len(data)
        return len(data)

    def append_text(self, rel: str, text: str) -> int:
        data = text.encode("utf-8")
        self.disk.write(len(data))
        p = self._path(rel)
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("ab") as fh:
            fh.write(data)
        self._sizes[rel] = self._sizes.get(rel, 0) + len(data)
        return len(data)

    def read_text(self, rel: str) -> str:
        return self._path(rel).read_text(encoding="utf-8")

    def exists(self, rel: str) -> bool:
        return self._path(rel).exists()

    def remove(self, rel: str) -> int:
        p = self._path(rel)
        size = self._sizes.get(rel, p.stat().st_size if p.exists() else 0)
        if p.exists():
            p.unlink()
        if size:
            self.disk.free(size)
        self._sizes.pop(rel, None)
        return size

    def size_of(self, rel: str) -> int:
        return self._sizes.get(rel, 0)

    def total_managed_bytes(self) -> int:
        return sum(self._sizes.values())
