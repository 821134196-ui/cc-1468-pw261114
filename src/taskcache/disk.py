"""磁盘缓存存储、暂存区与原子提交。

缓存对象文件布局::

    <root>/objects/<aa>/<剩余 62 位摘要>      # 最终对象（原子 rename 到位）
    <root>/staging/<digest前12>-<uuid>.tmp     # 写入中的暂存文件

对象文件是一个自描述信封::

    TASKCACHE-CACHE-V1\\n
    <一行 JSON 头：key/stored_at/payload_len/meta>\\n
    <原始结果 payload 字节>

写入流程严格走“暂存区”：先在 ``staging/`` 写临时文件并 fsync，再
``os.replace`` 到 ``objects/`` 下的最终路径（同一文件系统，rename 原子），
最后 fsync 父目录。任何失败都清理暂存文件。并发写同一个键时，两个临时
文件互不干扰，最后一次 replace 胜出（内容由键决定，语义等价）。
"""

from __future__ import annotations

import json
import os
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Protocol

from .errors import CacheError

MAGIC = b"TASKCACHE-CACHE-V1\n"


# ---------------------------------------------------------------------------
# 磁盘抽象
# ---------------------------------------------------------------------------


class DiskLayer(Protocol):
    """所有磁盘操作的抽象，便于注入慢盘/故障盘与记录操作时间线。"""

    def mkdir(self, path: Path, *, parents: bool = True, exist_ok: bool = True) -> None: ...

    def write_file(self, path: Path, data: bytes) -> None: ...

    def read_file(self, path: Path) -> bytes: ...

    def fsync_file(self, path: Path) -> None: ...

    def fsync_dir(self, path: Path) -> None: ...

    def replace(self, src: Path, dst: Path) -> None: ...

    def unlink(self, path: Path) -> None: ...

    def exists(self, path: Path) -> bool: ...


class LocalDisk:
    """真实本地磁盘实现。"""

    def mkdir(self, path: Path, *, parents: bool = True, exist_ok: bool = True) -> None:
        Path(path).mkdir(parents=parents, exist_ok=exist_ok)

    def write_file(self, path: Path, data: bytes) -> None:
        with open(path, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())

    def read_file(self, path: Path) -> bytes:
        with open(path, "rb") as f:
            return f.read()

    def fsync_file(self, path: Path) -> None:
        with open(path, "rb") as f:
            os.fsync(f.fileno())

    def fsync_dir(self, path: Path) -> None:
        flags = os.O_RDONLY
        if hasattr(os, "O_DIRECTORY"):
            flags |= os.O_DIRECTORY
        fd = os.open(path, flags)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def replace(self, src: Path, dst: Path) -> None:
        os.replace(src, dst)

    def unlink(self, path: Path) -> None:
        os.unlink(path)

    def exists(self, path: Path) -> bool:
        return Path(path).exists()


@dataclass
class DiskOp:
    op: str
    path: str
    started_at: float
    duration: float
    bytes_: int = 0


DelayFn = Callable[[str, Path], float]


class DelayedDisk:
    """包装任意 ``DiskLayer``，按操作注入延迟并记录操作时间线。

    ``delay_fn(op, path)`` 返回该操作额外睡眠的秒数；返回 0 表示不延迟。
    这样测试/演示可以把“磁盘变慢”做成时间窗（例如 150ms~1200ms 之间
    每次写/fsync 加 0.45s），而不必真的把磁盘压慢。
    """

    def __init__(
        self,
        inner: DiskLayer | None = None,
        delay_fn: DelayFn | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self.inner = inner or LocalDisk()
        self.delay_fn = delay_fn or (lambda op, path: 0.0)
        self._clock = clock
        self._sleep = sleeper
        self.ops: list[DiskOp] = []

    def _run(self, op: str, path: Path, fn: Callable[[], Any], *, bytes_: int = 0) -> Any:
        start = self._clock()
        delay = float(self.delay_fn(op, Path(path)))
        if delay > 0:
            self._sleep(delay)
        try:
            return fn()
        finally:
            end = self._clock()
            self.ops.append(DiskOp(op, str(path), start, end - start, bytes_))

    def mkdir(self, path: Path, *, parents: bool = True, exist_ok: bool = True) -> None:
        self._run("mkdir", path, lambda: self.inner.mkdir(path, parents=parents, exist_ok=exist_ok))

    def write_file(self, path: Path, data: bytes) -> None:
        self._run(
            "write", path, lambda: self.inner.write_file(path, data), bytes_=len(data)
        )

    def read_file(self, path: Path) -> bytes:
        return self._run("read", path, lambda: self.inner.read_file(path))

    def fsync_file(self, path: Path) -> None:
        self._run("fsync_file", path, lambda: self.inner.fsync_file(path))

    def fsync_dir(self, path: Path) -> None:
        self._run("fsync_dir", path, lambda: self.inner.fsync_dir(path))

    def replace(self, src: Path, dst: Path) -> None:
        self._run("replace", dst, lambda: self.inner.replace(src, dst))

    def unlink(self, path: Path) -> None:
        self._run("unlink", path, lambda: self.inner.unlink(path))

    def exists(self, path: Path) -> bool:
        return self.inner.exists(path)

    def write_phase_ms(self) -> float:
        """最近一次写+fsync 的实测耗时（毫秒），供场景报告使用。"""
        total = 0.0
        for op in reversed(self.ops):
            if op.op in ("write", "fsync_file"):
                total += op.duration * 1000
        return total


# ---------------------------------------------------------------------------
# 暂存区
# ---------------------------------------------------------------------------


@dataclass
class StagingLease:
    id: str
    digest: str
    tmp_path: Path
    size: int
    created_at: float
    committed: bool = False


class StagingArea:
    """跟踪暂存区占用：每个写入租约对应一个 ``staging/`` 临时文件。

    提交窗口（``WriteScheduler``）控制并发写入数；暂存区本身额外记录
    活跃文件数与字节数，便于断言“写入确实占用暂存区”以及慢盘期间的占用。
    """

    def __init__(
        self,
        root: Path | str,
        disk: DiskLayer,
        *,
        max_files: int | None = None,
        max_bytes: int | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.dir = Path(root) / "staging"
        self.disk = disk
        self.max_files = max_files
        self.max_bytes = max_bytes
        self._clock = clock
        self._leases: dict[str, StagingLease] = {}
        self._bytes = 0
        self.disk.mkdir(self.dir, parents=True, exist_ok=True)

    def acquire(self, digest: str, size: int = 0) -> StagingLease:
        if self.max_files is not None and len(self._leases) >= self.max_files:
            raise CacheError(f"暂存区文件数已达上限 {self.max_files}")
        if self.max_bytes is not None and self._bytes + size > self.max_bytes:
            raise CacheError(
                f"暂存区字节配额不足：已用 {self._bytes}，申请 {size}，上限 {self.max_bytes}"
            )
        lease_id = uuid.uuid4().hex
        tmp_name = f"{digest[:12]}-{lease_id[:12]}.tmp"
        lease = StagingLease(
            id=lease_id,
            digest=digest,
            tmp_path=self.dir / tmp_name,
            size=size,
            created_at=self._clock(),
        )
        self._leases[lease_id] = lease
        self._bytes += size
        return lease

    def release(self, lease: StagingLease) -> None:
        if self._leases.pop(lease.id, None) is not None:
            self._bytes -= lease.size

    def active_count(self) -> int:
        return len(self._leases)

    def active_bytes(self) -> int:
        return self._bytes

    def active_paths(self) -> list[Path]:
        return [l.tmp_path for l in self._leases.values()]

    def snapshot(self) -> dict[str, Any]:
        return {
            "active_files": self.active_count(),
            "active_bytes": self.active_bytes(),
            "files": [p.name for p in self.active_paths()],
        }


# ---------------------------------------------------------------------------
# 对象存储
# ---------------------------------------------------------------------------


@dataclass
class CacheEntry:
    key: str
    payload: bytes
    meta: dict[str, Any] = field(default_factory=dict)
    stored_at: float = 0.0


def build_envelope(digest: str, payload: bytes, meta: dict[str, Any] | None, now: float) -> bytes:
    header = {
        "key": digest,
        "stored_at": now,
        "payload_len": len(payload),
        "meta": meta or {},
    }
    header_bytes = json.dumps(header, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return MAGIC + header_bytes + b"\n" + payload


class ObjectStore:
    """内容寻址的磁盘缓存；键即 SHA-256 摘要，对象按前两字节分片。"""

    def __init__(
        self,
        root: Path | str,
        disk: DiskLayer | None = None,
        *,
        staging: StagingArea | None = None,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        self.root = Path(root)
        self.objects_dir = self.root / "objects"
        self.disk: DiskLayer = disk or LocalDisk()
        self.staging = staging or StagingArea(self.root, self.disk)
        self._wall_clock = wall_clock
        self.disk.mkdir(self.objects_dir, parents=True, exist_ok=True)

    def object_path(self, digest: str) -> Path:
        if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
            raise CacheError(f"非法缓存键摘要: {digest!r}")
        return self.objects_dir / digest[:2] / digest[2:]

    def get(self, digest: str) -> CacheEntry | None:
        """命中返回 ``CacheEntry``；不存在或信封损坏返回 ``None``（按未命中处理）。"""
        path = self.object_path(digest)
        try:
            data = self.disk.read_file(path)
        except FileNotFoundError:
            return None
        except OSError:
            return None
        try:
            if not data.startswith(MAGIC):
                raise ValueError("bad magic")
            rest = data[len(MAGIC) :]
            nl = rest.index(b"\n")
            header = json.loads(rest[:nl].decode("utf-8"))
            payload = rest[nl + 1 :]
            if header.get("key") != digest:
                raise ValueError("key mismatch")
            if int(header.get("payload_len", -1)) != len(payload):
                raise ValueError("payload length mismatch")
            return CacheEntry(
                key=digest,
                payload=payload,
                meta=header.get("meta", {}) or {},
                stored_at=float(header.get("stored_at", 0.0)),
            )
        except (ValueError, UnicodeDecodeError, json.JSONDecodeError, KeyError):
            # 损坏对象： best-effort 清除，避免反复命中坏文件。
            try:
                self.disk.unlink(path)
            except OSError:
                pass
            return None

    def exists(self, digest: str) -> bool:
        return self.disk.exists(self.object_path(digest))

    def write_through(
        self,
        digest: str,
        payload: bytes,
        meta: dict[str, Any] | None = None,
        *,
        now: float | None = None,
    ) -> Path:
        """经暂存区原子写入并提交。调用方负责先取得提交窗口名额。"""
        envelope = build_envelope(
            digest, payload, meta, self._wall_clock() if now is None else now
        )
        lease = self.staging.acquire(digest, size=len(envelope))
        try:
            self.disk.write_file(lease.tmp_path, envelope)
            self.disk.fsync_file(lease.tmp_path)
            final = self.object_path(digest)
            self.disk.mkdir(final.parent, parents=True, exist_ok=True)
            self.disk.replace(lease.tmp_path, final)
            self.disk.fsync_dir(final.parent)
            lease.committed = True
            return final
        except BaseException:
            try:
                self.disk.unlink(lease.tmp_path)
            except OSError:
                pass
            raise
        finally:
            self.staging.release(lease)
