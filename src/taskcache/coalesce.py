"""正在计算的归并（singleflight）与共享缓存门面。

一次 ``get(request)`` 的流水线::

    键归一 digest
      ├─ 磁盘命中（ObjectStore.get）          → HIT，不执行、不占窗口
      ├─ 已有同键 Inflight（正在计算）         → 挂为等待方
      │     ├─ 等待结果事件（计算完成即发布）   → COALESCED，共享一次计算
      │     ├─ 等待方可被自己的 cancel/超时取消 → CacheWaitCancelled
      │     │                                 （不影响 leader 与其它等待方）
      │     └─ 可选 wait_durable：再等提交完成
      └─ 无 Inflight → 当选 leader：
            执行任务 → 立即向等待方发布结果 → 经 WriteScheduler 占窗口
            → StagingArea 暂存写 → 原子提交 → 清理 Inflight

关键时序选择：**计算完成即向归并等待方发布内存结果**，磁盘写入在其后经
调度器进行。这样慢盘只会拉长写入窗口占用与未来命中的延迟，不会把正在
归并的计算等待拖在磁盘 IO 上；是否要求“落盘后才返回”由
``TaskRequest.wait_durable`` 显式选择。
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Protocol

from .disk import CacheEntry, ObjectStore
from .errors import CacheWaitCancelled, WriteWaitCancelled
from .keys import TaskKey
from .scheduler import Priority, WriteScheduler, WriteTicket


# ---------------------------------------------------------------------------
# 任务与执行器
# ---------------------------------------------------------------------------


@dataclass
class TaskResult:
    """执行器产出的结果；``payload`` 是可缓存的原始字节。"""

    payload: bytes
    meta: dict[str, Any] = field(default_factory=dict)


class TaskExecutor(Protocol):
    def execute(self, request: "TaskRequest") -> TaskResult: ...


class CallableExecutor:
    """把 ``fn(request) -> bytes | TaskResult`` 适配成 TaskExecutor。

    fn 应协作式响应 ``request.cancel_event``（例如在长循环中检查并抛出
    :class:`~taskcache.errors.TaskCancelled`）。
    """

    def __init__(self, fn: Callable[["TaskRequest"], "bytes | TaskResult"]) -> None:
        self.fn = fn
        self.execution_count = 0
        self._count_lock = threading.Lock()

    def execute(self, request: "TaskRequest") -> TaskResult:
        with self._count_lock:
            self.execution_count += 1
        out = self.fn(request)
        if isinstance(out, TaskResult):
            return out
        if isinstance(out, (bytes, bytearray)):
            return TaskResult(payload=bytes(out))
        raise TypeError(f"执行器返回值必须是 bytes 或 TaskResult，收到 {type(out)!r}")


@dataclass
class TaskRequest:
    """一次任务提交。``key`` 决定缓存键；其余是调度/取消语义。"""

    key: TaskKey
    source: str = "unknown"
    priority: Priority = Priority.NORMAL
    cancel_event: threading.Event = field(default_factory=threading.Event)
    #: 最多为归并结果等待多少秒；None 表示一直等到结果或被取消。
    wait_timeout: float | None = None
    #: True 时等待方额外等待 leader 的磁盘提交完成（拿 durable 结果）。
    wait_durable: bool = False
    #: 写入窗口排队超时（秒）；None 表示不超时。
    write_timeout: float | None = None
    #: 预计单独计算耗时（毫秒），供策略层判断“小规模重复”。
    estimated_compute_ms: float | None = None


class CacheStatus(str, Enum):
    HIT = "hit"                  # 磁盘缓存命中，未执行
    COALESCED = "coalesced"      # 复用了正在进行的同键计算
    COMPUTED = "computed"        # 本调用作为 leader 执行了计算
    DUPLICATE = "duplicate"      # 策略允许的显式小规模重复计算


@dataclass
class CacheOutcome:
    status: CacheStatus
    digest: str
    result: TaskResult
    durable: bool
    shared: bool
    elapsed_ms: float
    source: str = "unknown"
    detail: dict[str, Any] = field(default_factory=dict)

    @property
    def payload(self) -> bytes:
        return self.result.payload


# ---------------------------------------------------------------------------
# 事件日志
# ---------------------------------------------------------------------------


class EventLog:
    """线程安全的结构化事件时间线，供场景演示与测试断言。"""

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.monotonic,
        on_event: Callable[[str, dict[str, Any]], None] | None = None,
    ) -> None:
        self._clock = clock
        self.on_event = on_event
        self.events: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self.t0: float | None = None

    def emit(self, kind: str, **fields: Any) -> dict[str, Any]:
        now = self._clock()
        if self.t0 is None:
            self.t0 = now
        ev = {"t": now, "rel_ms": (now - self.t0) * 1000.0, "kind": kind, **fields}
        with self._lock:
            self.events.append(ev)
        if self.on_event is not None:
            try:
                self.on_event(kind, ev)
            except Exception:
                pass
        return ev

    def kinds(self) -> list[str]:
        with self._lock:
            return [e["kind"] for e in self.events]

    def of_kind(self, kind: str) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(e) for e in self.events if e["kind"] == kind]

    def count(self, kind: str) -> int:
        return len(self.of_kind(kind))

    def format_timeline(self, *, max_fields: int = 3) -> str:
        lines = []
        with self._lock:
            for e in self.events:
                extra = []
                for k in ("source", "key", "priority", "reason", "wait_ms", "held_ms",
                          "active", "active_low", "durable", "exec_count"):
                    if k in e and len(extra) < max_fields + 2:
                        extra.append(f"{k}={e[k]}")
                lines.append(f"  {e['rel_ms']:8.1f}ms  {e['kind']:<22} {' '.join(extra)}")
        return "\n".join(lines)


# ---------------------------------------------------------------------------
# 在途归并项
# ---------------------------------------------------------------------------


class Inflight:
    """同一个 digest 的一次在途计算及其等待方同步点。"""

    def __init__(self, digest: str) -> None:
        self.digest = digest
        self.result_event = threading.Event()   # 计算完成、结果可交付
        self.committed_event = threading.Event()  # 磁盘提交尝试结束
        self.result: TaskResult | None = None
        self.error: BaseException | None = None
        self.durable: bool = False
        self.commit_error: BaseException | None = None
        self.waiters = 0
        self._lock = threading.Lock()

    def publish(self, result: TaskResult) -> None:
        self.result = result
        self.result_event.set()

    def fail(self, error: BaseException) -> None:
        self.error = error
        self.result_event.set()

    def mark_commit(self, *, durable: bool, error: BaseException | None = None) -> None:
        self.durable = durable
        self.commit_error = error
        self.committed_event.set()

    def add_waiter(self) -> None:
        with self._lock:
            self.waiters += 1

    def remove_waiter(self) -> None:
        with self._lock:
            self.waiters = max(0, self.waiters - 1)


# ---------------------------------------------------------------------------
# 缓存门面
# ---------------------------------------------------------------------------


class SharedResultCache:
    """共享结果缓存：命中跳过执行，未命中时归并在途计算并调度写入。"""

    def __init__(
        self,
        store: ObjectStore,
        *,
        scheduler: WriteScheduler | None = None,
        executor: TaskExecutor | None = None,
        events: EventLog | None = None,
        clock: Callable[[], float] = time.monotonic,
        poll_interval: float = 0.01,
    ) -> None:
        self.store = store
        self.scheduler = scheduler or WriteScheduler(clock=clock)
        self.executor = executor
        self.events = events or EventLog(clock=clock)
        self._clock = clock
        self.poll_interval = poll_interval
        self._inflight: dict[str, Inflight] = {}
        self._inflight_lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self._counters: dict[str, int] = {
            "hit": 0, "leader": 0, "coalesced": 0, "wait_cancelled": 0,
            "duplicate": 0, "computed_error": 0, "write_committed": 0,
            "write_failed": 0, "write_cancelled": 0,
        }

    # ------------------------------------------------------------------
    # 统计
    # ------------------------------------------------------------------

    def _bump(self, name: str, n: int = 1) -> None:
        with self._stats_lock:
            self._counters[name] = self._counters.get(name, 0) + n

    def stats(self) -> dict[str, int]:
        with self._stats_lock:
            return dict(self._counters)

    def inflight_keys(self) -> list[str]:
        with self._inflight_lock:
            return list(self._inflight.keys())

    def inflight_waiters(self, digest: str) -> int:
        with self._inflight_lock:
            inf = self._inflight.get(digest)
            return inf.waiters if inf else 0

    # ------------------------------------------------------------------
    # 主入口
    # ------------------------------------------------------------------

    def get(self, request: TaskRequest) -> CacheOutcome:
        """按 ``request.key`` 取结果：命中 / 归并等待 / 当选 leader。"""
        started = self._clock()
        digest = request.key.digest()

        # 1) 磁盘命中：不执行、不占暂存区、不进写入调度。
        entry = self.store.get(digest)
        if entry is not None:
            self._bump("hit")
            self.events.emit(
                "cache_hit", key=digest[:12], source=request.source,
                bytes=len(entry.payload), stored_at=entry.stored_at,
            )
            return CacheOutcome(
                status=CacheStatus.HIT, digest=digest,
                result=TaskResult(payload=entry.payload, meta=dict(entry.meta)),
                durable=True, shared=False,
                elapsed_ms=(self._clock() - started) * 1000.0,
                source=request.source,
            )

        # 2) 尝试加入在途归并。
        with self._inflight_lock:
            inflight = self._inflight.get(digest)
            if inflight is None:
                inflight = Inflight(digest)
                self._inflight[digest] = inflight
                leader = True
            else:
                leader = False
                inflight.add_waiter()

        if not leader:
            return self._wait_as_coalesced(request, digest, inflight, started)

        # 3) leader：执行 → 发布 → 调度写入 → 摘除归并项。
        self._bump("leader")
        self.events.emit(
            "leader_elected", key=digest[:12], source=request.source,
            priority=request.priority.name,
        )
        try:
            if self.executor is None:
                raise RuntimeError("SharedResultCache 未配置 executor，无法作为 leader 执行")
            result = self.executor.execute(request)
        except BaseException as exc:  # 执行失败/取消：通知所有等待方
            self._bump("computed_error")
            inflight.fail(exc)
            # durable 等待方等的是 committed_event；计算失败时也要唤醒它们，
            # 否则会一直挂到自己的 wait_timeout。
            inflight.mark_commit(durable=False, error=exc)
            self.events.emit(
                "compute_failed", key=digest[:12], source=request.source,
                error=type(exc).__name__,
            )
            raise
        else:
            inflight.publish(result)
            self.events.emit(
                "compute_done", key=digest[:12], source=request.source,
                bytes=len(result.payload),
            )
            durable = self._persist(digest, result, request, inflight)
            return CacheOutcome(
                status=CacheStatus.COMPUTED, digest=digest, result=result,
                durable=durable, shared=False,
                elapsed_ms=(self._clock() - started) * 1000.0,
                source=request.source,
                detail={"waiters": inflight.waiters},
            )
        finally:
            with self._inflight_lock:
                # 只有自己仍是注册表中的该项时才摘除。
                if self._inflight.get(digest) is inflight:
                    del self._inflight[digest]

    def _wait_as_coalesced(
        self,
        request: TaskRequest,
        digest: str,
        inflight: Inflight,
        started: float,
    ) -> CacheOutcome:
        self._bump("coalesced")
        self.events.emit(
            "waiter_joined", key=digest[:12], source=request.source,
            priority=request.priority.name,
            durable=request.wait_durable, waiters=inflight.waiters,
        )
        try:
            result = self._wait_event(
                inflight.result_event if not request.wait_durable else inflight.committed_event,
                request,
                what="coalesced-result",
            )
        except CacheWaitCancelled as exc:
            inflight.remove_waiter()
            self._bump("wait_cancelled")
            self.events.emit(
                "wait_cancelled", key=digest[:12], source=request.source,
                reason=getattr(exc, "reason", "cancelled"),
                waited_ms=(self._clock() - started) * 1000.0,
            )
            raise

        if request.wait_durable:
            if inflight.error is not None:
                raise inflight.error
            # committed_event 已置位；result 一定已发布。
            assert inflight.result is not None
            result = inflight.result
            durable = inflight.durable
        else:
            if inflight.error is not None:
                raise inflight.error
            assert inflight.result is not None
            result = inflight.result
            durable = False  # 内存结果已交付，磁盘提交可能仍在进行

        self.events.emit(
            "coalesced_delivered", key=digest[:12], source=request.source,
            durable=durable, waited_ms=(self._clock() - started) * 1000.0,
        )
        return CacheOutcome(
            status=CacheStatus.COALESCED, digest=digest, result=result,
            durable=durable, shared=True,
            elapsed_ms=(self._clock() - started) * 1000.0,
            source=request.source,
            detail={"leader_waiters": inflight.waiters},
        )

    def _wait_event(
        self,
        event: threading.Event,
        request: TaskRequest,
        *,
        what: str,
    ) -> None:
        deadline = (
            None if request.wait_timeout is None
            else self._clock() + max(0.0, request.wait_timeout)
        )
        while not event.wait(timeout=self.poll_interval):
            if request.cancel_event is not None and request.cancel_event.is_set():
                exc = CacheWaitCancelled(
                    f"来源 {request.source!r} 等待{what}被取消 (key={request.key.digest()[:12]})"
                )
                exc.reason = "cancel"  # type: ignore[attr-defined]
                raise exc
            if deadline is not None and self._clock() >= deadline:
                exc = CacheWaitCancelled(
                    f"来源 {request.source!r} 等待{what}超时 "
                    f"{request.wait_timeout}s (key={request.key.digest()[:12]})"
                )
                exc.reason = "timeout"  # type: ignore[attr-defined]
                raise exc

    # ------------------------------------------------------------------
    # 显式重复计算（策略层在取消等待后对“小规模任务”使用）
    # ------------------------------------------------------------------

    def run_duplicate(self, request: TaskRequest) -> CacheOutcome:
        """绕过在途归并，立即独立执行一次并照常写入缓存。

        调用方（策略层）必须保证这是“允许的小规模重复”：任务预计成本
        低于重复预算，且等待归并已不可行。
        """
        started = self._clock()
        digest = request.key.digest()
        self._bump("duplicate")
        self.events.emit(
            "duplicate_started", key=digest[:12], source=request.source,
            estimated_ms=request.estimated_compute_ms,
        )
        if self.executor is None:
            raise RuntimeError("SharedResultCache 未配置 executor")
        result = self.executor.execute(request)
        self.events.emit(
            "duplicate_compute_done", key=digest[:12], source=request.source,
            bytes=len(result.payload),
        )
        durable = self._persist(digest, result, request, inflight=None)
        return CacheOutcome(
            status=CacheStatus.DUPLICATE, digest=digest, result=result,
            durable=durable, shared=False,
            elapsed_ms=(self._clock() - started) * 1000.0,
            source=request.source,
        )

    # ------------------------------------------------------------------
    # 写入调度 + 暂存提交
    # ------------------------------------------------------------------

    def _persist(
        self,
        digest: str,
        result: TaskResult,
        request: TaskRequest,
        inflight: Inflight | None,
    ) -> bool:
        """申请提交窗口 → 暂存写 → 原子提交。返回是否已落盘。

        缓存写入是 best-effort：调度取消/超时或磁盘错误只计数与发事件，
        不把已经算出的结果变成失败（内存结果已交付给归并等待方）。
        """
        ticket: WriteTicket | None = None
        try:
            ticket = self.scheduler.acquire(
                request.priority,
                key=digest[:12],
                cancel_event=request.cancel_event,
                timeout=request.write_timeout,
            )
            self.events.emit(
                "write_slot_acquired", key=digest[:12], source=request.source,
                priority=request.priority.name,
                staging=self.store.staging.snapshot(),
            )
            self.store.write_through(
                digest,
                result.payload,
                meta={
                    "source": request.source,
                    "executor": request.key.executor,
                    "executor_version": request.key.executor_version,
                    "produced_by": "leader" if inflight is not None else "duplicate",
                },
            )
            self._bump("write_committed")
            self.events.emit(
                "write_committed", key=digest[:12], source=request.source,
                staging=self.store.staging.snapshot(),
            )
            if inflight is not None:
                inflight.mark_commit(durable=True)
            return True
        except (WriteWaitCancelled,) as exc:
            self._bump("write_cancelled")
            self.events.emit(
                "write_cancelled", key=digest[:12], source=request.source,
                error=type(exc).__name__,
            )
            if inflight is not None:
                inflight.mark_commit(durable=False, error=exc)
            return False
        except Exception as exc:
            # 兜底：任何写入/调度异常都按写入失败处理（缓存 best-effort），
            # 并保证 inflight 的 committed_event 终态被置位。
            self._bump("write_failed")
            self.events.emit(
                "write_failed", key=digest[:12], source=request.source,
                error=type(exc).__name__, detail=str(exc)[:200],
            )
            if inflight is not None:
                inflight.mark_commit(durable=False, error=exc)
            return False
        finally:
            if ticket is not None:
                self.scheduler.release(ticket)
