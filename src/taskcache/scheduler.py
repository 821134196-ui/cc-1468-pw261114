"""写入调度器：提交窗口 + 优先级 + 低优先级配额保护。

核心不变量
----------
1. 同时处于“暂存写入 → fsync → 原子提交”的写作业数不超过 ``max_window``
   （即提交窗口大小）。
2. ``LOW`` 来源并发占用的窗口名额不超过 ``low_cap = max_window - reserve``
   （默认 ``reserve=1``）。因此即使低优先级写盘因磁盘变慢而长时间占着
   名额，至少仍有 ``reserve`` 个窗口名额随时可供 HIGH/NORMAL 使用，
   低优先级来源不可能占完整个提交窗口。
3. 排队调度按优先级严格优先（HIGH > NORMAL > LOW），同级 FIFO；
   LOW 等待超过 ``aging_delay`` 后在排序上提升一级，避免持续高优先级
   流量下的饥饿（提升只影响排队顺序，不突破 LOW 配额硬上限）。

调度器只负责“名额”；真正的磁盘 IO 在拿到 ``WriteTicket`` 后由调用方
在自己的线程里执行，于是慢盘会真实地拉长名额持有时间，优先级保护可以
被测试用真实线程观察到。
"""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Any, Callable

from .errors import SchedulerError, WriteWaitCancelled, WriteWaitTimeout


class Priority(IntEnum):
    """数值越小优先级越高。"""

    HIGH = 0
    NORMAL = 1
    LOW = 2


@dataclass(eq=False)
class WriteTicket:
    id: int
    priority: Priority
    key: str | None
    enqueued_at: float
    cancel_event: threading.Event | None = None
    granted_at: float | None = None
    released_at: float | None = None
    wait_timeout: float | None = None
    cancelled: bool = False
    timed_out: bool = False
    aged: bool = False

    @property
    def is_granted(self) -> bool:
        return self.granted_at is not None

    @property
    def is_done(self) -> bool:
        return self.released_at is not None or self.cancelled or self.timed_out


class WriteScheduler:
    """有界提交窗口的优先级调度器（线程安全）。"""

    def __init__(
        self,
        max_window: int = 4,
        *,
        reserve: int = 1,
        low_cap: int | None = None,
        aging_delay: float | None = None,
        poll_interval: float = 0.01,
        clock: Callable[[], float] = time.monotonic,
        on_event: Callable[[str, dict[str, Any]], None] | None = None,
    ) -> None:
        if max_window < 1:
            raise SchedulerError("max_window 必须 >= 1")
        if reserve < 0 or reserve >= max_window:
            raise SchedulerError("reserve 必须满足 0 <= reserve < max_window")
        self.max_window = max_window
        self.reserve = reserve
        # LOW 最多占用 max_window - reserve 个名额：永远给高优先级留路。
        self.low_cap = (max_window - reserve) if low_cap is None else low_cap
        if not (0 <= self.low_cap <= max_window):
            raise SchedulerError("low_cap 必须在 [0, max_window] 内")
        if self.low_cap > max_window - reserve and reserve > 0:
            # 显式给出的 low_cap 也不能吃掉保留名额。
            raise SchedulerError(
                f"low_cap={self.low_cap} 会占满保留名额 reserve={reserve}，"
                "低优先级可能占完提交窗口"
            )
        self.aging_delay = aging_delay
        self.poll_interval = poll_interval
        self._clock = clock
        self._on_event = on_event

        self._cond = threading.Condition(threading.Lock())
        self._queues: dict[Priority, deque[WriteTicket]] = {
            p: deque() for p in Priority
        }
        self._active: dict[int, WriteTicket] = {}
        self._active_low = 0
        self._seq = 0
        self._closed = False
        self.events: list[dict[str, Any]] = []

    # ------------------------------------------------------------------
    # 事件
    # ------------------------------------------------------------------

    def _emit(self, kind: str, ticket: WriteTicket | None = None, **extra: Any) -> None:
        ev = {
            "t": self._clock(),
            "kind": kind,
            "ticket_id": ticket.id if ticket else None,
            "priority": ticket.priority.name if ticket else None,
            "key": ticket.key if ticket else None,
            **extra,
        }
        self.events.append(ev)
        if self._on_event is not None:
            try:
                self._on_event(kind, ev)
            except Exception:  # 事件回调不能影响调度
                pass

    # ------------------------------------------------------------------
    # 核心调度
    # ------------------------------------------------------------------

    def _admissible_locked(self, ticket: WriteTicket) -> bool:
        if len(self._active) >= self.max_window:
            return False
        if ticket.priority is Priority.LOW and self._active_low >= self.low_cap:
            return False
        return True

    def _effective_rank(self, ticket: WriteTicket, now: float) -> int:
        rank = int(ticket.priority)
        if (
            self.aging_delay is not None
            and ticket.priority is Priority.LOW
            and now - ticket.enqueued_at >= self.aging_delay
        ):
            ticket.aged = True
            rank = int(Priority.NORMAL)  # 老化提升排序级别
        return rank

    def _pump_locked(self) -> None:
        """在有名额时按 (有效优先级, 入队时间) 选拔队首并授予名额。"""
        while True:
            now = self._clock()
            candidates: list[tuple[int, float, Priority, WriteTicket]] = []
            for prio, queue in self._queues.items():
                if not queue:
                    continue
                head = queue[0]
                if not self._admissible_locked(head):
                    continue
                rank = self._effective_rank(head, now)
                candidates.append((rank, head.enqueued_at, prio, head))
            if not candidates:
                return
            candidates.sort(key=lambda c: (c[0], c[1]))
            _, _, prio, ticket = candidates[0]
            queue = self._queues[prio]
            # 队首可能已被取消逻辑摘除；防御性确认。
            if not queue or queue[0] is not ticket:
                continue
            queue.popleft()
            ticket.granted_at = now
            self._active[ticket.id] = ticket
            if ticket.priority is Priority.LOW:
                self._active_low += 1
            self._emit(
                "write_granted",
                ticket,
                wait_ms=(now - ticket.enqueued_at) * 1000.0,
                active=len(self._active),
                active_low=self._active_low,
                aged=ticket.aged,
            )
            self._cond.notify_all()

    def acquire(
        self,
        priority: Priority = Priority.NORMAL,
        *,
        key: str | None = None,
        cancel_event: threading.Event | None = None,
        timeout: float | None = None,
    ) -> WriteTicket:
        """申请一个提交窗口名额；阻塞直到授予、取消或超时。

        返回的 ticket 必须最终调用 :meth:`release`（建议用
        ``with scheduler.slot(...)``）。
        """
        with self._cond:
            if self._closed:
                raise SchedulerError("调度器已关闭")
            self._seq += 1
            ticket = WriteTicket(
                id=self._seq,
                priority=priority,
                key=key,
                enqueued_at=self._clock(),
                cancel_event=cancel_event,
                wait_timeout=timeout,
            )
            self._queues[priority].append(ticket)
            self._emit("write_queued", ticket, queue_len=self._queue_len())
            self._pump_locked()

            deadline = None if timeout is None else self._clock() + timeout
            while ticket.granted_at is None:
                if ticket.cancelled:
                    raise WriteWaitCancelled(f"写入等待已取消: key={key}")
                if ticket.timed_out:
                    raise WriteWaitTimeout(f"写入等待超时: key={key}")
                if cancel_event is not None and cancel_event.is_set():
                    self._remove_queued_locked(ticket)
                    ticket.cancelled = True
                    self._emit("write_cancelled", ticket)
                    self._cond.notify_all()
                    raise WriteWaitCancelled(f"写入等待被取消: key={key}")
                remaining = None
                if deadline is not None:
                    remaining = deadline - self._clock()
                    if remaining <= 0:
                        self._remove_queued_locked(ticket)
                        ticket.timed_out = True
                        self._emit("write_timeout", ticket)
                        self._cond.notify_all()
                        raise WriteWaitTimeout(f"写入等待超时: key={key}")
                self._cond.wait(timeout=min(self.poll_interval, remaining) if remaining is not None else self.poll_interval)
            return ticket

    def _remove_queued_locked(self, ticket: WriteTicket) -> None:
        queue = self._queues[ticket.priority]
        try:
            queue.remove(ticket)
        except ValueError:
            pass

    def release(self, ticket: WriteTicket) -> None:
        """归还名额并推动下一轮调度。幂等。"""
        with self._cond:
            if ticket.released_at is not None:
                return
            ticket.released_at = self._clock()
            self._active.pop(ticket.id, None)
            if ticket.priority is Priority.LOW and self._active_low > 0:
                self._active_low -= 1
            self._emit(
                "write_released",
                ticket,
                held_ms=(ticket.released_at - (ticket.granted_at or ticket.released_at)) * 1000.0,
                active=len(self._active),
                active_low=self._active_low,
            )
            self._pump_locked()
            self._cond.notify_all()

    def slot(
        self,
        priority: Priority = Priority.NORMAL,
        *,
        key: str | None = None,
        cancel_event: threading.Event | None = None,
        timeout: float | None = None,
    ):
        """上下文管理器：申请名额，退出时自动释放（即使写入抛异常）。"""
        from contextlib import contextmanager

        @contextmanager
        def _cm():
            ticket = self.acquire(
                priority, key=key, cancel_event=cancel_event, timeout=timeout
            )
            try:
                yield ticket
            finally:
                self.release(ticket)

        return _cm()

    def close(self) -> None:
        with self._cond:
            self._closed = True
            for queue in self._queues.values():
                for ticket in queue:
                    ticket.cancelled = True
                queue.clear()
            self._cond.notify_all()

    # ------------------------------------------------------------------
    # 观测
    # ------------------------------------------------------------------

    def _queue_len(self) -> int:
        return sum(len(q) for q in self._queues.values())

    def snapshot(self) -> dict[str, Any]:
        with self._cond:
            return {
                "max_window": self.max_window,
                "low_cap": self.low_cap,
                "active": len(self._active),
                "active_low": self._active_low,
                "active_tickets": [
                    {"id": t.id, "priority": t.priority.name, "key": t.key}
                    for t in self._active.values()
                ],
                "queued": {p.name: len(q) for p, q in self._queues.items()},
                "queued_total": self._queue_len(),
            }

    def wait_until_idle(self, timeout: float = 5.0) -> bool:
        """测试辅助：等待所有名额释放且队列清空。"""
        deadline = time.monotonic() + timeout
        with self._cond:
            while time.monotonic() < deadline:
                if not self._active and self._queue_len() == 0:
                    return True
                self._cond.wait(timeout=0.02)
            return not self._active and self._queue_len() == 0
