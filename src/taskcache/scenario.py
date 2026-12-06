"""叠加场景：缓存命中 × 取消等待 × 磁盘变慢。

本模块用**真实线程**跑通 :class:`SharedResultCache` + :class:`WriteScheduler`
+ :class:`ObjectStore`（延迟由 :class:`DelayedDisk` 注入），编排一条约
2 秒的时间轴；同时用 :mod:`taskcache.policy` 的解析模型生成“时段分区表”。

场景角色（名义时间，毫秒，与 :class:`WindowParams` 对齐）::

    t=0      H(HIGH) 提交 K_BIG（C=600）→ leader
    t=50     L1(LOW)  提交同一 K_BIG → 归并等待
    t=150    磁盘进入变慢窗口（每次写注入 ~420ms）
    t=180    L2(LOW)  提交 K_A（C=40）→ 220 拿到 LOW 名额（low_cap=1）
    t=200    L3(LOW)  提交 K_B（C=40）→ 因 LOW 配额已满在队列等待
    t=190    S0(NORMAL) 提交 K_SMALL（C=80）→ 270 算完，270 占窗口写盘
    t=210    S1(NORMAL) 提交 K_SMALL，要求 durable，等待超时 200ms
    t=220    S2(NORMAL) 提交 K_SMALL，耐心等待 → 270 计算发布即 COALESCED
    t=250    R0 读预热键 K_WARM → 缓存命中（与所有混沌并发）
    t=400    L1 的上游取消信号到达 → 等待取消；H 不受影响
    t=410    S1 的 durable 等待超时（leader 提交被慢盘/窗口拖住）
             → 策略判定 CANCEL_SMALL_DUP（K_SMALL 成本 80 ≤ 上限 150）
    t=600    H 的 K_BIG 计算完成，申请 HIGH 名额
    t≈710    L2 慢写释放；调度器在 H(HIGH)/S1(NORMAL)/L3(LOW) 中
             严格按优先级把名额给 H —— 低优先级没有占完窗口
    收尾     所有写提交；主线程再读 K_BIG/K_SMALL/K_A/K_B → 全部命中

``run_stacked_scenario`` 返回 :class:`ScenarioReport`，其中
``checks`` 是可被单元测试直接断言的不变量。
"""

from __future__ import annotations

import threading
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from .coalesce import (
    CacheStatus,
    CacheWaitCancelled,
    EventLog,
    SharedResultCache,
    TaskRequest,
    TaskResult,
)
from .disk import DelayedDisk, LocalDisk, ObjectStore
from .errors import TaskCancelled
from .keys import TaskKey
from .policy import (
    Region,
    WindowParams,
    classify_arrival,
    compress_intervals,
    sweep_regions,
)
from .scheduler import Priority, WriteScheduler


# ---------------------------------------------------------------------------
# 脚本化执行器：按输入 kind 决定计算时长，响应取消
# ---------------------------------------------------------------------------


class ScriptedExecutor:
    """按 ``input["kind"]`` 脚本化计算耗时与结果，并统计每种键的执行次数。"""

    def __init__(self, params: WindowParams) -> None:
        self.params = params
        self.counts: dict[str, int] = {}
        self._lock = threading.Lock()

    def _spec(self, kind: str) -> tuple[float, bytes]:
        p = self.params
        if kind == "big":
            return p.big_compute_ms / 1000.0, b"BIG-RESULT-payload"
        if kind == "small":
            return p.small_compute_ms / 1000.0, b"SMALL-RESULT-payload"
        if kind in ("a", "b", "c", "d"):
            return 0.04, f"{kind.upper()}-RESULT".encode()
        if kind == "warm":
            return 0.005, b"WARM-CACHED-RESULT"
        raise KeyError(f"未知脚本任务 kind={kind!r}")

    def execute(self, request: TaskRequest) -> TaskResult:
        kind = request.key.input["kind"]  # type: ignore[index]
        with self._lock:
            self.counts[kind] = self.counts.get(kind, 0) + 1
        delay, payload = self._spec(kind)
        deadline = time.monotonic() + delay
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            if request.cancel_event.is_set():
                raise TaskCancelled(f"脚本任务 {kind} 收到取消")
            time.sleep(min(0.01, remaining))
        return TaskResult(payload=payload, meta={"kind": kind})


class SlowDiskController:
    """用事件开关模拟磁盘变慢：慢窗内写操作注入约 420ms 延迟。"""

    def __init__(self, params: WindowParams) -> None:
        self.params = params
        self.slow = threading.Event()

    def delay_fn(self, op: str, path: Path) -> float:
        if self.slow.is_set():
            if op == "write":
                return self.params.slow_write_ms / 1000.0 * 0.84  # ≈420ms
            if op in ("fsync_file",):
                return 0.06
            if op == "fsync_dir":
                return 0.02
            return 0.0
        if op == "write":
            return 0.01
        if op in ("fsync_file", "fsync_dir"):
            return 0.005
        return 0.0


# ---------------------------------------------------------------------------
# 报告结构
# ---------------------------------------------------------------------------


@dataclass
class ActorRecord:
    name: str
    priority: str
    key_label: str
    status: str
    elapsed_ms: float
    detail: dict[str, Any] = field(default_factory=dict)


@dataclass
class ScenarioReport:
    root: Path
    params: WindowParams
    actors: list[ActorRecord]
    events: list[dict[str, Any]]
    scheduler_events: list[dict[str, Any]]
    counters: dict[str, int]
    scheduler_snapshot: dict[str, Any]
    decisions: list[dict[str, Any]]
    interval_maps: dict[str, Any]
    checks: dict[str, bool]
    check_details: dict[str, str]
    grant_order: list[str]
    disk_max_hold_ms: float
    timeline_text: str

    @property
    def ok(self) -> bool:
        return all(self.checks.values())

    def checks_text(self) -> str:
        lines = []
        for name, passed in self.checks.items():
            mark = "PASS" if passed else "FAIL"
            lines.append(f"  [{mark}] {name}: {self.check_details.get(name, '')}")
        return "\n".join(lines)

    def decisions_text(self) -> str:
        lines = []
        for d in self.decisions:
            row = d["decision"]
            lines.append(
                f"  · {d['name']:<34} → {row['region']:<22} "
                f"wait={row['wait_ms']:>7}ms dup={str(row['dup_ms']):>7}ms "
                f"phase={row['phase']:<7}\n      {d['context']}\n      {row['rationale']}"
            )
        return "\n".join(lines)

    def intervals_text(self) -> str:
        lines = []
        for name, intervals in self.interval_maps.items():
            lines.append(f"  [{name}]")
            for lo, hi, region in intervals:
                lines.append(f"    {lo:>7.0f}–{hi:>7.0f}ms  {region}")
        return "\n".join(lines)

    def to_text(self) -> str:
        p = self.params
        out: list[str] = []
        out.append("=" * 78)
        out.append("共享结果缓存 · 叠加场景（缓存命中 + 取消等待 + 磁盘变慢）")
        out.append(
            f"提交窗口 W={p.window}，LOW 上限 low_cap={p.low_cap}（保留 "
            f"{p.window - p.low_cap} 个高优先级名额）；"
            f"慢盘窗 [{p.slow_start_ms:.0f},{p.slow_end_ms:.0f}]ms，"
            f"慢写 ≈{p.slow_write_ms:.0f}ms"
        )
        out.append("=" * 78)
        out.append("\n-- 演员结果 --")
        for a in self.actors:
            out.append(
                f"  {a.name:<10} {a.priority:<6} {a.key_label:<8} "
                f"{a.status:<22} {a.elapsed_ms:9.1f}ms  {a.detail}"
            )
        out.append("\n-- 关键事件时间线（相对场景起点）--")
        out.append(self.timeline_text)
        out.append("\n-- 策略判定点（解析时间窗模型）--")
        out.append(self.decisions_text())
        out.append("\n-- 到达时刻扫描出的时段分区 --")
        out.append(self.intervals_text())
        out.append("\n-- 不变量检查 --")
        out.append(self.checks_text())
        out.append(
            f"\n调度器最终快照: active={self.scheduler_snapshot['active']} "
            f"queued={self.scheduler_snapshot['queued_total']}；"
            f"最慢窗口持有 {self.disk_max_hold_ms:.0f}ms；"
            f"授权顺序(按键): {' < '.join(self.grant_order) or '(无)'}"
        )
        out.append(f"缓存计数: {self.counters}")
        out.append("=" * 78)
        return "\n".join(out)


# ---------------------------------------------------------------------------
# 场景执行
# ---------------------------------------------------------------------------


def _key(kind: str) -> TaskKey:
    return TaskKey(executor="demo-executor", executor_version="1", input={"kind": kind})


def run_stacked_scenario(
    root: str | Path | None = None,
    *,
    verbose: bool = False,
) -> ScenarioReport:
    params = WindowParams()
    root_path = Path(root) if root is not None else Path(
        tempfile.mkdtemp(prefix="taskcache-stacked-", dir="/tmp")
    )
    root_path.mkdir(parents=True, exist_ok=True)

    clock = time.monotonic
    disk_ctrl = SlowDiskController(params)
    disk = DelayedDisk(LocalDisk(), delay_fn=disk_ctrl.delay_fn, clock=clock)
    store = ObjectStore(root_path, disk=disk)

    events = EventLog(clock=clock)
    scheduler = WriteScheduler(
        max_window=params.window,
        reserve=params.window - params.low_cap,  # W=2, low_cap=1 → reserve=1
        clock=clock,
        on_event=lambda kind, ev: events.emit(
            "sched_" + kind,
            **{k: v for k, v in ev.items() if k not in ("t",)},
        ),
    )
    executor = ScriptedExecutor(params)
    cache = SharedResultCache(
        store, scheduler=scheduler, executor=executor, events=events, clock=clock
    )

    labels = {
        _key("warm").digest()[:12]: "K_WARM",
        _key("big").digest()[:12]: "K_BIG",
        _key("small").digest()[:12]: "K_SMALL",
        _key("a").digest()[:12]: "K_A",
        _key("b").digest()[:12]: "K_B",
    }

    # 预热 K_WARM：场景开始前已提交，模拟“更早的缓存”。
    warm_key = _key("warm")
    store.write_through(warm_key.digest(), b"WARM-CACHED-RESULT", meta={"seed": True})

    records: dict[str, ActorRecord] = {}
    rec_lock = threading.Lock()
    threads: list[threading.Thread] = []

    def record(name: str, **kw: Any) -> None:
        with rec_lock:
            records[name] = ActorRecord(name=name, **kw)

    def actor(
        name: str,
        fn: Callable[[], None],
        *,
        priority: str = "?",
        key_label: str = "?",
    ) -> None:
        def wrapper() -> None:
            t0 = clock()
            try:
                fn()
            except Exception as exc:  # 演员异常也要进报告，不能让线程静默
                record(
                    name, priority=priority, key_label=key_label,
                    status=f"error:{type(exc).__name__}",
                    elapsed_ms=(clock() - t0) * 1000.0, detail={"error": str(exc)[:200]},
                )

        th = threading.Thread(target=wrapper, name=f"actor-{name}", daemon=True)
        threads.append(th)
        th.start()

    def sleep_ms(ms: float) -> None:
        time.sleep(ms / 1000.0)

    # -- 计时器：慢盘开关 + L1 的上游取消 ----------------------------------
    l1_cancel = threading.Event()
    timers = [
        threading.Timer(params.slow_start_ms / 1000.0, disk_ctrl.slow.set),
        threading.Timer(params.slow_end_ms / 1000.0, disk_ctrl.slow.clear),
        threading.Timer(0.40, l1_cancel.set),
    ]
    for t in timers:
        t.daemon = True
        t.start()

    # -- H：HIGH，K_BIG leader ---------------------------------------------
    def h_actor() -> None:
        sleep_ms(0)
        req = TaskRequest(
            key=_key("big"), source="H-foreground", priority=Priority.HIGH,
            estimated_compute_ms=params.big_compute_ms,
        )
        out = cache.get(req)
        record("H", priority="HIGH", key_label="K_BIG", status=out.status.value,
               elapsed_ms=out.elapsed_ms, detail={"durable": out.durable})

    # -- L1：LOW，同键等待，t=400 被上游取消 --------------------------------
    def l1_actor() -> None:
        sleep_ms(50)
        req = TaskRequest(
            key=_key("big"), source="L1-background", priority=Priority.LOW,
            cancel_event=l1_cancel,
        )
        t0 = clock()
        try:
            out = cache.get(req)
            record("L1", priority="LOW", key_label="K_BIG", status=out.status.value,
                   elapsed_ms=(clock() - t0) * 1000.0)
        except CacheWaitCancelled as exc:
            record("L1", priority="LOW", key_label="K_BIG", status="cancelled",
                   elapsed_ms=(clock() - t0) * 1000.0,
                   detail={"reason": getattr(exc, "reason", "cancel")})

    # -- L2/L3：LOW 不同键，慢盘下抢占/排队 LOW 配额 ------------------------
    def low_writer(name: str, kind: str, offset_ms: float) -> None:
        sleep_ms(offset_ms)
        req = TaskRequest(key=_key(kind), source=name, priority=Priority.LOW)
        t0 = clock()
        out = cache.get(req)
        record(name, priority="LOW", key_label=f"K_{kind.upper()}",
               status=out.status.value, elapsed_ms=(clock() - t0) * 1000.0,
               detail={"durable": out.durable})

    # -- S0：NORMAL，K_SMALL leader ----------------------------------------
    def s0_actor() -> None:
        sleep_ms(190)
        req = TaskRequest(
            key=_key("small"), source="S0-small-leader", priority=Priority.NORMAL,
            estimated_compute_ms=params.small_compute_ms,
        )
        out = cache.get(req)
        record("S0", priority="NORMAL", key_label="K_SMALL", status=out.status.value,
               elapsed_ms=out.elapsed_ms, detail={"durable": out.durable})

    # -- S1：NORMAL，durable 等待超时 → 策略允许的小规模重复 ---------------
    s1_state: dict[str, Any] = {}

    def s1_actor() -> None:
        sleep_ms(210)
        req = TaskRequest(
            key=_key("small"), source="S1-interactive", priority=Priority.NORMAL,
            wait_timeout=params.small_wait_timeout_ms / 1000.0 + 0.16,  # ≈200ms
            wait_durable=True,
            estimated_compute_ms=params.small_compute_ms,
        )
        t0 = clock()
        try:
            cache.get(req)
            s1_state["wait"] = "unexpected-success"
        except CacheWaitCancelled as exc:
            reason = getattr(exc, "reason", "timeout")
            s1_state["cancel_reason"] = reason
            # 解析模型判定（名义坐标 t=410，leader 190 启动，
            # S0 的提交名义上到 ~790 才完成 → 还剩 ~380ms 磁盘等待）。
            decision = classify_arrival(
                now_ms=410.0,
                compute_ms=params.small_compute_ms,
                leader_start_ms=190.0,
                budget_ms=120.0,
                dup_budget_ms=params.dup_budget_ms,
                task_cost_ms=params.small_compute_ms,
                write_remaining_ms=380.0,
            )
            s1_state["decision"] = decision.region.value
            if decision.region is Region.CANCEL_SMALL_DUP:
                dup_out = cache.run_duplicate(req)
                record("S1", priority="NORMAL", key_label="K_SMALL",
                       status="duplicate-after-cancel",
                       elapsed_ms=(clock() - t0) * 1000.0,
                       detail={"cancel_reason": reason,
                               "policy": decision.region.value,
                               "dup_durable": dup_out.durable})
            else:
                record("S1", priority="NORMAL", key_label="K_SMALL",
                       status=f"cancelled-no-dup:{decision.region.value}",
                       elapsed_ms=(clock() - t0) * 1000.0,
                       detail={"cancel_reason": reason})

    # -- S2：NORMAL，耐心归并 K_SMALL，计算发布即返回 -----------------------
    def s2_actor() -> None:
        sleep_ms(220)
        req = TaskRequest(
            key=_key("small"), source="S2-patient", priority=Priority.NORMAL,
            wait_timeout=2.0,
        )
        out = cache.get(req)
        record("S2", priority="NORMAL", key_label="K_SMALL", status=out.status.value,
               elapsed_ms=out.elapsed_ms, detail={"shared": out.shared})

    # -- R0：t=250 读预热键，并发缓存命中 -----------------------------------
    def r0_actor() -> None:
        sleep_ms(250)
        req = TaskRequest(key=warm_key, source="R0-warm-reader", priority=Priority.NORMAL)
        out = cache.get(req)
        record("R0", priority="NORMAL", key_label="K_WARM", status=out.status.value,
               elapsed_ms=out.elapsed_ms)

    actor("H", h_actor, priority="HIGH", key_label="K_BIG")
    actor("L1", l1_actor, priority="LOW", key_label="K_BIG")
    actor("L2", lambda: low_writer("L2", "a", 180), priority="LOW", key_label="K_A")
    actor("L3", lambda: low_writer("L3", "b", 200), priority="LOW", key_label="K_B")
    actor("S0", s0_actor, priority="NORMAL", key_label="K_SMALL")
    actor("S1", s1_actor, priority="NORMAL", key_label="K_SMALL")
    actor("S2", s2_actor, priority="NORMAL", key_label="K_SMALL")
    actor("R0", r0_actor, priority="NORMAL", key_label="K_WARM")

    for th in threads:
        th.join(timeout=20.0)
    for t in timers:
        t.cancel()

    # -- 收尾：主线程再读所有键，验证写入已提交且可命中 ---------------------
    final_hits: dict[str, bool] = {}
    for label, key in [
        ("K_BIG", _key("big")),
        ("K_SMALL", _key("small")),
        ("K_A", _key("a")),
        ("K_B", _key("b")),
        ("K_WARM", warm_key),
    ]:
        out = cache.get(TaskRequest(key=key, source="final-reader", priority=Priority.HIGH))
        final_hits[label] = out.status == CacheStatus.HIT

    # 给后台事件一点收敛时间（调度器事件在 release 时已同步记录，这里仅兜底）。
    time.sleep(0.05)

    # ------------------------------------------------------------------
    # 策略判定点表（确定性解析模型）
    # ------------------------------------------------------------------
    p = params
    decision_points = [
        ("R0 并发读预热键", "t=250 读 K_WARM（场景开始前已提交）",
         dict(now_ms=250.0, compute_ms=50.0, budget_ms=100.0,
              dup_budget_ms=p.dup_budget_ms, cache_committed_at_ms=0.0)),
        ("L1 取消 K_BIG 等待(t=400, 有余量)",
         "L1 在 t=400 被上游取消；若其截止在 t=600，剩余预算 200ms；"
         "K_BIG C=600，t=400 时还剩 200ms",
         dict(now_ms=400.0, compute_ms=p.big_compute_ms, leader_start_ms=0.0,
              budget_ms=200.0, dup_budget_ms=p.dup_budget_ms,
              task_cost_ms=p.big_compute_ms)),
        ("L1 取消 K_BIG 等待(t=400, 紧预算)",
         "同一取消时刻但剩余预算只有 100ms：等待赶不上，大任务又超过重复上限",
         dict(now_ms=400.0, compute_ms=p.big_compute_ms, leader_start_ms=0.0,
              budget_ms=100.0, dup_budget_ms=p.dup_budget_ms,
              task_cost_ms=p.big_compute_ms)),
        ("S2 耐心归并 K_SMALL(t=220)",
         "S2 在 t=220 加入 S0(t=190 启动, C=80)；非 durable，270 即交付",
         dict(now_ms=220.0, compute_ms=p.small_compute_ms, leader_start_ms=190.0,
              budget_ms=200.0, dup_budget_ms=p.dup_budget_ms,
              task_cost_ms=p.small_compute_ms)),
        ("S1 磁盘绑定等待取消(t=410)",
         "S1 要求 durable；K_SMALL 计算 270 已完成，但 S0 的提交被慢盘与"
         "窗口争用拖到名义 t≈790，t=410 时还剩 ~380ms 磁盘等待；"
         "剩余预算 120ms；小任务成本 80 ≤ 重复上限 150",
         dict(now_ms=410.0, compute_ms=p.small_compute_ms, leader_start_ms=190.0,
              budget_ms=120.0, dup_budget_ms=p.dup_budget_ms,
              task_cost_ms=p.small_compute_ms, write_remaining_ms=380.0)),
        ("H 收尾后读 K_BIG(t=1150)",
         "H 的 K_BIG 名义提交完成于 ~1120；后续相同输入直接命中",
         dict(now_ms=1150.0, compute_ms=p.big_compute_ms, budget_ms=100.0,
              dup_budget_ms=p.dup_budget_ms, cache_committed_at_ms=1120.0)),
    ]
    decisions = [
        {"name": name, "context": ctx, "decision": classify_arrival(**kw).as_row()}
        for name, ctx, kw in decision_points
    ]

    # 时段扫描图。
    big_sweep = sweep_regions(
        compute_ms=p.big_compute_ms, budget_ms=350.0, dup_budget_ms=p.dup_budget_ms,
        start_ms=0.0, end_ms=1200.0, step_ms=10.0, cache_committed_at_ms=1120.0,
    )
    small_sweep = sweep_regions(
        compute_ms=p.small_compute_ms, budget_ms=40.0, dup_budget_ms=p.dup_budget_ms,
        start_ms=190.0, end_ms=270.0, step_ms=5.0, leader_start_ms=190.0,
    )
    interval_maps = {
        "K_BIG 到达时刻轴(等待预算350ms, 1120后已提交)": [
            (round(a, 1), round(b, 1), r.value) for a, b, r in compress_intervals(big_sweep)
        ],
        "K_SMALL 到达时刻轴(短耐心40ms, 计算窗190-270)": [
            (round(a, 1), round(b, 1), r.value) for a, b, r in compress_intervals(small_sweep)
        ],
    }

    # ------------------------------------------------------------------
    # 不变量检查
    # ------------------------------------------------------------------
    sched_events = list(scheduler.events)
    granted = [e for e in sched_events if e["kind"] == "write_granted"]
    released = [e for e in sched_events if e["kind"] == "write_released"]

    cap_ok = all(
        e.get("active", 0) <= p.window and e.get("active_low", 0) <= p.low_cap
        for e in granted
    )
    grant_order_labels = []
    for e in sorted(granted, key=lambda e: e["t"]):
        grant_order_labels.append(labels.get(e.get("key", ""), e.get("key", "?")))

    def grant_time(label: str) -> float | None:
        for e in sorted(granted, key=lambda e: e["t"]):
            if labels.get(e.get("key", "")) == label:
                return e["t"]
        return None

    t_big_grant = grant_time("K_BIG")
    t_kb_grant = grant_time("K_B")
    high_jumps = (
        t_big_grant is not None and t_kb_grant is not None and t_big_grant < t_kb_grant
    )
    max_hold = max((e.get("held_ms", 0.0) for e in released), default=0.0)
    staging_clean = store.staging.active_count() == 0 and not list(
        store.staging.dir.glob("*.tmp")
    )

    def actor_status(name: str) -> str:
        return records.get(name, ActorRecord("", "", "", "missing", 0.0)).status

    checks = {
        "warm_cache_hit_concurrent": records.get("R0") is not None
        and records["R0"].status == "hit",
        "big_key_computed_once": executor.counts.get("big", 0) == 1,
        "l1_wait_cancelled": actor_status("L1") == "cancelled",
        "leader_survives_cancel_and_commits": actor_status("H") == "computed"
        and final_hits["K_BIG"],
        "small_coalesced_to_leader": actor_status("S2") == "coalesced",
        "small_dup_after_cancel_policy": actor_status("S1") == "duplicate-after-cancel"
        and executor.counts.get("small", 0) == 2,
        "low_cap_never_exceeded": cap_ok,
        "high_priority_jumps_low_queue": high_jumps,
        "slow_disk_stretches_window": max_hold > 200.0,
        "staging_area_clean_after_commit": staging_clean,
        "all_keys_hit_on_reread": all(final_hits.values()),
    }
    details = {
        "warm_cache_hit_concurrent": f"R0={actor_status('R0')}",
        "big_key_computed_once": f"ScriptedExecutor counts['big']={executor.counts.get('big', 0)}（H 执行，L1 仅等待）",
        "l1_wait_cancelled": f"L1={records['L1'].detail if 'L1' in records else None}",
        "leader_survives_cancel_and_commits": f"H={actor_status('H')}，收尾 K_BIG hit={final_hits['K_BIG']}",
        "small_coalesced_to_leader": f"S2={actor_status('S2')}（S0 是 leader）",
        "small_dup_after_cancel_policy": f"S1={actor_status('S1')}，small 执行次数={executor.counts.get('small', 0)}（S0 leader + S1 小规模重复）",
        "low_cap_never_exceeded": f"所有 write_granted 事件 active<= {p.window} 且 active_low<= {p.low_cap}",
        "high_priority_jumps_low_queue": f"授权时间序: {' < '.join(grant_order_labels)}；K_BIG(HIGH) 先于 K_B(LOW)",
        "slow_disk_stretches_window": f"调度器记录的最大名额持有 {max_hold:.0f}ms（慢盘注入 ~420ms/写）",
        "staging_area_clean_after_commit": f"active={store.staging.active_count()}，tmp 文件={list(store.staging.dir.glob('*.tmp'))}",
        "all_keys_hit_on_reread": str(final_hits),
    }

    timeline_text = events.format_timeline()

    return ScenarioReport(
        root=root_path,
        params=p,
        actors=[records[n] for n in ("H", "L1", "L2", "L3", "S0", "S1", "S2", "R0") if n in records],
        events=list(events.events),
        scheduler_events=sched_events,
        counters=cache.stats(),
        scheduler_snapshot=scheduler.snapshot(),
        decisions=decisions,
        interval_maps=interval_maps,
        checks=checks,
        check_details=details,
        grant_order=grant_order_labels,
        disk_max_hold_ms=max_hold,
        timeline_text=timeline_text,
    )
