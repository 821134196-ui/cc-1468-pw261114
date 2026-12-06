"""时间窗判定模型：等待归并 vs 允许小规模重复计算。

这是对真实调度/归并行为的**解析近似**，用于把叠加场景里的时间轴翻译成
“哪个时段该用哪种策略”的结论；场景演示和文档的区间表由它生成，
单元测试对边界数值做精确断言。

核心量（均为毫秒，相对某个共享键的 leader 启动时刻 t=0）：

- ``C``        该键任务的单独计算耗时（同键输入相同，leader 与重复者成本相同）
- ``e = now``  决策时刻 leader 已经运行的时间（leader 于 0 启动）
- ``R = max(0, C - e)``  到计算结果发布的剩余时间
- ``W``        若调用方要求落盘后交付（wait_durable），还需等待的
               写入排队 + 慢盘提交时间；默认交付点是计算完成，W=0
- ``b``        本次决策可用的等待/截止预算（从 now 起）
- ``B``        “小规模重复”的成本上限：只有 ``task_cost <= B`` 的任务
               才允许显式重复，避免把昂贵的大计算复制 N 份

判定规则（按优先级）：

1. 键已提交（``now >= committed_at``）→ ``HIT``：直接命中，零执行。
2. ``R + W <= b`` → ``COALESCE_WAIT``：等待赶得上预算，且不增加计算与
   写入窗口压力，这是默认且最优的选择。
3. 等待不可行，但 ``task_cost <= B`` 且 ``task_cost <= b`` →
   ``CANCEL_SMALL_DUP``：取消等待后立刻跑一份小规模重复能在预算内完成。
4. 否则 → ``DEADLINE_INFEASIBLE``：无论等还是重复都赶不上；对低优先级
   后台来源应继续归并等待（它没有紧截止期），对交互来源应快速失败或
   降级（如返回旧缓存/排队重试），而不是复制大计算。
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class Region(str, Enum):
    HIT = "cache-hit"
    COALESCE_WAIT = "wait-coalesce"
    CANCEL_SMALL_DUP = "cancel-small-duplicate"
    DEADLINE_INFEASIBLE = "deadline-infeasible"


# 面向叠加场景的脚本化参数（毫秒）。与 scenario.py 中的脚本保持一致。
@dataclass(frozen=True)
class WindowParams:
    big_compute_ms: float = 600.0      # K_BIG：昂贵共享任务
    small_compute_ms: float = 80.0     # K_SMALL：可重复的小任务
    dup_budget_ms: float = 150.0       # 小规模重复的成本上限 B
    normal_write_ms: float = 50.0      # 盘正常时一次提交
    slow_write_ms: float = 500.0       # 盘变慢时一次提交（含排队影响）
    slow_start_ms: float = 150.0       # 慢盘时间窗起点
    slow_end_ms: float = 1200.0       # 慢盘时间窗终点
    window: int = 2                    # 提交窗口大小
    low_cap: int = 1                   # LOW 名额上限 = window - reserve(1)
    big_wait_budget_ms: float = 350.0  # L1 对 K_BIG 的等待耐心
    small_wait_timeout_ms: float = 40.0
    small_deadline_ms: float = 90.0    # S1 取消后剩余总预算


@dataclass(frozen=True)
class Decision:
    region: Region
    wait_latency_ms: float
    duplicate_latency_ms: float | None
    wait_meets_budget: bool
    duplicate_allowed_by_scale: bool
    duplicate_meets_budget: bool
    dominant_phase: str  # "hit" | "compute" | "disk" | "none"
    rationale: str

    def as_row(self) -> dict[str, Any]:
        return {
            "region": self.region.value,
            "wait_ms": round(self.wait_latency_ms, 1),
            "dup_ms": None if self.duplicate_latency_ms is None
            else round(self.duplicate_latency_ms, 1),
            "wait_ok": self.wait_meets_budget,
            "dup_ok": self.duplicate_meets_budget,
            "phase": self.dominant_phase,
            "rationale": self.rationale,
        }


def classify_arrival(
    *,
    now_ms: float,
    compute_ms: float,
    budget_ms: float,
    dup_budget_ms: float,
    task_cost_ms: float | None = None,
    leader_start_ms: float = 0.0,
    write_remaining_ms: float = 0.0,
    cache_committed_at_ms: float | None = None,
) -> Decision:
    """对一个决策时刻做策略分类。时间单位全部为毫秒（虚拟或实测均可）。

    ``now_ms`` 是决策时刻的绝对时间轴坐标；``leader_start_ms`` 是该键
    leader 的启动坐标。``budget_ms`` 是从 ``now_ms`` 起剩余的可用预算。
    """
    cost = compute_ms if task_cost_ms is None else task_cost_ms

    # 1) 已落盘 → 命中。
    if cache_committed_at_ms is not None and now_ms >= cache_committed_at_ms:
        return Decision(
            region=Region.HIT,
            wait_latency_ms=0.0,
            duplicate_latency_ms=None,
            wait_meets_budget=True,
            duplicate_allowed_by_scale=False,
            duplicate_meets_budget=False,
            dominant_phase="hit",
            rationale="键已提交到磁盘，缓存命中，无需执行也不占提交窗口",
        )

    compute_ready_at = leader_start_ms + compute_ms
    remaining_compute = max(0.0, compute_ready_at - now_ms)
    wait_latency = remaining_compute + max(0.0, write_remaining_ms)
    wait_ok = wait_latency <= budget_ms + 1e-9

    dup_allowed = cost <= dup_budget_ms + 1e-9
    # 重复者从现在起独立跑 cost；它在计算完成即可交付（写入可异步）。
    dup_latency = float(cost)
    dup_ok = dup_allowed and cost <= budget_ms + 1e-9

    disk_bound = write_remaining_ms > remaining_compute
    dominant = "disk" if disk_bound and write_remaining_ms > 0 else (
        "compute" if remaining_compute > 0 else "none"
    )

    if wait_ok:
        phase_note = "等待主要剩磁盘提交" if dominant == "disk" else "等待主要剩计算"
        return Decision(
            region=Region.COALESCE_WAIT,
            wait_latency_ms=wait_latency,
            duplicate_latency_ms=dup_latency,
            wait_meets_budget=True,
            duplicate_allowed_by_scale=dup_allowed,
            duplicate_meets_budget=dup_ok,
            dominant_phase=dominant,
            rationale=(
                f"剩余等待 {wait_latency:.0f}ms <= 预算 {budget_ms:.0f}ms"
                f"（{phase_note}）；归并只产生一份计算/一次写入，优先等待"
            ),
        )

    # 等待赶不上预算。
    if dup_ok:
        return Decision(
            region=Region.CANCEL_SMALL_DUP,
            wait_latency_ms=wait_latency,
            duplicate_latency_ms=dup_latency,
            wait_meets_budget=False,
            duplicate_allowed_by_scale=True,
            duplicate_meets_budget=True,
            dominant_phase=dominant,
            rationale=(
                f"归并还需 {wait_latency:.0f}ms 超过预算 {budget_ms:.0f}ms；"
                f"任务成本 {cost:.0f}ms <= 重复上限 {dup_budget_ms:.0f}ms 且"
                f"能在预算内完成，取消等待并允许一次小规模重复"
            ),
        )

    reasons = []
    if not dup_allowed:
        reasons.append(f"任务成本 {cost:.0f}ms 超过小规模重复上限 {dup_budget_ms:.0f}ms")
    if not (cost <= budget_ms + 1e-9):
        reasons.append(f"重复计算 {cost:.0f}ms 也超过剩余预算 {budget_ms:.0f}ms")
    if wait_latency > budget_ms:
        reasons.append(f"归并等待 {wait_latency:.0f}ms 超过预算")
    return Decision(
        region=Region.DEADLINE_INFEASIBLE,
        wait_latency_ms=wait_latency,
        duplicate_latency_ms=dup_latency if dup_allowed else None,
        wait_meets_budget=False,
        duplicate_allowed_by_scale=dup_allowed,
        duplicate_meets_budget=dup_ok,
        dominant_phase=dominant,
        rationale="；".join(reasons) + "：不应复制大计算，低优先级来源应继续归并",
    )


class WindowAdvisor:
    """绑定一组脚本参数的判定器，供场景/演示复用。"""

    def __init__(self, params: WindowParams | None = None) -> None:
        self.params = params or WindowParams()

    def classify(self, **kwargs: Any) -> Decision:
        return classify_arrival(**kwargs)

    def sweep(
        self,
        *,
        compute_ms: float,
        budget_ms: float,
        dup_budget_ms: float,
        start_ms: float = 0.0,
        end_ms: float | None = None,
        step_ms: float = 10.0,
        **kwargs: Any,
    ) -> list[tuple[float, Decision]]:
        """沿时间轴扫描决策时刻，返回 ``(t, Decision)`` 序列。"""
        if end_ms is None:
            end_ms = compute_ms
        rows: list[tuple[float, Decision]] = []
        t = start_ms
        while t <= end_ms + 1e-9:
            d = classify_arrival(
                now_ms=t,
                compute_ms=compute_ms,
                budget_ms=budget_ms,
                dup_budget_ms=dup_budget_ms,
                **kwargs,
            )
            rows.append((round(t, 3), d))
            t += step_ms
        return rows


def sweep_regions(
    *,
    compute_ms: float,
    budget_ms: float,
    dup_budget_ms: float,
    start_ms: float = 0.0,
    end_ms: float | None = None,
    step_ms: float = 10.0,
    **kwargs: Any,
) -> list[tuple[float, Decision]]:
    """模块级便捷函数，等价于 ``WindowAdvisor().sweep(...)``。"""
    return WindowAdvisor().sweep(
        compute_ms=compute_ms,
        budget_ms=budget_ms,
        dup_budget_ms=dup_budget_ms,
        start_ms=start_ms,
        end_ms=end_ms,
        step_ms=step_ms,
        **kwargs,
    )


def compress_intervals(rows: list[tuple[float, Decision]]) -> list[tuple[float, float, Region]]:
    """把扫描结果压缩成连续的 ``(起, 止, 区域)`` 区间。"""
    intervals: list[tuple[float, float, Region]] = []
    for t, d in rows:
        if intervals and intervals[-1][2] is d.region:
            intervals[-1] = (intervals[-1][0], t, d.region)
        else:
            intervals.append((t, t, d.region))
    # 让止点包含步长语义：区间右端点补一个 step。
    return intervals
