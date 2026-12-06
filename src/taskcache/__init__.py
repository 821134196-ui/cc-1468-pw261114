"""Shared result cache for a local task executor.

模块组成::

    keys       键归一化（规范编码 + SHA-256 摘要）
    disk       磁盘对象存储、暂存区与原子提交、可注入的磁盘延迟
    scheduler  带优先级与提交窗口上限的写入调度器
    coalesce   正在计算的请求归并（singleflight）与缓存门面
    policy     等待归并 vs 小规模重复计算的时间窗判定模型
    scenario   缓存命中 / 取消等待 / 磁盘变慢叠加的脚本化场景

只依赖 Python 标准库。
"""

from .errors import (
    CacheError,
    CacheWaitCancelled,
    SchedulerError,
    WriteWaitCancelled,
    WriteWaitTimeout,
    KeyNormalizationError,
    TaskCancelled,
)
from .keys import TaskKey, canonical_bytes, normalize_key_digest
from .disk import CacheEntry, DelayedDisk, DiskLayer, LocalDisk, ObjectStore, StagingArea
from .scheduler import Priority, WriteScheduler, WriteTicket
from .coalesce import (
    CacheOutcome,
    CacheStatus,
    SharedResultCache,
    TaskRequest,
    TaskResult,
    CallableExecutor,
    TaskExecutor,
    EventLog,
)
from .policy import (
    Decision,
    Region,
    WindowAdvisor,
    WindowParams,
    classify_arrival,
    sweep_regions,
)
from .scenario import ScenarioReport, run_stacked_scenario

__version__ = "0.1.0"

__all__ = [
    # errors
    "CacheError",
    "CacheWaitCancelled",
    "SchedulerError",
    "WriteWaitCancelled",
    "WriteWaitTimeout",
    "KeyNormalizationError",
    "TaskCancelled",
    # keys
    "TaskKey",
    "canonical_bytes",
    "normalize_key_digest",
    # disk
    "CacheEntry",
    "DelayedDisk",
    "DiskLayer",
    "LocalDisk",
    "ObjectStore",
    "StagingArea",
    # scheduler
    "Priority",
    "WriteScheduler",
    "WriteTicket",
    # coalesce
    "CacheOutcome",
    "CacheStatus",
    "SharedResultCache",
    "TaskRequest",
    "TaskResult",
    "CallableExecutor",
    "TaskExecutor",
    "EventLog",
    # policy
    "Decision",
    "Region",
    "WindowAdvisor",
    "WindowParams",
    "classify_arrival",
    "sweep_regions",
    # scenario
    "ScenarioReport",
    "run_stacked_scenario",
]
