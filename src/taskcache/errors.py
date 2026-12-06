"""异常类型。"""

from __future__ import annotations


class CacheError(Exception):
    """缓存子系统的基础异常。"""


class KeyNormalizationError(CacheError):
    """输入包含无法规范化的类型，或数值不可序列化（如 NaN/Inf）。"""


class CacheWaitCancelled(CacheError):
    """某个等待归并结果的调用方取消了等待。

    注意：等待方取消只摘除自己，不会取消正在计算的 leader，
    也不会影响其它等待方。
    """


class WriteWaitCancelled(CacheError):
    """写入方在提交窗口队列中等待时被取消。"""


class WriteWaitTimeout(CacheError):
    """写入方等待提交窗口名额超时。"""


class SchedulerError(CacheError):
    """调度器配置或状态非法。"""


class TaskCancelled(CacheError):
    """任务执行期间收到协作式取消信号。"""
