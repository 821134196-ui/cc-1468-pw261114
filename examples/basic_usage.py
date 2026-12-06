#!/usr/bin/env python3
"""最小用法示例：两个来源对同一输入共享缓存计算。

运行::

    PYTHONPATH=src python3 examples/basic_usage.py

示例演示：
1. 键归一：dict 键序不同也得到同一个键；
2. 首次提交未命中 → 执行一次并经暂存区原子写入；
3. 第二个来源并发提交相同输入 → 归并等待，不重复执行；
4. 之后的提交 → 磁盘命中，完全不执行；
5. 低优先级来源不会占满提交窗口（调度器配额保证）。
"""

from __future__ import annotations

import os
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))

from taskcache import (  # noqa: E402
    CallableExecutor,
    Priority,
    SharedResultCache,
    TaskKey,
    TaskRequest,
    WriteScheduler,
    ObjectStore,
)


def main() -> None:
    tmp = Path(tempfile.mkdtemp(prefix="taskcache-example-"))
    store = ObjectStore(tmp)
    scheduler = WriteScheduler(max_window=4, reserve=1)  # LOW 最多占 3/4 窗口
    calls = {"render": 0}
    calls_lock = threading.Lock()

    def render(req: TaskRequest) -> bytes:
        payload = req.key.input
        with calls_lock:
            calls["render"] += 1
        # 模拟本地任务执行（真实场景可在这里调用子进程/本地执行器）
        time.sleep(0.1)
        return f"rendered:{payload['scene']}:{payload['size']}".encode()

    cache = SharedResultCache(
        store, scheduler=scheduler, executor=CallableExecutor(render)
    )

    key_a = TaskKey(
        executor="scene-renderer",
        executor_version="3",
        input={"scene": "forest", "size": [1920, 1080], "opts": {"aa": True}},
    )
    # 同一个逻辑输入，只是字典键顺序/选项顺序不同 → 同一缓存键
    key_b = TaskKey(
        executor="scene-renderer",
        executor_version="3",
        input={"opts": {"aa": True}, "size": [1920, 1080], "scene": "forest"},
    )
    print("key_a =", key_a.digest()[:16])
    print("key_b =", key_b.digest()[:16], "→ 归一后相同:", key_a.digest() == key_b.digest())

    results = {}

    def submit(name: str, key: TaskKey, priority: Priority, delay: float = 0.0):
        time.sleep(delay)
        req = TaskRequest(key=key, source=name, priority=priority)
        results[name] = cache.get(req)

    threads = [
        threading.Thread(target=submit, args=("foreground", key_a, Priority.HIGH, 0.0)),
        threading.Thread(target=submit, args=("background", key_b, Priority.LOW, 0.02)),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    for name, out in results.items():
        print(f"  {name:<12} status={out.status.value:<10} "
              f"durable={out.durable} payload={out.payload.decode()} "
              f"elapsed={out.elapsed_ms:.1f}ms")

    # 第三次：磁盘命中
    hit = cache.get(TaskRequest(key=key_b, source="later", priority=Priority.NORMAL))
    print(f"  {'later':<12} status={hit.status.value:<10} payload={hit.payload.decode()}")
    print(f"render 实际执行次数 = {calls['render']}（预期 1：归并共享 + 后续命中）")
    print(f"缓存目录 = {tmp}")


if __name__ == "__main__":
    main()
