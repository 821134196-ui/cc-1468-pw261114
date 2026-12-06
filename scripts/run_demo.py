#!/usr/bin/env python3
"""运行“缓存命中 × 取消等待 × 磁盘变慢”叠加场景并打印完整报告。

用法::

    python3 scripts/run_demo.py            # 结果目录用临时目录
    python3 scripts/run_demo.py --root ./.demo-cache

报告包含：演员结果、事件时间线、策略判定点、时段分区扫描、不变量检查。
"""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))

from taskcache.scenario import run_stacked_scenario  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="运行共享缓存叠加场景演示")
    parser.add_argument("--root", default=None, help="缓存根目录（默认临时目录）")
    args = parser.parse_args()

    root = args.root or tempfile.mkdtemp(prefix="taskcache-demo-", dir="/tmp")
    Path(root).mkdir(parents=True, exist_ok=True)
    print(f"缓存根目录: {root}\n")

    report = run_stacked_scenario(root=root)
    print(report.to_text())

    print("\n结论速览：")
    print("  • 缓存命中时段（键已提交后）：零执行、零窗口占用，永远最优。")
    print("  • 等待归并适合：leader 已进入计算尾段（剩余 R ≤ 等待预算）、")
    print("    任务昂贵（重复受规模上限禁止）、或慢盘导致写入窗口拥塞时——")
    print("    归并把 N 次计算/N 次写入压成 1 次，并由优先级配额保护高优先级提交。")
    print("  • 小规模重复适合：任务成本低于重复上限（本例 80ms ≤ 150ms）、")
    print("    归并等待被取消且剩余预算内可独立完成；典型于磁盘绑定等待超时、")
    print("    交互来源的紧截止期。大任务（K_BIG=600ms）在任何时段都不应复制。")

    return 0 if report.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
