"""策略时间窗模型的精确边界测试。"""

import os
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))

from taskcache.policy import (
    Region,
    WindowParams,
    classify_arrival,
    compress_intervals,
    sweep_regions,
)


class TestClassify(unittest.TestCase):
    def test_hit_when_committed(self):
        d = classify_arrival(
            now_ms=1150, compute_ms=600, budget_ms=100, dup_budget_ms=150,
            cache_committed_at_ms=1120,
        )
        self.assertIs(d.region, Region.HIT)
        self.assertEqual(d.wait_latency_ms, 0.0)

    def test_coalesce_at_exact_boundary(self):
        # t=250, C=600, leader@0 → 剩余 350，预算 350：恰好可行
        d = classify_arrival(
            now_ms=250, compute_ms=600, budget_ms=350, dup_budget_ms=150,
            task_cost_ms=600,
        )
        self.assertIs(d.region, Region.COALESCE_WAIT)
        self.assertTrue(d.wait_meets_budget)

    def test_early_arrival_big_task_infeasible_no_dup(self):
        d = classify_arrival(
            now_ms=240, compute_ms=600, budget_ms=350, dup_budget_ms=150,
            task_cost_ms=600,
        )
        self.assertIs(d.region, Region.DEADLINE_INFEASIBLE)
        self.assertFalse(d.duplicate_allowed_by_scale)
        self.assertFalse(d.duplicate_meets_budget)

    def test_disk_bound_wait_triggers_small_dup(self):
        # S1 场景判定点：计算已完成，剩余 380ms 磁盘等待，预算 120；
        # 小任务 80ms 同时满足规模上限 150 与预算 120。
        d = classify_arrival(
            now_ms=410, compute_ms=80, leader_start_ms=190,
            budget_ms=120, dup_budget_ms=150, task_cost_ms=80,
            write_remaining_ms=380,
        )
        self.assertIs(d.region, Region.CANCEL_SMALL_DUP)
        self.assertEqual(d.wait_latency_ms, 380.0)
        self.assertEqual(d.duplicate_latency_ms, 80.0)
        self.assertEqual(d.dominant_phase, "disk")

    def test_small_task_but_budget_too_tight_for_dup(self):
        d = classify_arrival(
            now_ms=210, compute_ms=80, leader_start_ms=190,
            budget_ms=40, dup_budget_ms=150, task_cost_ms=80,
        )
        # 归并剩余 60 > 40；重复 80 > 40 → 两条路都不满足
        self.assertIs(d.region, Region.DEADLINE_INFEASIBLE)
        self.assertTrue(d.duplicate_allowed_by_scale)
        self.assertFalse(d.duplicate_meets_budget)

    def test_patient_waiter_always_coalesces(self):
        d = classify_arrival(
            now_ms=220, compute_ms=80, leader_start_ms=190,
            budget_ms=200, dup_budget_ms=150, task_cost_ms=80,
        )
        self.assertIs(d.region, Region.COALESCE_WAIT)
        self.assertEqual(d.wait_latency_ms, 50.0)


class TestSweepIntervals(unittest.TestCase):
    def test_big_key_interval_map(self):
        rows = sweep_regions(
            compute_ms=600, budget_ms=350, dup_budget_ms=150,
            start_ms=0, end_ms=1200, step_ms=10,
            cache_committed_at_ms=1120,
        )
        intervals = compress_intervals(rows)
        regions = [r for _, _, r in intervals]
        self.assertIn(Region.DEADLINE_INFEASIBLE, regions)
        self.assertIn(Region.COALESCE_WAIT, regions)
        self.assertIn(Region.HIT, regions)
        # 第一个区间从 0 开始
        self.assertEqual(intervals[0][0], 0.0)
        # 最后一个区间是命中
        self.assertIs(intervals[-1][2], Region.HIT)

    def test_params_match_scenario_script(self):
        p = WindowParams()
        self.assertEqual((p.window, p.low_cap), (2, 1))
        self.assertLess(p.low_cap, p.window)  # 低优先级不可能占完窗口


if __name__ == "__main__":
    unittest.main(verbosity=2)
