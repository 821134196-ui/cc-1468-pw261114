"""叠加场景集成测试：直接运行 taskcache.scenario 的完整脚本并断言不变量。"""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))

from taskcache.scenario import run_stacked_scenario


class TestStackedScenario(unittest.TestCase):
    def test_stacked_case_all_invariants_hold(self):
        with tempfile.TemporaryDirectory(prefix="taskcache-test-scenario-") as tmp:
            report = run_stacked_scenario(root=tmp)
        if not report.ok:
            self.fail(
                "叠加场景存在失败的不变量:\n"
                + report.checks_text()
                + "\n\n时间线:\n"
                + report.timeline_text
            )
        # 关键叙事的额外断言（checks 里已有布尔位，这里给出可读性更强的定位）
        self.assertIn("K_BIG", report.grant_order)
        self.assertLess(
            report.grant_order.index("K_BIG"),
            report.grant_order.index("K_B"),
            "HIGH 的 K_BIG 必须在排队的 LOW K_B 之前获得窗口名额",
        )
        self.assertGreater(report.disk_max_hold_ms, 200.0, "慢盘应明显拉长窗口持有时间")
        self.assertEqual(report.counters["hit"], 6)
        self.assertEqual(report.counters["wait_cancelled"], 2)
        self.assertEqual(report.counters["duplicate"], 1)
        self.assertEqual(report.counters["write_failed"], 0)

        # 策略表中必须出现三种关键区域
        regions = {d["decision"]["region"] for d in report.decisions}
        self.assertIn("cache-hit", regions)
        self.assertIn("wait-coalesce", regions)
        self.assertIn("cancel-small-duplicate", regions)
        self.assertIn("deadline-infeasible", regions)

    def test_scenario_is_reproducible_in_checks(self):
        # 再跑一次（独立目录），所有不变量仍应成立——防止时序偶发。
        with tempfile.TemporaryDirectory(prefix="taskcache-test-scenario2-") as tmp:
            report = run_stacked_scenario(root=tmp)
        failed = [name for name, ok in report.checks.items() if not ok]
        self.assertEqual(failed, [], msg=report.checks_text())


if __name__ == "__main__":
    unittest.main(verbosity=2)
