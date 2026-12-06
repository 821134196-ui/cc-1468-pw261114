"""WriteScheduler 测试：窗口上限、LOW 配额保护、严格优先级、取消/超时。"""

import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))

from taskcache.errors import WriteWaitCancelled, WriteWaitTimeout
from taskcache.scheduler import Priority, WriteScheduler


class TestWindowAndCap(unittest.TestCase):
    def test_window_hard_limit(self):
        sched = WriteScheduler(max_window=2, reserve=0, low_cap=2)
        t1 = sched.acquire(Priority.NORMAL, key="k1")
        t2 = sched.acquire(Priority.NORMAL, key="k2")
        self.assertEqual(sched.snapshot()["active"], 2)
        # 第三个名额申请必须阻塞
        got = threading.Event()
        ticket_holder = {}

        def waiter():
            ticket_holder["t3"] = sched.acquire(Priority.NORMAL, key="k3", timeout=2.0)
            got.set()

        th = threading.Thread(target=waiter)
        th.start()
        time.sleep(0.08)
        self.assertFalse(got.is_set())
        self.assertEqual(sched.snapshot()["queued"]["NORMAL"], 1)
        sched.release(t1)
        self.assertTrue(got.wait(timeout=2.0))
        th.join(timeout=2.0)
        self.assertEqual(sched.snapshot()["active"], 2)
        sched.release(t2)
        sched.release(ticket_holder["t3"])
        self.assertTrue(sched.wait_until_idle(timeout=2.0))

    def test_low_cap_leaves_reserved_slot_for_high(self):
        # W=3, reserve=1 → low_cap=2：两个 LOW 占满 LOW 配额后，
        # HIGH 仍能立刻拿到第 3 个（保留）名额。
        sched = WriteScheduler(max_window=3, reserve=1)
        self.assertEqual(sched.low_cap, 2)
        l1 = sched.acquire(Priority.LOW, key="l1")
        l2 = sched.acquire(Priority.LOW, key="l2")
        self.assertEqual(sched.snapshot()["active_low"], 2)

        low3_got = threading.Event()

        def low3():
            try:
                t = sched.acquire(Priority.LOW, key="l3", timeout=2.0)
                low3_got.set()
                sched.release(t)
            except WriteWaitTimeout:
                pass

        th_low3 = threading.Thread(target=low3)
        th_low3.start()
        time.sleep(0.08)
        self.assertFalse(low3_got.is_set())  # LOW 被配额挡住

        # HIGH 立即进入保留名额
        h = sched.acquire(Priority.HIGH, key="h1", timeout=1.0)
        snap = sched.snapshot()
        self.assertEqual(snap["active"], 3)
        self.assertEqual(snap["active_low"], 2)
        sched.release(h)

        # HIGH 释放后并未增加 LOW 配额；释放一个 LOW 后 l3 才能进
        time.sleep(0.05)
        self.assertFalse(low3_got.is_set())
        sched.release(l1)
        self.assertTrue(low3_got.wait(timeout=2.0))
        th_low3.join(timeout=2.0)
        sched.release(l2)
        self.assertTrue(sched.wait_until_idle(timeout=2.0))

    def test_low_cannot_exceed_cap_under_contention(self):
        # 压力测试：8 个 LOW 线程抢 W=4/low_cap=3 的窗口，
        # 任意时刻 active_low <= 3、active <= 4。
        sched = WriteScheduler(max_window=4, reserve=1, poll_interval=0.005)
        violations = []
        stop = threading.Event()
        lock = threading.Lock()

        def monitor():
            while not stop.is_set():
                snap = sched.snapshot()
                if snap["active_low"] > 3 or snap["active"] > 4:
                    with lock:
                        violations.append(snap)
                time.sleep(0.002)

        mon = threading.Thread(target=monitor, daemon=True)
        mon.start()
        errors = []

        def worker(i):
            try:
                t = sched.acquire(Priority.LOW, key=f"k{i}")
                time.sleep(0.02)  # 模拟慢盘持有名额
                sched.release(t)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5.0)
        stop.set()
        mon.join(timeout=2.0)
        self.assertEqual(errors, [])
        self.assertEqual(violations, [])
        self.assertTrue(sched.wait_until_idle(timeout=2.0))


class TestPriorityOrdering(unittest.TestCase):
    def test_high_jumps_queued_low_and_normal(self):
        sched = WriteScheduler(max_window=2, reserve=1, poll_interval=0.005)
        low_hold = sched.acquire(Priority.LOW, key="low-hold")
        normal_hold = sched.acquire(Priority.NORMAL, key="normal-hold")
        # 窗口已满：low-hold 占 LOW 配额 1/1，normal-hold 占第 2 槽

        granted = {}
        grant_order = []
        order_lock = threading.Lock()

        def acquire(name, prio):
            t = sched.acquire(prio, key=name, timeout=5.0)
            with order_lock:
                grant_order.append(name)
                granted[name] = t

        threads = {
            "queued-low": threading.Thread(
                target=acquire, args=("queued-low", Priority.LOW)),
            "queued-high": threading.Thread(
                target=acquire, args=("queued-high", Priority.HIGH)),
            "queued-normal": threading.Thread(
                target=acquire, args=("queued-normal", Priority.NORMAL)),
        }
        for th in threads.values():
            th.start()
        time.sleep(0.1)
        self.assertEqual(sched.snapshot()["queued_total"], 3)

        # 第一次释放一个槽位：HIGH 必须先于 NORMAL/LOW 被授予
        sched.release(normal_hold)
        threads["queued-high"].join(timeout=2.0)
        self.assertFalse(threads["queued-high"].is_alive())
        self.assertEqual(grant_order, ["queued-high"])
        time.sleep(0.05)
        self.assertNotIn("queued-normal", granted)
        self.assertNotIn("queued-low", granted)

        # 第二次释放 LOW 持有槽：NORMAL 严格优先于 LOW
        sched.release(low_hold)
        threads["queued-normal"].join(timeout=2.0)
        self.assertFalse(threads["queued-normal"].is_alive())
        self.assertEqual(grant_order, ["queued-high", "queued-normal"])
        time.sleep(0.05)
        self.assertNotIn("queued-low", granted)

        # 释放 HIGH 名额后，LOW 才获得最后一个槽
        sched.release(granted["queued-high"])
        threads["queued-low"].join(timeout=2.0)
        self.assertFalse(threads["queued-low"].is_alive())
        self.assertEqual(
            grant_order, ["queued-high", "queued-normal", "queued-low"]
        )

        sched.release(granted["queued-normal"])
        sched.release(granted["queued-low"])
        self.assertTrue(sched.wait_until_idle(timeout=2.0))

    def test_aging_promotes_old_low(self):
        sched = WriteScheduler(
            max_window=1, reserve=0, low_cap=1,
            aging_delay=0.05, poll_interval=0.005,
        )
        hold = sched.acquire(Priority.NORMAL, key="hold")

        low_box: dict = {}
        normal_box: dict = {}

        def low_worker():
            low_box["t"] = sched.acquire(Priority.LOW, key="old-low", timeout=3.0)

        def normal_worker():
            normal_box["t"] = sched.acquire(Priority.NORMAL, key="new-normal", timeout=3.0)

        th_low = threading.Thread(target=low_worker)
        th_low.start()
        time.sleep(0.08)  # 让 LOW 等待超过 aging_delay
        th_normal = threading.Thread(target=normal_worker)
        th_normal.start()
        time.sleep(0.05)
        sched.release(hold)

        # 老化的 LOW 提升到 NORMAL 秩，且入队更早 → 先于新 NORMAL 授予
        th_low.join(timeout=2.0)
        self.assertFalse(th_low.is_alive())
        self.assertTrue(low_box["t"].aged)
        self.assertNotIn("t", normal_box)  # 唯一槽被老化 LOW 持有

        sched.release(low_box["t"])
        th_normal.join(timeout=2.0)
        self.assertFalse(th_normal.is_alive())
        sched.release(normal_box["t"])
        self.assertTrue(sched.wait_until_idle(timeout=2.0))


class TestCancelAndTimeout(unittest.TestCase):
    def test_cancel_queued_waiter(self):
        sched = WriteScheduler(max_window=1, reserve=0, low_cap=1, poll_interval=0.005)
        hold = sched.acquire(Priority.HIGH, key="hold")
        cancel = threading.Event()
        outcome = {}

        def worker():
            try:
                sched.acquire(Priority.NORMAL, key="waiting", cancel_event=cancel, timeout=5)
            except WriteWaitCancelled:
                outcome["cancelled"] = True

        th = threading.Thread(target=worker)
        th.start()
        time.sleep(0.08)
        cancel.set()
        th.join(timeout=2.0)
        self.assertFalse(th.is_alive())
        self.assertTrue(outcome.get("cancelled"))
        self.assertEqual(sched.snapshot()["queued_total"], 0)
        sched.release(hold)
        self.assertTrue(sched.wait_until_idle(timeout=2.0))

    def test_wait_timeout(self):
        sched = WriteScheduler(max_window=1, reserve=0, low_cap=1, poll_interval=0.005)
        hold = sched.acquire(Priority.HIGH, key="hold")
        with self.assertRaises(WriteWaitTimeout):
            sched.acquire(Priority.NORMAL, key="waiting", timeout=0.05)
        self.assertEqual(sched.snapshot()["queued_total"], 0)
        sched.release(hold)

    def test_context_manager_releases_on_error(self):
        sched = WriteScheduler(max_window=1, reserve=0, low_cap=1)
        with self.assertRaises(RuntimeError):
            with sched.slot(Priority.LOW, key="k") as ticket:
                self.assertIsNotNone(ticket.granted_at)
                raise RuntimeError("boom")
        self.assertTrue(sched.wait_until_idle(timeout=2.0))

    def test_invalid_config(self):
        with self.assertRaises(Exception):
            WriteScheduler(max_window=0)
        with self.assertRaises(Exception):
            WriteScheduler(max_window=2, reserve=2)
        with self.assertRaises(Exception):
            WriteScheduler(max_window=2, reserve=1, low_cap=2)  # 吃掉保留名额


if __name__ == "__main__":
    unittest.main(verbosity=2)
