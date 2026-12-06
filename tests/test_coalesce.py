"""SharedResultCache 归并、命中、取消与重复计算测试（真实线程 + 闸门执行器）。"""

import os
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))

from taskcache.coalesce import (
    CacheOutcome,
    CacheStatus,
    CallableExecutor,
    SharedResultCache,
    TaskRequest,
    TaskResult,
)
from taskcache.disk import ObjectStore
from taskcache.errors import CacheWaitCancelled, TaskCancelled
from taskcache.keys import TaskKey
from taskcache.scheduler import Priority, WriteScheduler


class GateExecutor:
    """进入 execute 后点亮 started 并阻塞在 release 闸门上，便于确定性编排。"""

    def __init__(self, payload: bytes = b"gate-result", *, fail: bool = False,
                 cancel_raises: bool = True) -> None:
        self.payload = payload
        self.fail = fail
        self.cancel_raises = cancel_raises
        self.started = threading.Event()
        self.release = threading.Event()
        self.count = 0
        self._lock = threading.Lock()

    def execute(self, request: TaskRequest) -> TaskResult:
        with self._lock:
            self.count += 1
        self.started.set()
        while not self.release.wait(timeout=0.01):
            if request.cancel_event.is_set() and self.cancel_raises:
                raise TaskCancelled("gate executor cancelled")
        if self.fail:
            raise RuntimeError("gate executor forced failure")
        return TaskResult(payload=self.payload)


def make_cache(root: Path, executor, *, window: int = 4, **kw):
    store = ObjectStore(root)
    scheduler = WriteScheduler(max_window=window, poll_interval=0.005)
    return SharedResultCache(store, scheduler=scheduler, executor=executor, **kw)


def key(kind: str = "k") -> TaskKey:
    return TaskKey(executor="unit", executor_version="1", input={"kind": kind})


def run_in_thread(fn, *args, **kwargs):
    box: dict = {}

    def target():
        try:
            box["value"] = fn(*args, **kwargs)
        except BaseException as exc:  # noqa: BLE001
            box["error"] = exc

    th = threading.Thread(target=target, daemon=True)
    th.start()
    return th, box


class TestHitAndCoalesce(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_disk_hit_does_not_execute(self):
        ex = GateExecutor()
        cache = make_cache(self.root, ex)
        k = key("warm")
        cache.store.write_through(k.digest(), b"already-there")
        out = cache.get(TaskRequest(key=k, source="s"))
        self.assertIs(out.status, CacheStatus.HIT)
        self.assertEqual(out.payload, b"already-there")
        self.assertEqual(ex.count, 0)
        self.assertEqual(cache.stats()["hit"], 1)

    def test_eight_concurrent_sources_compute_once(self):
        ex = GateExecutor(payload=b"shared")
        cache = make_cache(self.root, ex)
        k = key("hot")
        n = 8
        barrier = threading.Barrier(n)
        outcomes: list[CacheOutcome] = []
        errors: list[BaseException] = []
        olock = threading.Lock()

        def worker(i):
            barrier.wait(timeout=3)
            try:
                out = cache.get(TaskRequest(key=k, source=f"src{i}", priority=Priority.NORMAL))
                with olock:
                    outcomes.append(out)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
        for t in threads:
            t.start()
        self.assertTrue(ex.started.wait(timeout=3))
        # 等所有等待方挂到同一个 Inflight 上（leader 不计 waiters）
        deadline = time.monotonic() + 3
        while cache.inflight_waiters(k.digest()) < n - 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(cache.inflight_waiters(k.digest()), n - 1)
        ex.release.set()
        for t in threads:
            t.join(timeout=5)
            self.assertFalse(t.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(len(outcomes), n)
        statuses = [o.status for o in outcomes]
        self.assertEqual(statuses.count(CacheStatus.COMPUTED), 1)
        self.assertEqual(statuses.count(CacheStatus.COALESCED), n - 1)
        self.assertEqual(ex.count, 1)
        self.assertTrue(all(o.payload == b"shared" for o in outcomes))
        # 归并项已摘除，磁盘已有结果 → 再来一次是命中
        out = cache.get(TaskRequest(key=k, source="late"))
        self.assertIs(out.status, CacheStatus.HIT)
        self.assertEqual(ex.count, 1)

    def test_waiter_cancel_leaves_leader_and_other_waiters(self):
        ex = GateExecutor(payload=b"keep-going")
        cache = make_cache(self.root, ex)
        k = key("cancel")

        leader_th, leader_box = run_in_thread(
            cache.get, TaskRequest(key=k, source="leader", priority=Priority.HIGH)
        )
        self.assertTrue(ex.started.wait(timeout=3))

        wcancel = threading.Event()
        waiter_req = TaskRequest(key=k, source="flaky-waiter", cancel_event=wcancel)
        w_th, w_box = run_in_thread(cache.get, waiter_req)
        deadline = time.monotonic() + 3
        while cache.inflight_waiters(k.digest()) < 1 and time.monotonic() < deadline:
            time.sleep(0.01)

        wcancel.set()
        w_th.join(timeout=3)
        self.assertFalse(w_th.is_alive())
        self.assertIsInstance(w_box.get("error"), CacheWaitCancelled)
        self.assertEqual(getattr(w_box["error"], "reason", None), "cancel")

        # leader 仍在计算，且只执行了一次
        self.assertTrue(leader_th.is_alive())
        self.assertEqual(ex.count, 1)

        # 另一个耐心等待方仍能拿到共享结果
        patient_req = TaskRequest(key=k, source="patient", wait_timeout=3.0)
        p_th, p_box = run_in_thread(cache.get, patient_req)
        time.sleep(0.05)
        ex.release.set()
        leader_th.join(timeout=5)
        p_th.join(timeout=5)
        self.assertFalse(leader_th.is_alive())
        self.assertFalse(p_th.is_alive())
        self.assertNotIn("error", leader_box)
        self.assertNotIn("error", p_box)
        self.assertIs(leader_box["value"].status, CacheStatus.COMPUTED)
        self.assertIs(p_box["value"].status, CacheStatus.COALESCED)
        self.assertEqual(p_box["value"].payload, b"keep-going")
        self.assertEqual(ex.count, 1)

        # leader 完成后结果落盘，取消过的来源稍后重试即命中
        again = cache.get(TaskRequest(key=k, source="retry"))
        self.assertIs(again.status, CacheStatus.HIT)

    def test_wait_timeout_raises_with_reason(self):
        ex = GateExecutor()
        cache = make_cache(self.root, ex)
        k = key("timeout")
        leader_th, _ = run_in_thread(cache.get, TaskRequest(key=k, source="l"))
        self.assertTrue(ex.started.wait(timeout=3))
        req = TaskRequest(key=k, source="impatient", wait_timeout=0.05)
        t0 = time.monotonic()
        with self.assertRaises(CacheWaitCancelled) as cm:
            cache.get(req)
        self.assertEqual(getattr(cm.exception, "reason", None), "timeout")
        self.assertLess(time.monotonic() - t0, 1.0)
        ex.release.set()
        leader_th.join(timeout=5)

    def test_leader_failure_propagates_to_waiters(self):
        ex = GateExecutor(fail=True)
        cache = make_cache(self.root, ex)
        k = key("fail")
        leader_th, leader_box = run_in_thread(
            cache.get, TaskRequest(key=k, source="leader")
        )
        self.assertTrue(ex.started.wait(timeout=3))
        w_th, w_box = run_in_thread(
            cache.get, TaskRequest(key=k, source="waiter", wait_timeout=3.0)
        )
        deadline = time.monotonic() + 3
        while cache.inflight_waiters(k.digest()) < 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        ex.release.set()
        leader_th.join(timeout=5)
        w_th.join(timeout=5)
        self.assertIsInstance(leader_box.get("error"), RuntimeError)
        self.assertIsInstance(w_box.get("error"), RuntimeError)
        # 失败后归并项清理，新请求可以重新当 leader
        ex.fail = False
        ex.payload = b"recovered"
        out = cache.get(TaskRequest(key=k, source="retry"))
        self.assertIs(out.status, CacheStatus.COMPUTED)
        self.assertEqual(out.payload, b"recovered")


class TestDuplicateAndDurable(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_run_duplicate_executes_and_writes(self):
        ex = CallableExecutor(lambda req: b"dup")
        cache = make_cache(self.root, ex)
        k = key("dup")
        out = cache.run_duplicate(TaskRequest(key=k, source="policy"))
        self.assertIs(out.status, CacheStatus.DUPLICATE)
        self.assertTrue(out.durable)
        self.assertEqual(ex.execution_count, 1)
        hit = cache.get(TaskRequest(key=k, source="next"))
        self.assertIs(hit.status, CacheStatus.HIT)

    def test_duplicate_runs_alongside_inflight_and_both_commit(self):
        # 闸门只阻塞第一次（leader）执行；策略发起的重复计算是第二次调用，
        # 必须立即返回，否则“等闸门打开才能重复、而闸门要等重复返回”会自死锁。
        class LeaderOnlyGate:
            def __init__(self):
                self.started = threading.Event()
                self.release = threading.Event()
                self.count = 0
                self._lock = threading.Lock()

            def execute(self, request: TaskRequest) -> TaskResult:
                with self._lock:
                    self.count += 1
                    is_leader = self.count == 1
                if is_leader:
                    self.started.set()
                    self.release.wait(timeout=5.0)
                return TaskResult(payload=b"same")

        ex = LeaderOnlyGate()
        cache = make_cache(self.root, ex, window=4)
        k = key("race-dup")
        leader_th, leader_box = run_in_thread(
            cache.get, TaskRequest(key=k, source="leader", priority=Priority.LOW)
        )
        self.assertTrue(ex.started.wait(timeout=3))
        # 策略层在取消等待后显式发起小规模重复：不等归并，直接执行
        dup_out = cache.run_duplicate(
            TaskRequest(key=k, source="small-dup", priority=Priority.NORMAL)
        )
        self.assertIs(dup_out.status, CacheStatus.DUPLICATE)
        self.assertEqual(ex.count, 2)
        ex.release.set()
        leader_th.join(timeout=5)
        self.assertFalse(leader_th.is_alive())
        self.assertNotIn("error", leader_box, leader_box.get("error"))
        self.assertEqual(cache.store.get(k.digest()).payload, b"same")

    def test_durable_waiter_receives_after_commit(self):
        from taskcache.disk import DelayedDisk, LocalDisk

        disk = DelayedDisk(
            LocalDisk(),
            delay_fn=lambda op, path: 0.12 if op == "write_file" else 0.0,
        )
        store = ObjectStore(self.root / "durable", disk=disk)
        sched = WriteScheduler(max_window=2, poll_interval=0.005)
        ex = GateExecutor(payload=b"durable-x")
        cache = SharedResultCache(store, scheduler=sched, executor=ex)
        k = key("durable")

        leader_th, leader_box = run_in_thread(
            cache.get, TaskRequest(key=k, source="leader")
        )
        self.assertTrue(ex.started.wait(timeout=3))
        w_th, w_box = run_in_thread(
            cache.get,
            TaskRequest(key=k, source="durable-waiter", wait_durable=True, wait_timeout=5.0),
        )
        deadline = time.monotonic() + 3
        while cache.inflight_waiters(k.digest()) < 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        ex.release.set()
        leader_th.join(timeout=5)
        w_th.join(timeout=5)
        self.assertFalse(w_th.is_alive())
        self.assertNotIn("error", w_box, w_box.get("error"))
        out = w_box["value"]
        self.assertIs(out.status, CacheStatus.COALESCED)
        self.assertTrue(out.durable)
        self.assertEqual(out.payload, b"durable-x")


    def test_durable_waiter_wakes_when_leader_compute_fails(self):
        # 回归：durable 等待方等 committed_event；leader 计算失败时该事件
        # 也必须被置位并把 leader 异常传播过去，而不是挂到 wait_timeout。
        ex = GateExecutor(fail=True)
        cache = make_cache(self.root, ex)
        k = key("durable-fail")
        leader_th, leader_box = run_in_thread(
            cache.get, TaskRequest(key=k, source="leader")
        )
        self.assertTrue(ex.started.wait(timeout=3))
        w_th, w_box = run_in_thread(
            cache.get,
            TaskRequest(key=k, source="durable-waiter",
                         wait_durable=True, wait_timeout=3.0),
        )
        deadline = time.monotonic() + 3
        while cache.inflight_waiters(k.digest()) < 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        ex.release.set()
        leader_th.join(timeout=5)
        w_th.join(timeout=5)
        self.assertFalse(w_th.is_alive(), "durable 等待方不应在 leader 失败后挂起")
        self.assertIsInstance(leader_box.get("error"), RuntimeError)
        self.assertIsInstance(w_box.get("error"), RuntimeError)


if __name__ == "__main__":
    unittest.main(verbosity=2)
