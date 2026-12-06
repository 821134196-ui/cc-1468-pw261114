"""ObjectStore / StagingArea / DelayedDisk 测试。"""

import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))

from taskcache.disk import DelayedDisk, LocalDisk, ObjectStore, StagingArea
from taskcache.keys import TaskKey


def digest_for(kind: str) -> str:
    return TaskKey(executor="t", input={"kind": kind}).digest()


class TestObjectStore(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.store = ObjectStore(self.root)

    def tearDown(self):
        self._tmp.cleanup()

    def test_miss_then_write_and_hit(self):
        d = digest_for("x")
        self.assertIsNone(self.store.get(d))
        path = self.store.write_through(d, b"hello", meta={"k": "v"})
        self.assertTrue(path.exists())
        entry = self.store.get(d)
        self.assertIsNotNone(entry)
        self.assertEqual(entry.payload, b"hello")
        self.assertEqual(entry.meta, {"k": "v"})
        # 分片布局
        self.assertEqual(path, self.root / "objects" / d[:2] / d[2:])

    def test_staging_occupied_during_write_and_clean_after(self):
        d = digest_for("stage")
        original_write = self.store.disk.write_file
        seen = {}
        gate = threading.Event()
        entered = threading.Event()

        def slow_write(path, data):
            # 先完成真实写入（临时文件已创建），再在暂存阶段挂起，
            # 这样主测试才能观察到 staging 目录里确实存在 .tmp 文件。
            ret = original_write(path, data)
            if str(path).startswith(str(self.root / "staging")):
                entered.set()
                gate.wait(timeout=2.0)
            return ret

        self.store.disk.write_file = slow_write  # type: ignore[method-assign]
        result = {}

        def worker():
            result["path"] = self.store.write_through(d, b"data")

        th = threading.Thread(target=worker)
        th.start()
        self.assertTrue(entered.wait(timeout=2.0))
        snap = self.store.staging.snapshot()
        self.assertEqual(snap["active_files"], 1)
        self.assertTrue(snap["files"][0].endswith(".tmp"))
        # 暂存文件确实在 staging 目录中
        self.assertEqual(len(list((self.root / "staging").glob("*.tmp"))), 1)
        gate.set()
        th.join(timeout=2.0)
        self.assertFalse(th.is_alive())
        # 提交后暂存区清空，最终对象就位
        self.assertEqual(self.store.staging.active_count(), 0)
        self.assertEqual(list((self.root / "staging").glob("*.tmp")), [])
        self.assertTrue(result["path"].exists())

    def test_corrupt_envelope_treated_as_miss(self):
        d = digest_for("corrupt")
        final = self.store.object_path(d)
        final.parent.mkdir(parents=True, exist_ok=True)
        final.write_bytes(b"not a valid envelope at all")
        self.assertIsNone(self.store.get(d))
        # 坏文件被 best-effort 清除
        self.assertFalse(final.exists())

    def test_key_mismatch_treated_as_miss(self):
        d1 = digest_for("a")
        d2 = digest_for("b")
        self.store.write_through(d1, b"x")
        # 把 d1 的对象复制到 d2 路径（信封头里的 key 仍是 d1）
        p1 = self.store.object_path(d1)
        p2 = self.store.object_path(d2)
        p2.parent.mkdir(parents=True, exist_ok=True)
        p2.write_bytes(p1.read_bytes())
        self.assertIsNone(self.store.get(d2))

    def test_concurrent_same_key_writes_all_commit(self):
        d = digest_for("concurrent")
        payload = b"same-payload" * 100
        errors = []

        def worker():
            try:
                self.store.write_through(d, payload)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(12)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5.0)
        self.assertEqual(errors, [])
        entry = self.store.get(d)
        self.assertIsNotNone(entry)
        self.assertEqual(entry.payload, payload)
        self.assertEqual(self.store.staging.active_count(), 0)


class TestDelayedDisk(unittest.TestCase):
    def test_delay_and_op_log_with_fake_sleeper(self):
        sleeps = []
        disk = DelayedDisk(
            LocalDisk(),
            delay_fn=lambda op, path: 0.01 if op == "write" else 0.0,
            sleeper=sleeps.append,
        )
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "f.bin"
            disk.write_file(p, b"abc")
            disk.fsync_file(p)
        self.assertGreaterEqual(sum(sleeps), 0.01)
        ops = [(o.op, o.bytes_) for o in disk.ops]
        self.assertIn(("write", 3), ops)
        self.assertTrue(any(o.op == "fsync_file" for o in disk.ops))

    def test_staging_quota(self):
        with tempfile.TemporaryDirectory() as tmp:
            area = StagingArea(Path(tmp), LocalDisk(), max_files=1)
            l1 = area.acquire("a" * 64, size=10)
            self.assertEqual(area.active_count(), 1)
            with self.assertRaises(Exception):
                area.acquire("b" * 64, size=10)
            area.release(l1)
            l2 = area.acquire("b" * 64, size=10)
            area.release(l2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
