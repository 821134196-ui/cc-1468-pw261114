"""键归一化测试：顺序无关、类型不碰撞、Unicode、稳定性。"""

import os
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))

from taskcache.errors import KeyNormalizationError
from taskcache.keys import TaskKey, canonical_bytes, normalize_key_digest


class TestCanonicalEncoding(unittest.TestCase):
    def test_mapping_order_independent(self):
        a = canonical_bytes({"x": 1, "y": [1, 2, {"a": True}]})
        b = canonical_bytes({"y": [1, 2, {"a": True}], "x": 1})
        self.assertEqual(a, b)

    def test_list_tuple_equivalent(self):
        self.assertEqual(canonical_bytes([1, 2, 3]), canonical_bytes((1, 2, 3)))

    def test_type_tags_prevent_collisions(self):
        # "1"（字符串）与 1（整数）、1.0（浮点）必须不同
        self.assertNotEqual(canonical_bytes("1"), canonical_bytes(1))
        self.assertNotEqual(canonical_bytes(1), canonical_bytes(1.0))
        self.assertNotEqual(canonical_bytes("true"), canonical_bytes(True))
        # 长度前缀防止拼接歧义："ab" 与 ["a","b"] 的编码不可能相同
        self.assertNotEqual(canonical_bytes("ab"), canonical_bytes(["a", "b"]))
        # 空容器与 None/空串区分
        self.assertNotEqual(canonical_bytes({}), canonical_bytes([]))
        self.assertNotEqual(canonical_bytes(""), canonical_bytes(b""))
        self.assertNotEqual(canonical_bytes(None), canonical_bytes("null"))

    def test_bytes_and_text_distinct(self):
        self.assertNotEqual(canonical_bytes(b"abc"), canonical_bytes("abc"))

    def test_unicode_nfc_normalization(self):
        # é 的两种 Unicode 表示（单码点 U+00E9 vs e + U+0301）归一后相同
        composed = "café"
        decomposed = "café"
        self.assertEqual(canonical_bytes(composed), canonical_bytes(decomposed))

    def test_nested_sorting_with_non_string_keys(self):
        # 整数键与字符串键不会互相碰撞，且顺序无关
        a = canonical_bytes({1: "a", "1": "b"})
        b = canonical_bytes({"1": "b", 1: "a"})
        self.assertEqual(a, b)
        self.assertNotEqual(canonical_bytes({1: "a"}), canonical_bytes({"1": "a"}))

    def test_float_rejects_non_finite(self):
        with self.assertRaises(KeyNormalizationError):
            canonical_bytes(float("nan"))
        with self.assertRaises(KeyNormalizationError):
            canonical_bytes(float("inf"))

    def test_unsupported_type_raises(self):
        with self.assertRaises(KeyNormalizationError):
            canonical_bytes(object())

    def test_dataclass_supported(self):
        from dataclasses import dataclass

        @dataclass(frozen=True)
        class D:
            x: int
            y: str

        self.assertEqual(canonical_bytes(D(1, "a")), canonical_bytes({"x": 1, "y": "a"}))


class TestDigest(unittest.TestCase):
    def test_digest_shape_and_stability(self):
        d1 = normalize_key_digest("exec", {"a": 1, "b": 2})
        d2 = normalize_key_digest("exec", {"b": 2, "a": 1})
        self.assertEqual(d1, d2)
        self.assertEqual(len(d1), 64)
        self.assertTrue(all(c in "0123456789abcdef" for c in d1))
        # 同输入重复计算稳定
        self.assertEqual(
            normalize_key_digest("exec", {"a": 1}),
            normalize_key_digest("exec", {"a": 1}),
        )

    def test_identity_changes_key(self):
        base = normalize_key_digest("exec", {"a": 1})
        self.assertNotEqual(base, normalize_key_digest("other-exec", {"a": 1}))
        self.assertNotEqual(
            base, normalize_key_digest("exec", {"a": 1}, executor_version="2")
        )
        self.assertNotEqual(
            base, normalize_key_digest("exec", {"a": 1}, options={"env": "X=1"})
        )
        self.assertNotEqual(base, normalize_key_digest("exec", {"a": 2}))

    def test_task_key_digest_and_shard_path(self):
        k = TaskKey(executor="shell", input={"cmd": "echo hi"})
        d = k.digest()
        self.assertEqual(d, normalize_key_digest("shell", {"cmd": "echo hi"}))
        p = k.shard_path("/cache")
        self.assertEqual(str(p), os.path.join("/cache", "objects", d[:2], d[2:]))

    def test_empty_executor_rejected(self):
        with self.assertRaises(KeyNormalizationError):
            TaskKey(executor="", input=1).digest()


if __name__ == "__main__":
    unittest.main(verbosity=2)
