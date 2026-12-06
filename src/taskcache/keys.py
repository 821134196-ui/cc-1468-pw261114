"""键归一化。

目标：两个来源只要提交的是“同一个任务 + 同一份输入”，无论 dict 键序、
tuple/list 差异、字节与文本的常见表示差异如何，都必须得到同一个缓存键；
而逻辑上不同的输入绝不能碰撞。

做法是把任务身份（执行器名、执行器版本、影响结果的选项）与输入一起
编码成**带类型标签和长度前缀的规范字节串**，再做 SHA-256。长度前缀 +
类型标签保证编码无歧义（例如 ``"1"`` 与 ``1``、``"ab"`` 与 ``"a"+"b"``
不会混淆），映射按键的规范字节排序，因此与插入顺序无关。
"""

from __future__ import annotations

import hashlib
import math
import unicodedata
from dataclasses import dataclass, field, fields, is_dataclass
from typing import Any, Mapping, Sequence

from .errors import KeyNormalizationError

_NAMESPACE = "taskcache/key/v1"


def _emit(value: Any, out: bytearray) -> None:
    """把 ``value`` 追加为无歧义的规范编码。"""
    if value is None:
        out.extend(b"n;")
        return
    # bool 必须在 int 之前判断（bool 是 int 的子类）
    if isinstance(value, bool):
        out.extend(b"t;" if value else b"f;")
        return
    if isinstance(value, int):
        out.extend(b"i")
        out.extend(str(value).encode("ascii"))
        out.extend(b";")
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise KeyNormalizationError(f"float 必须有限，收到 {value!r}")
        # repr 给出最短且可往返的十进制表示
        out.extend(b"d")
        out.extend(repr(value).encode("ascii"))
        out.extend(b";")
        return
    if isinstance(value, str):
        # NFC 归一化：等价 Unicode 序列（如 é 的两种组合）视为同一输入。
        text = unicodedata.normalize("NFC", value)
        raw = text.encode("utf-8")
        out.extend(b"s")
        out.extend(str(len(raw)).encode("ascii"))
        out.extend(b":")
        out.extend(raw)
        return
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        out.extend(b"b")
        out.extend(str(len(raw)).encode("ascii"))
        out.extend(b":")
        out.extend(raw)
        return
    if isinstance(value, Mapping):
        entries: list[tuple[bytes, bytes]] = []
        for key, val in value.items():
            key_bytes = canonical_bytes(key)
            val_bytes = canonical_bytes(val)
            entries.append((key_bytes, val_bytes))
        # 按规范键字节排序：与字典插入顺序、键的原始类型都无关。
        entries.sort(key=lambda kv: kv[0])
        out.extend(b"m")
        out.extend(str(len(entries)).encode("ascii"))
        out.extend(b"{")
        for key_bytes, val_bytes in entries:
            out.extend(b"(")
            out.extend(key_bytes)
            out.extend(val_bytes)
            out.extend(b")")
        out.extend(b"}")
        return
    if isinstance(value, (list, tuple)):
        out.extend(b"l")
        out.extend(str(len(value)).encode("ascii"))
        out.extend(b"[")
        for item in value:
            _emit(item, out)
        out.extend(b"]")
        return
    if is_dataclass(value) and not isinstance(value, type):
        # dataclass 按字段名排序后编码为映射，便于直接把请求对象纳入键。
        mapping = {f.name: getattr(value, f.name) for f in fields(value)}
        _emit(mapping, out)
        return
    raise KeyNormalizationError(
        f"无法规范化类型 {type(value).__name__!r}: {value!r}；"
        "支持 None/bool/int/float/str/bytes/Mapping/list/tuple/dataclass"
    )


def canonical_bytes(value: Any) -> bytes:
    """返回任意受支持值的确定性规范编码字节。"""
    out = bytearray()
    _emit(value, out)
    return bytes(out)


def normalize_key_digest(
    executor: str,
    input_value: Any,
    *,
    executor_version: str = "1",
    options: Mapping[str, Any] | None = None,
    namespace: str = _NAMESPACE,
) -> str:
    """计算缓存键摘要（64 位十六进制 SHA-256）。

    ``executor`` + ``executor_version`` 标识“由谁、用哪版逻辑执行”；
    ``options`` 放会影响输出的执行选项（如环境白名单变量、参数开关）；
    ``input_value`` 是任务输入本体。
    """
    if not isinstance(executor, str) or not executor:
        raise KeyNormalizationError("executor 必须是非空字符串")
    identity = {
        "executor": executor,
        "version": str(executor_version),
        "options": dict(options or {}),
        "input": input_value,
    }
    body = canonical_bytes(identity)
    digest = hashlib.sha256()
    digest.update(namespace.encode("utf-8"))
    digest.update(b"\x00")
    digest.update(body)
    return digest.hexdigest()


@dataclass(frozen=True)
class TaskKey:
    """任务的逻辑身份；``digest`` 即磁盘/归并表使用的缓存键。"""

    executor: str
    input: Any
    executor_version: str = "1"
    options: Mapping[str, Any] = field(default_factory=dict)
    namespace: str = _NAMESPACE

    def digest(self) -> str:
        return normalize_key_digest(
            self.executor,
            self.input,
            executor_version=self.executor_version,
            options=self.options,
            namespace=self.namespace,
        )

    def shard_path(self, root: str | Any) -> "Any":
        """对象存储中的分片相对路径 ``aa/<rest>``。"""
        from pathlib import Path

        d = self.digest()
        return Path(root) / "objects" / d[:2] / d[2:]
