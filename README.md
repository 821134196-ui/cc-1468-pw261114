# taskcache —— 本地任务执行器的共享结果缓存

面向本地任务执行器的共享结果缓存：**缓存命中时不执行**；未命中时把
“同一个任务 + 同一份输入”的并发提交**归并为一次计算**；结果经**暂存区
原子写入**磁盘；写入由**带优先级的提交窗口调度器**管控，低优先级来源
无法占满提交窗口。

零第三方依赖，仅使用 Python 标准库（Python ≥ 3.11）。

## 能力一览

| 需求 | 实现 | 位置 |
| --- | --- | --- |
| 键归一 | 带类型标签 + 长度前缀的规范编码，映射按键排序，SHA-256 摘要；dict 键序、list/tuple、Unicode 等价序列、`1`/`"1"`/`1.0` 类型碰撞均处理 | `src/taskcache/keys.py` |
| 命中不执行 | 内容寻址对象存储 + 自描述信封（magic/JSON 头/载荷），损坏按未命中处理 | `src/taskcache/disk.py` |
| 写入占用暂存区 | 先写 `staging/<key>-<uuid>.tmp`、fsync，再 `os.replace` 原子提交、fsync 目录；租约跟踪活跃文件数/字节数，失败清理 | `disk.py` `StagingArea` / `ObjectStore.write_through` |
| 正在计算的归并 | 每键一个 `Inflight`（结果事件 + 提交事件）；leader 执行一次，其余挂为等待方；等待方可独立取消，不影响 leader | `src/taskcache/coalesce.py` |
| 等待取消 | `cancel_event` 或 `wait_timeout` 触发 `CacheWaitCancelled(reason=...)`；leader 继续计算并落盘 | `coalesce.py` |
| 写入调度 | 有界提交窗口 `max_window` + 严格优先级（HIGH>NORMAL>LOW）+ 同级 FIFO + LOW 配额 `low_cap=W-reserve` 硬保护 + 老化防饥饿 + 排队可取消/超时 | `src/taskcache/scheduler.py` |
| 时间窗策略 | 解析成本模型判定 `cache-hit / wait-coalesce / cancel-small-duplicate / deadline-infeasible` 四种时段 | `src/taskcache/policy.py` |
| 叠加用例 | 真实线程编排“命中 × 取消等待 × 慢盘”场景，产出时间线、策略表与 11 项不变量检查 | `src/taskcache/scenario.py`、`scripts/run_demo.py` |

## 快速开始

```bash
# 跑全部 48 个测试（标准库 unittest）
./scripts/run_tests.sh

# 跑叠加场景演示（约 2 秒，打印时间线/时段表/检查结果）
python3 scripts/run_demo.py

# 最小集成示例
PYTHONPATH=src python3 examples/basic_usage.py
```

不设 `PYTHONPATH` 也可以直接 `python3 -m unittest discover -s tests`
（每个测试文件会自行把 `src/` 加入 `sys.path`）。

## 最小用法

```python
import threading
from taskcache import (
    SharedResultCache, ObjectStore, WriteScheduler,
    TaskKey, TaskRequest, Priority, CallableExecutor,
)

store = ObjectStore("/var/cache/my-executor")          # objects/ + staging/
scheduler = WriteScheduler(max_window=4, reserve=1)   # LOW 最多占 3 个窗口名额

def run_task(req: TaskRequest) -> bytes:
    # 这里接你的本地执行器：子进程、函数、GPU 任务……
    return do_compute(req.key.input)

cache = SharedResultCache(store, scheduler=scheduler,
                           executor=CallableExecutor(run_task))

key = TaskKey(executor="render", executor_version="3",
              input={"scene": "forest", "size": [1920, 1080]},
              options={"aa": True})

req = TaskRequest(key=key, source="pipeline-1", priority=Priority.HIGH,
                  cancel_event=threading.Event(), wait_timeout=30.0)

out = cache.get(req)
# out.status ∈ hit / coalesced / computed
# out.payload 是结果字节；out.durable 表示是否已确认落盘
```

两个来源即使以不同 dict 键序提交同一输入，`key.digest()` 也相同；并发
调用时只有一个线程真正执行 `run_task`，另一个得到 `COALESCED`；任务
完成并提交后，后续调用得到 `HIT`。

### 取消等待后允许小规模重复

```python
from taskcache.policy import classify_arrival, Region

try:
    out = cache.get(req)                 # 默认只归并，不重复计算
except CacheWaitCancelled as exc:
    d = classify_arrival(
        now_ms=410, compute_ms=80, leader_start_ms=190,
        budget_ms=120, dup_budget_ms=150, task_cost_ms=80,
        write_remaining_ms=380,          # 慢盘导致的剩余提交等待
    )
    if d.region is Region.CANCEL_SMALL_DUP:
        out = cache.run_duplicate(req)    # 仅对成本 ≤ dup_budget 的小任务
```

时段选择的完整推导与实测时间线见
[`docs/coalescing-windows.md`](docs/coalescing-windows.md)。

## 缓存目录布局

```
<root>/
  objects/<aa>/<62hex>      # 最终对象：信封 = MAGIC + JSON 头 + '\n' + payload
  staging/<digest12>-<uuid>.tmp   # 写入中的暂存文件（提交后即消失）
```

键是 SHA-256 摘要（64 hex），对象按前两位分片。信封头记录
`key / stored_at / payload_len / meta`，读取时校验 magic、键与长度；
任何损坏都按未命中处理并清除坏文件。

## 调度器保证（可被测试验证）

- 任意时刻 `active ≤ max_window`；
- 任意时刻 `active_low ≤ low_cap = max_window - reserve`（默认
  `reserve=1`）——低优先级写盘即使因慢盘长时间持有名额，也至少有
  `reserve` 个窗口名额随时可被 HIGH/NORMAL 使用；
- 名额释放或新申请时按 `(有效优先级, 入队时间)` 选拔，HIGH 严格先于
  NORMAL/LOW，同级 FIFO；
- LOW 等待超过 `aging_delay` 后排序提升一级（不突破 LOW 硬配额），
  避免持续高优先级流量下的饥饿；
- 排队中的写入可通过 `cancel_event` 或 `timeout` 退出并释放队列位置。

相关测试：`tests/test_scheduler.py`（含 W=3 配额保留、8 线程争用
监控不变量、优先级插队、老化、取消/超时）。

## 测试矩阵（48 个用例）

- `test_keys.py`（13）：归一化无歧义性、顺序无关、Unicode、类型标签；
- `test_disk_store.py`（7）：命中/未命中、暂存占用可见、原子提交、
  损坏信封、12 线程同键写、慢盘注入与配额；
- `test_scheduler.py`（9）：窗口硬上限、LOW 配额保留、优先级插队、
  老化、取消、超时、上下文释放、非法配置；
- `test_coalesce.py`（9）：8 来源并发只算一次、等待方取消不杀 leader、
  超时原因、leader 失败传播（含 durable 等待方唤醒回归）、显式重复、
  重复与在途并行写、durable 等待；
- `test_policy.py`（8）：四种区域的边界数值与区间扫描；
- `test_stacked_scenario.py`（2）：叠加场景两次运行，11 项不变量全过。

## 设计说明

- **结果发布与落盘解耦**：leader 计算完成即向归并等待方发布内存结果，
  磁盘写入随后经调度器进行；慢盘只拉长写入窗口占用与未来命中延迟，
  不阻塞普通归并等待。需要“落盘后才返回”的调用方设置
  `TaskRequest(wait_durable=True)`。
- **缓存写入 best-effort**：调度取消/超时或磁盘错误只计数、发事件，
  不会让已经算出的结果失败；`CacheOutcome.durable=False` 可识别。
- **同键重复写安全**：两个写入者各用唯一暂存文件，`os.replace` 原子
  替换同一对象；键相同则结果语义相同（执行器应保证同键确定性输出；
  执行器版本/选项纳入键，逻辑变更时 bump `executor_version` 即可）。
- 所有关键路径发出结构化 `EventLog` 事件（`leader_elected /
  waiter_joined / wait_cancelled / compute_done / write_queued /
  write_granted / write_committed …`），可接入 metrics 或轨迹排查。

## 仓库结构

```
src/taskcache/   包实现（keys/disk/scheduler/coalesce/policy/scenario）
tests/           unittest 测试
scripts/         run_tests.sh、run_demo.py
examples/        basic_usage.py
docs/            coalescing-windows.md（时间窗分析）
```
