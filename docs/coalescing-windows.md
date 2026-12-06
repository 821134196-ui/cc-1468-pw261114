# 等待归并 vs 小规模重复计算：时段分析

本文回答一个问题：在“缓存命中、等待取消、磁盘变慢”三类事件叠加的真实
时间轴上，**哪些时段应该让后来的来源等待正在计算的归并结果，哪些时段
应该允许它自己跑一份小规模重复计算**。

所有结论都有可执行的支撑：

- 机制由 `src/taskcache/` 实现，`tests/` 中 48 个用例验证；
- 叠加场景由 `src/taskcache/scenario.py` 用**真实线程 + 真实磁盘抽象 +
  可注入慢盘**编排，`python3 scripts/run_demo.py` 可复现；
- 时段分区由 `src/taskcache/policy.py` 的解析模型计算，边界有精确单测
  （`tests/test_policy.py`）。

---

## 1. 三个机制在时间轴上的位置

一次提交的完整路径：

```
提交 → 键归一 digest
     → 磁盘查对象 ──命中──▶ HIT（不执行、不占暂存区、不进写入窗口）
     → 查在途表
         ├─ 已有同键 leader → 挂为等待方 ──计算完成事件──▶ COALESCED
         │                     └─ 自己的 cancel/超时 ──▶ CacheWaitCancelled
         └─ 当选 leader → 执行一次计算
                          → 计算完成即发布给等待方（内存交付点）
                          → 申请提交窗口名额（优先级调度）
                          → 占暂存区写 tmp → fsync → 原子 replace → fsync 目录
                          → 提交完成事件（durable 交付点）
```

两个交付点的分离是理解时段问题的关键：

- **计算交付点 `T_c = t_start + C`**：等待归并的默认等待到此结束；
- **落盘交付点 `T_w = T_c + Q + D`**：`Q` 是提交窗口排队，`D` 是慢盘
  写入/提交。只有显式 `wait_durable=True` 的等待方会等到这里。

慢盘影响的是 `Q + D`（以及未来的缓存命中延迟），不影响默认归并等待的
`T_c`；但它通过提交窗口的名额占用，反过来决定高优先级写入会不会被
低优先级拖住——这正是调度器配额要解决的问题。

---

## 2. 成本模型与四种区域

对某个键，设 leader 在坐标 `t=0` 启动，单独计算成本 `C`；来源在时刻
`a` 到达（leader 已运行 `e=a`），从决策时刻起的可用预算为 `b`；若要求
durable，还需等待剩余写入时间 `W_rem`；策略规定只有任务成本
`C_s ≤ B`（重复规模上限，本例 `B=150ms`）才允许显式重复。

```
R        = max(0, C - a)          # 到计算交付的剩余时间
L_wait   = R + W_rem              # 归并等待延迟（非 durable 时 W_rem=0）
L_dup    = C_s                    # 独立重复的计算延迟（计算完即可交付）
```

判定顺序（`policy.classify_arrival`）：

| 条件 | 区域 | 策略动作 |
| --- | --- | --- |
| `a ≥ T_w`（键已提交） | `cache-hit` | 直接读缓存，零执行 |
| `L_wait ≤ b` | `wait-coalesce` | 等待归并：零额外计算、只产生一份写入 |
| `L_wait > b` 且 `C_s ≤ B` 且 `C_s ≤ b` | `cancel-small-duplicate` | 取消等待，允许一次有规模上限的重复 |
| 其余 | `deadline-infeasible` | 不复制大计算；紧截止快速失败/降级，低优先级后台继续归并 |

一个必须诚实指出的数学事实：**对于同键、同速、计算交付的情形，新重复
不可能比已经领先 `e` 的 leader 更快**——`L_dup = C ≥ C - a = R`。
所以“小规模重复”的正当窗口不是“leader 还在算”本身，而是下面两类
情形：

1. **等待路径被非计算阶段阻塞**：等待方要求 durable，而 `W_rem` 因慢盘
   + 提交窗口拥塞变得很大（`L_wait = R + W_rem` 超预算）；重复任务
   计算完即可交付内存结果，避开磁盘阶段。
2. **任务本身足够小**（`C_s ≤ B`），协调/等待超时的状态机开销与执行
   成本同量级；对交互来源的极短预算，直接跑小任务比“挂起→超时→再
   决策”更简单，且 CPU 浪费被 `B` 硬性封顶。

对昂贵的大任务（本例 `K_BIG C=600ms ≫ B=150ms`），任何时段都不允许
重复——归并是唯一合理选择，哪怕等待被取消（取消只代表该来源放弃，
不代表系统应该复制大计算）。

---

## 3. 叠加场景的实测时间线

脚本参数（`WindowParams`，毫秒）：`W=2` 个提交窗口，`low_cap=1`
（保留 1 个高优先级名额）；慢盘窗 `[150,1200]ms`，慢写注入约
`420ms/次`（实测调度器记录的最大名额持有 **523ms**）。

演员：`H`(HIGH) 与 `L1`(LOW) 提交同一大键 `K_BIG`；`L2/L3`(LOW)
提交不同小键 `K_A/K_B` 制造慢盘写争用；`S0`(NORMAL) 是小键
`K_SMALL` 的 leader，`S1`(NORMAL, durable) 等待超时后走小重复，
`S2`(NORMAL) 耐心归并；`R0` 在混乱中读预热键 `K_WARM`。

以下为 `scripts/run_demo.py` 的一次真实运行（rel_ms 相对场景起点）：

| 时刻 | 事件 | 说明 |
| --- | --- | --- |
| 0.0 | `H leader_elected K_BIG` | 大任务开始计算（C=600ms），执行次数最终为 1 |
| 50.1 | `L1 waiter_joined K_BIG (LOW)` | 两来源同输入，共享计算开始 |
| 180–201 | `L2/L3 leader_elected K_A/K_B (LOW)` | 两个低优先级小任务 |
| 190.3 | `S0 leader_elected K_SMALL (NORMAL)` | 小任务 C=80ms |
| 210.6 | `S1 waiter_joined K_SMALL (durable=True)` | 要求落盘后交付 |
| 220.6 | `L2 compute_done → write_slot_acquired` | L2 拿到 LOW 名额，慢写持有到 741ms |
| 220.8 | `S2 waiter_joined K_SMALL (非 durable)` | 耐心等待方 |
| 241.2 | `L3 compute_done` | L3 申请 LOW 名额时 `active_low=1=low_cap`，**在队列等待** |
| 253.1 | `R0 cache_hit K_WARM`（耗时 2.9ms） | 缓存命中与所有并发事件叠加，不执行、不占窗口 |
| 270.5–270.7 | `S0 compute_done → 占窗口写盘`；`S2 coalesced_delivered` | S2 等待 **50.9ms** 拿到结果（解析值 50ms） |
| 405.2 | `L1 wait_cancelled reason=cancel` | 上游取消信号（名义 t=400）；**H 不受影响** |
| 413.5 | `S1 wait_cancelled reason=timeout` | durable 等待被慢盘提交拖住（S0 的提交 794ms 才完成） |
| 413.6–493.7 | `S1 duplicate_started → duplicate_compute_done` | 策略判定 `cancel-small-duplicate`；小重复计算实测 **80ms** |
| 600.1 | `H compute_done K_BIG` | 大计算完成，申请 HIGH 写入；此时窗口被 L2+S0 占满，排队 |
| 741.3–741.5 | `L2 write_committed`；`H write_slot_acquired (HIGH)` | 槽位释放瞬间，调度器在 H(HIGH)/S1(NORMAL)/L3(LOW) 中**先授 H** |
| 793.9–794.1 | `S0 write_committed`；`S1(重复写) write_slot_acquired` | NORMAL 优先于排队更久的 LOW L3 |
| 1243.6–1243.7 | `S1 重复写提交`；`H K_BIG 提交`；`L3 K_B 获授` | 授权顺序：`K_A < K_SMALL < K_BIG < K_SMALL(dup) < K_B` |
| 1285.2 | `L3 K_B 提交`（慢盘窗已结束，快写） | 暂存区清空 |
| 1288–1298 | 主线程重读 `K_BIG/K_SMALL/K_A/K_B/K_WARM` | **5 个全部 cache_hit** |

计数：`hit=6, leader=4, coalesced=3, wait_cancelled=2, duplicate=1,
write_committed=5, write_failed=0`；11 项不变量全部 PASS。

### 调度保证在本场景中的体现

- **低优先级没有占完提交窗口**：`W=2, low_cap=1` 下，两个 LOW 来源
  L2/L3 不可能同时占用窗口——L3 在 241ms 就因 LOW 配额满而排队；
  所有 `write_granted` 事件满足 `active≤2 且 active_low≤1`（测试逐事件
  断言）。确定性的配额保留由 `tests/test_scheduler.py` 的
  `test_low_cap_leaves_reserved_slot_for_high` 证明：W=3 时两个 LOW
  占满 `low_cap=2`，第三个 LOW 排队，而 HIGH 立即拿到保留的第 3 槽。
- **优先级插队在慢盘下成立**：H 的 K_BIG 在 600ms 算完时窗口已满，
  但 741ms L2 一释放，H 先于排队自 241ms 的 L3(LOW) 获授；最终
  K_BIG 授权（741ms）远早于 K_B/L3 授权（1243ms）。
- **取消等待不杀计算**：L1 在 405ms 取消后，H 的 K_BIG 执行次数仍为
  1，H 在 1243ms 提交，收尾重读命中；`test_waiter_cancel_leaves_leader_
  and_other_waiters` 用闸门执行器确定性复现了这一点（取消方抛
  `CacheWaitCancelled(reason=cancel)`，leader 存活、另一个等待方拿到
  结果、之后磁盘命中）。
- **慢盘被量化**：最大窗口持有 523ms，证明延迟注入真实拉长了名额
  占用，而不是只改了时钟显示。

---

## 4. 时段分区表（策略模型输出）

### 4.1 大键 `K_BIG`（C=600ms，等待预算 b=350ms，1120ms 后已提交）

沿到达时刻 `a` 扫描（`sweep_regions`，步长 10ms）并压缩连续区间：

```
   0 –  240ms   deadline-infeasible   # leader 太早：剩余 R>350，且 C=600>B=150 禁止重复
 250 – 1110ms   wait-coalesce         # R≤350（250–600 计算尾段；600–1120 计算已交付）
1120 – 1200ms   cache-hit             # 已原子提交
```

解读：

- **`a ∈ [250,600)` 是归并等待的黄金时段**：leader 已运行 `e≥250ms`，
  剩余计算 ≤350ms，等待延迟落在典型耐心内，且 N 个来源只花 1 份
  600ms 计算、只产生 1 次慢盘写入。场景中 L1 在 50ms 到达属于更早的
  区间（对 350ms 预算本会超时），它实际在 400ms 被上游取消——此时
  `R=200ms`，若其名义截止在 600ms，则再等 200ms 恰好赶上
  （判定点 `L1(t=400, 预算200)` → `wait-coalesce`）；若预算只有
  100ms，则落入 `deadline-infeasible`，正确处理是放弃/降级而**不是
  复制 600ms 大任务**。
- **`a ≥ 1120` 是命中时段**：场景收尾 5 键全部命中，单次读耗时
  0.3–3ms 量级，与磁盘慢不慢无关（读走 page cache/普通读路径，且
  不占写入窗口）。

### 4.2 小键 `K_SMALL`（C=80ms，leader 190ms 启动，短耐心 b=40ms）

```
 190 – 225ms   deadline-infeasible   # 剩余 R=270-a > 40；且重复 80>40，预算内也跑不完
 230 – 270ms   wait-coalesce         # 剩余 R≤40，归并尾段最优（S2 在 220 加入，实测 50.9ms 交付）
```

这张表给出一个重要的调参教训：**等待超时预算不应小于小任务自身成本**。
S1 的真实路径是 `durable` + 磁盘绑定（见下），而对非 durable 的小键，
把等待预算设为例如 ≥80ms，那么在 `a∈[190,190+?]` 的早期到达者面前，
策略可以在“短等待超时后直接小重复”与“耐心归并”之间选择；预算只有
40ms 时，连 80ms 的重复都救不了，超时只是白白触发一次取消。

### 4.3 磁盘绑定的取消 → 小重复窗口（S1 判定点 t=410）

```
now=410  C=80  leader_start=190  → 剩余计算 R=0（270 已算完）
write_remaining W_rem=380（S0 提交名义 ~790；实测持有到 794ms）
budget b=120，dup_budget B=150，task_cost=80

L_wait  = 0 + 380 = 380 > 120          → 归并（durable）赶不上
L_dup   = 80 ≤ B=150 且 80 ≤ b=120     → cancel-small-duplicate
```

这是叠加三事件后**小规模重复唯一明确占优的时段类型**：瓶颈不在计算而在
慢盘提交队列，而小重复的结果在其 80ms 计算完成时即可交付（实测
413.6→493.7ms），不必等那条被 LOW/NORMAL 写占满的提交窗口。重复的
写入仍会进入同一调度器（S1 重复写 794ms 获槽、1243ms 提交），所以
规模上限 `B` 和优先级配额同时约束着重复的外部性。

---

## 5. 结论：两种策略各适合哪些时段

### 等待归并（默认策略）适合

1. **命中之后的所有时段**（键已提交，`a ≥ T_w`）：零执行、零窗口
   占用，任何策略都不如直接命中。
2. **leader 的计算尾段**（`R = C-e ≤ b`，即到达时刻 `a ≥ C-b`）：
   等待延迟小，却省下一整份计算；这是归并性价比最高的区间
   （S2 等待 50.9ms 拿到 80ms 小键结果；K_BIG 在 250ms 之后到达的
   来源都在此区间）。
3. **昂贵/大任务的整个计算窗**（`C > B`）：重复被规模上限禁止；
   即使等待方取消，系统仍应让 leader 跑完并落盘，让后续来源命中
   （L1 取消 → H 仍完成 → 收尾命中，`K_BIG` 全程只执行 1 次）。
4. **磁盘变慢、提交窗口拥塞的时段**：归并把 N 个来源的 N 次计算 +
   N 次写入压缩成 1 次计算 + 1 次写入，直接减少对紧张窗口和慢盘的
   压力；配合 `low_cap=W-reserve`，高优先级提交在任何时刻都有保留
   名额/优先调度（实测 H 在槽位释放时第一个获授）。
5. **低优先级后台来源**：它们没有紧截止期，预算 `b→∞`，在任何时段
   都应归并等待，不应发起重复或抢占窗口。

### 允许小规模重复适合

1. **任务属于“小规模”类别**（`C_s ≤ B`，如本例 80ms 的
   `K_SMALL`，`B=150ms`）：重复的 CPU/写入成本有硬上限，不会复制
   昂贵计算。
2. **归并等待已被取消且剩余预算内独立计算可完成**
   （`C_s ≤ b_rem`）：典型是交互来源的紧截止期；此时策略层才调用
   `cache.run_duplicate()`，并照常走暂存写入与优先级调度。
3. **等待瓶颈在非计算阶段**（durable 等待被慢盘/窗口排队拖住，
   `W_rem` 主导 `L_wait`）：重复以“计算即交付”绕过磁盘阶段
   （S1 在 t=410 的判定与实测）。若调用方可以接受非 durable 结果，
   默认的计算发布点本身就已经让普通等待方不受慢盘影响——因此这种
   重复主要服务于**显式要求 durable 又等不起**的场景。
4. **协调开销与执行成本同量级的超小任务 + 极短耐心**：直接执行比
   进入归并/超时状态机更简单；但等待预算应与任务成本匹配（见 4.2
   的反例：40ms 预算对 80ms 任务必然超时）。

### 不应使用小规模重复的时段

- 大任务计算窗的早/中段（`C ≫ B`）：重复既超规模上限，数学上也比
  已有 head start 的 leader 更晚交付；
- 剩余预算小于小任务成本时（`C_s > b_rem`）：重复也赶不上截止，
  应快速失败/返回旧缓存/排队重试；
- 提交窗口已被高优先级写入占满且重复来源是低优先级时：调度器会让
  它排队（配额 + 严格优先级），重复计算本身可以做，但重复写入不会
  也不应抢占高优先级提交。

---

## 6. 复现实验

```bash
# 单元/集成测试（48 个，约 4 秒；含两次叠加场景运行）
./scripts/run_tests.sh

# 打印本文件引用的完整时间线、判定表与检查结果
python3 scripts/run_demo.py

# 只看策略区间扫描的边界数值
PYTHONPATH=src python3 - <<'PY'
from taskcache.policy import sweep_regions, compress_intervals, WindowParams
p = WindowParams()
rows = sweep_regions(compute_ms=p.big_compute_ms, budget_ms=350,
                     dup_budget_ms=p.dup_budget_ms, start_ms=0, end_ms=1200,
                     step_ms=10, cache_committed_at_ms=1120)
print(compress_intervals(rows))
PY
```

调参入口：`WriteScheduler(max_window, reserve, low_cap, aging_delay)`
控制窗口与优先级保护；`TaskRequest(wait_timeout, cancel_event,
wait_durable, priority)` 控制来源的等待语义；`WindowParams /
classify_arrival(...)` 可按真实任务的 `C`、`D`、截止期重新标定
`B` 与等待预算。
