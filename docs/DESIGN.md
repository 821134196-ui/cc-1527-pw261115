# 设计说明：磁盘受限节点的点级保留指标代理

本文记录 `metric_agent` 的设计取舍、语义不变量与验证矩阵。
运行方式与实测结果见仓库根目录 [`README.md`](../README.md) 与
[`output/comparison_report.md`](../output/comparison_report.md)。

## 1. 问题与约束

边缘节点上的指标代理同时面对四件事：

1. **磁盘小**：原始 10 s 点全量留存不可持续，必须降采样；但降采样会把
   30 s 级尖峰稀释到桶均值之下（实测故障前尖峰所在 60 s 桶均值仅 **61.85%**，
   峰值 98；恢复后尖峰桶均值 **65.72%**，峰值 99，阈值均为 85）。
2. **故障证据不能丢**：故障前后的短尖峰、心跳、故障切换时刻附近的数据，
   恰恰是事后定位“故障与告警是否对应”的关键；心跳序列无法从均值重建。
3. **网络会断**：断网期间代理必须本地缓存，恢复后按同一套时间语义补送，
   且“缓存里有什么”必须等于“恢复告警看到什么”。
4. **时钟不可信、磁盘会满**：设备钟存在漂移与 NTP 回拨；节点根文件系统
   会被其他进程写满，代理自身的写路径必须能处理 ENOSPC 并留下审计。

硬约束：Python 3.11 标准库即可运行（评测环境无第三方包、无 pytest）。

## 2. 设计原则

- **一个时间定义**：全系统只有 `intervals.TimeGrid` 定义“桶/窗口/槽位”。
  缓存桶键、compaction 批次区间、告警窗口、心跳期望槽位全部从同一实例派生；
  `Agent` 把同一个 `bucket_grid` 对象同时交给 `RetentionStore` 与 `AlertEngine`
  （有单元测试用 `assertIs` 锁定）。缓存与告警不可能对“一分钟”有两种理解。
- **缺失不等于零**：没有观测的区间是 **gap**（未知/被丢），观测到值为 0
  是 **observed zero**。代码中用 `avg is None`、`zero_seen`、`CoverageMap`
  缺席索引三处显式表达，任何路径都不做零填充。
- **每次移除都可审计**：压缩折叠与配额驱逐都写 `DropLedger`（追加式 JSONL，
  位于配额管理的数据目录之外）；驱逐条目携带完整血缘 `source_seqs` 与
  真正失去最后表示的 `lost_seqs`；最终对账让每个输入 seq 恰好落入一个 disposition。
- **对照受控**：两种策略跑同一份记录、同一个网格、同一组桶（桶内容与字节数
  完全相同）、同一配额与磁盘参数；唯一变量是 hybrid 的点级保护Tier。
  因此两者的配额驱逐集合必然一致，差异可以严格归因于保留策略。
- **确定性**：场景由固定种子 LCG（`26111527`，取自任务编号 26.11/1527）
  生成，无随机墙钟；所有产物可重复生成。

## 3. 架构与数据流

```
scenario_records.jsonl (727 条: 720 样本 + 4 clock_anchor + 3 控制事件)
        │  Agent.process_record(rec)            [agent.py]
        ▼
ClockCorrector（按流顺序的锚点分段）── 规范毫秒时间轴 t
        │
        ├─ clock_anchor  → observe_sync() 打开新映射段
        ├─ network/disk  → ControlEvent 时间线；gateway 可用性；
        │                 disk_full marker 武装确定性 ENOSPC
        └─ sample        → Sample(t_dev, t=校正后)
                           │
                           ├─ all_samples（对账全集）
                           └─ raw/raw_spool.jsonl（ManagedFS，字节记账）
                                  │  追加失败(DiskFull) 或 恢复/收尾
                                  ▼
                        compact(reason)  [agent.py]
                          1. strategy.select_pinned(batch, events) → pinned seqs
                          2. 每样本 add_to_bucket()（60s 桶，血缘 seqs）
                          3. 选中样本 store.pin()（原生点级 Tier）
                          4. 截断 raw spool，先回收原始字节
                          5. 写 compaction 账本（lost_seqs=[]）
                          6. enforce_bucket_quota()：最旧桶先行驱逐，
                             逐桶写 quota_eviction 账本（lost = 血缘 − pinned）
                          7. store.persist()（buckets.json + pinned.jsonl，原子替换）
                                  │
              断网期间：gateway 不可用，flush 抛 NetworkUnavailable（不调用）
              t=1100 network up：compact(network_recovery) → flush(recovery)
                                  → evaluate_alerts() → 保存 recovery 快照
                                  ▼
                        MockGateway 批次 JSONL（后端实际收到的全量留存快照）
        收尾 finalize()：尾批 compact → persist → flush(final) → evaluate_alerts()
        对账 reconcile()：720 seq → pinned_raw / in_aggregate_bucket /
                           explicitly_dropped / unaccounted（恰好一次）
        对照 comparison.py：fixed 与 hybrid 各跑一遍 → 20 项 Check →
                           verification.json + comparison_report.md
```

## 4. 统一时间间隔语义

### 4.1 半开网格

`Interval [start_ms, end_ms)`：左闭右开，边界 `t == end` 属于下一个区间。
`TimeGrid(step_ms, origin_ms)` 的桶 `i = [origin + i·step, origin + (i+1)·step)`。
夹具原点 `GRID_ORIGIN_MS = 1_789_999_980_000` 同时被 10 s 与 60 s 整除，
因此原生槽位与降采样桶严格对齐，不存在“60 s 桶从奇数秒开始”的错位。

`intervals_between(start, end)` 覆盖 `[start, end)` 的规则是：
首桶取包含 `start` 的桶，末桶取包含 `end-1` 的桶——这保证了
`t=660..690` 的心跳缺口被精确表达为 `[T0+660s, T0+690s)` 三个 10 s 槽。

### 4.2 时钟漂移与回拨

设备钟模型：`canonical = ref_anchor + round((device_ts − node_anchor) / rate)`，
`rate` 是“设备毫秒/规范毫秒”（1.003 表示设备钟快 0.3%）。
`ClockCorrector` 维护按**流到达顺序**排列的分段，每个 `clock_anchor` 打开新段；
记录用处理时刻的当前段校正。场景中 t=850 s 发生 NTP 向后回拨 30 s 并把速率
改为 0.1% 快，回拨前后设备时间戳会重复；因为锚点记录在文件排序中先于
同一 true 秒的样本（`(true_s, order)` 排序，anchor order=0、事件 order=1、
样本 order=2），回放与真实带内同步流的语义一致。

实测：720 个样本校正误差最大 **0 ms**；不校正时有 **192** 个样本落入错误
60 s 桶，校正后为 0（`output/drift_check.json`，测试 `test_stream_order_matches_agent_replay`）。

## 5. Gap 与真零的三态模型

| 状态 | 数据结构表达 | 告警含义 |
|---|---|---|
| 观测到非零 | `BucketAccumulator.count>0`，`avg` 为数值，`zero_seen=False`（若全非零） | 正常/异常值 |
| 观测到真零 | `add(0.0)` 置 `zero_seen=True`，`avg=0.0` | 真实读数为 0（如 tx 无错误） |
| 缺样 gap | 桶/槽位不存在或 `CoverageMap.counts[idx]==0`；`avg is None` | 数据缺失，禁止补 0 |

关键场景：`net.tx_errors` 在 t=800 s 缺一条记录，其余 5 个槽都是显式 0。
恢复检查点中该桶为 `count=5, avg=0.0, zero_seen=true`，审计分类
`observed_zero_with_one_missing_native_slot`（C17，两策略一致）。
心跳在 t=660/670/680 s 三个槽无源记录，hybrid 凭 pinned 心跳重建
`CoverageMap`，直接报 `coverage/source_gap [660,690)`，并在消息中注明
“no zero-filling applied”。

## 6. 双层留存与配额

### 6.1 桶层（两策略相同）

每个 `(metric, 60s 区间)` 一个 `BucketRec`：`count/sum/min/max/last/zero_seen`
与 `source_seqs` 血缘集合。桶 JSON 是固定降采样的全部信息；
血缘仅用于丢弃审计与告警证据，不参与均值计算。

### 6.2 点级保护 Tier（仅 hybrid）

`AnomalyPreserving.select_pinned(batch, events)` 在每个 compaction 批次上
（此时故障时间线已知）计算保护窗口并返回要原生保留的 seq：

1. **全部 heartbeat 样本**——量极小（181 槽 × 1 条）且不可聚合重建。
2. **阈值越限簇 + 守卫带**：对 `cpu≥85`、`disk≥95`、`net.tx_errors≥5`
   的越限时间按 `cluster_gap_ms=30s` 聚簇；窗口
   `[首越限 − guard_pre(30s), min(末越限 + guard_post(60s), 首越限 + pinned_episode_max(120s))]`。
   加 cap 是为了不让 disk 在 480–1800 s 的持续临界把整个尾部都钉成点级
   （否则保护 Tier 会吃掉磁盘预算）；持续条件仍由桶 min/max/avg 覆盖。
3. **故障切换边界带**：`network down/up` 与 `disk full`  marker 前后各
   `boundary_band_ms=30s`，带内**所有指标**的样本都点级保留，覆盖“切换
   瞬间”的协同异常。
4. 窗口排序后合并相交/相邻区间；选择判定为闭区间
   `lo <= t <= hi`（守卫边缘样本确定保留，测试锁定边界）。

`FixedDownsample.select_pinned` 继承基类默认实现返回空集——策略接口统一，
`Agent.compact` 不再按策略名字符串分支。

### 6.3 配额驱逐与字节核算

- `RetentionStore.enforce_bucket_quota(quota_bytes, ...)` 在每次 compaction
  持久化**之前**运行：当桶 payload 的紧凑 JSON 字节数超过配额，就驱逐
  **全局最旧区间**的桶（跨 metric 按时间排序），直到满足配额或无桶可驱。
- 被驱逐桶的 `source_seqs` 写入账本 `source_seqs`；`lost_seqs = lineage −
  当前 pinned_seqs`——hybrid 中落在保护窗口的尖峰 seq 因此从丢失集合中扣除，
  且 pinned 文件本身从不参与配额循环。
- 字节核算有两层：`SimDisk` 是带容量与外部占用的模拟文件系统
  （`write` 超容量抛 `DiskFull` 并计数 `enospc_count`，失败写不动账）；
  `ManagedFS` 在真实目录上原子写（tmp + `os.replace`），重写先释放旧尺寸、
  追加按字节累加、重启扫描既有文件补记账。账本与网关批次直接写文件、
  不计入模拟数据盘（审计轨迹必须在压力之外存活）。
- 场景 t=640 s 的 `disk_event=full` 武装一个**确定性注入 ENOSPC**
  （下一条 raw 写入即抛 `DiskFull`），使压力路径在固定记录点被演练，
  而不依赖脆弱的容量调参；处理器执行 compact→回收 raw→重试，
  若仍失败再 compact 一次。默认 `replay` 参数（96 KiB 盘、12 KiB 配额）
  下 hybrid 还会在 t≈1790 s 因真实字节上限触发第二次压缩，同样被正确处理
  并完成对账（见 `tests` 与手工冒烟 `/tmp/replay-hybrid`）。

对照实验参数（`comparison.py`）调为配额 9000 B、模拟盘 192 KiB 容量/
96 KiB 外部占用（代理可用 headroom 96 KiB），使两种策略的驱逐轨迹一致且
注入 marker 是唯一的压力触发点。

## 7. 断网缓存与恢复检查点

- 断网 marker（t=400 s down / t=1100 s up）驱动 `MockGateway.available`；
  断网期间 `flush` 会抛 `NetworkUnavailable`，代理只写本地 spool 与桶/pinned。
- 恢复记录的处理顺序是刻意的：**先** `compact(network_recovery)`
  （把断网期批次折叠、选 pinned、执行配额驱逐并落盘），**再**
  `flush("recovery")`（网关收到的是压缩后 `store` 的完整 payload：
  桶 + pinned），**然后** `evaluate_alerts()` 并把当时的
  `buckets_payload()` 与 pinned 快照存入 `agent.recovery_store_snapshot`。
- 因此“恢复后告警”回答的是“后端恢复时实际收到的那份缓存能算出什么”，
  而不是用终态（可能已被滚动驱逐）重算。C13/C18 锁定：hybrid 恢复批次
  已含故障前尖峰 seq 122/126/130 与心跳缺口告警；fixed 恢复批次的
  CPU 桶键从 460 s 起，`[300,360)` 桶已在恢复压缩的配额驱逐中被显式删除
  （最早触发 rel=1100 s，C06 证明发生在恢复时刻之前/之时）。
- `finalize()` 做尾批压缩、最终 flush（若网关可用）与终态告警；
  两份告警分别落 `recovery_alerts_*.json` 与 `alerts_*.json`。

## 8. 丢弃审计与对账模型

`DropRecord`（JSONL，`sort_keys`，追加写）两类原因：

- `compaction`：raw 批次折叠进桶。`source_seqs` = 批次全部 seq，
  `lost_seqs=[]`——每条源记录仍有桶表示（或 pinned 表示）。
  `bytes_freed` 为回收的 raw 字节数。
- `quota_eviction`：一个桶被配额驱逐。`source_seqs` = 桶血缘；
  `lost_seqs` = 血缘中不在 pinned 集合的 seq（即失去最后表示的记录）；
  `bytes_freed` 为该桶 dict 的 JSON 字节数；区间为桶的精确半开区间。

`Agent.reconcile()` 对 `all_samples`（720 条，即审计全集）按优先级分类：

1. seq 在当前 pinned 集合 → `pinned_raw`；
2. seq 在当前存活桶血缘中 → `in_aggregate_bucket`；
3. seq 在账本 `all_lost_seqs()` → `explicitly_dropped`；
4. 其余 → `unaccounted`（必须为 0，否则 `fully_accounted=False`）。

对照运行的精确结果（确定性）：fixed `pinned=0 / bucket=250 / dropped=470`；
hybrid `pinned=376 / bucket=171 / dropped=173`；两策略各 82 条账本
（3 compaction + 79 eviction），驱逐区间与血缘相同，hybrid 救回
**297** 个序列（含 122/126/130、463/467/471、469）。

## 9. 告警引擎的分辨率与成因

`AlertEngine` 对每条 `Rule` 在留存 store 上取“当前可获得的最细分辨率”：

- **threshold 规则**：先在 pinned 点上做游程判定（相邻点间隔 > `cadence*1.5`
  断 run；`len(run) >= min_consecutive` 才告警），产出
  `resolution=point, cause=source_anomaly`，证据为精确 seq；
  再在桶 avg 上做相邻越限桶游程，产出 `resolution=bucket_avg` 发现；
  `_merge_same_rule` 合并重叠/相接的 point 与 bucket 发现（证据取并集、
  resolutions 记录两种来源），合并后的 episode 保留全部证据区间。
  固定策略没有 pinned，因此只能走桶 avg 路径——稀释与驱逐的后果直接
  体现在“零告警”而非被掩盖。
- **heartbeat_gap 规则**：
  - 若存在 pinned 心跳（hybrid）：用原生网格对
    `span_start + i·cadence` 的期望槽位做 `CoverageMap.missing_slots_at_times`，
    连续缺槽分组为半开区间，报 `resolution=coverage, cause=source_gap`。
  - 否则（fixed）：枚举跨度内全部 60 s 期望桶与存活桶键求差，对每个缺失
    游程调用 `ledger.evictions_overlapping(metric, start, end)`（半开重叠
    判定）join 账本：全部缺失桶有驱逐记录 → `retention_gap`（带
    `drop_refs`，这是**我方数据丢失通知**，不是节点故障证据）；
    全部无记录 → `source_gap`；混合 → `mixed_gap`。
- 告警按 `(start_ms, rule_id, end_ms)` 排序后分配 `A001…`，跨策略
  id 顺序稳定，便于报告对照。

这一 join 是“核对恢复后的告警”与“核对明确丢弃”两条线索的汇合点：
fixed 终态的心跳告警 `A001 retention_gap [0,1140)` 带 19 个账本引用，
人工可逐条跳到 `drop_ledger_fixed.jsonl` 查看被驱逐的桶与 seq。

## 10. 验证矩阵

| 层 | 内容 | 数量 |
|---|---|---|
| `tests/test_intervals.py` | 半开边界/重叠、网格对齐与 `intervals_between`、漂移分段（含回拨与流序）、累加器 None/zero_seen、CoverageMap、三态分类 | 18 |
| `tests/test_disk_ledger.py` | SimDisk ENOSPC 记账、ManagedFS 写/追加/重写/删除/重启扫描/逃逸守卫、账本 id 与重载、重叠语义、汇总 | 11 |
| `tests/test_retention_alerts.py` | 两策略 pin 选择（心跳/守卫带/有界持续簇/边界带）、配额驱逐血缘与 pinned 保护、point 游程与最小连续数、稀释不告警、心跳 source_gap、fixed 账本 join 三种成因 | 11 |
| `tests/test_scenario_e2e.py` | 夹具形状与 seq id（122/126/130、463/467/471、469）、确定性重生成、`run_comparison` 全量 20 检查、共享网格 `assertIs`、对账不变量、两策略头条告警、470/173/297/376 精确计数、产物文件、CLI 子进程 compare 与 scenario 生成 | 15 |
| 对照 harness `comparison.py` | C01–C19（C04 按策略各一条）共 **20** 项，写 `verification.json`，失败时 CLI 退出 1 | 20/20 |

一键复现：`./scripts/verify.sh`（或分别运行
`python3 -m unittest discover -s tests -v` 与
`python3 -m metric_agent.cli compare`）。

## 11. 边界与生产化说明

- 网关与磁盘是**确定性模拟**：`MockGateway` 把批次写成真实 JSONL 作为
  “后端收到什么”的证据；`SimDisk/ManagedFS` 提供真实字节记账与真实文件
  持久化，但容量是配置值。接入真实节点时，把 `MockGateway.receive` 换成
  真实 HTTP/本地 agent 上报即可，`Agent.process_record` 与全部留存/审计
  逻辑不变。
- 当前 `Agent` 面向“逐条记录的回放/采集流”，不内置调度循环；
  生产部署可由采集器按行调用 `process_record`，并在网络恢复/周期
  `finalize` 或新增的定时 tick 上触发 compact/flush/evaluate。
- `RetentionStore.load` 提供从 `store/buckets.json`、`pinned.jsonl`
  恢复状态的辅助方法；`DropLedger` 构造时自动重载既有 JSONL 并恢复编号，
  审计链跨进程连续。
- 保护窗口参数（守卫带宽、簇间隔、episode 上限、阈值）集中在
  `ProtectionPolicy`/`default_rules`，应按真实节点的尖峰时长与磁盘预算
  调整；对照实验的结论（稀释量级、救回序列数）对参数敏感但机制不变。
