# 磁盘受限节点指标代理：固定降采样 vs 按异常保留

面向磁盘受限边缘节点的指标代理（Python 3.11 **标准库 only**，无第三方依赖）。
普通指标折叠为 60 s 固定桶；故障前后的短尖峰与心跳以原生 10 s 分辨率点级保留；
断网缓存与告警计算**共用同一个半开时间网格**；缺样（gap）与真实零值严格区分；
每一次数据移除都写入带精确序列 id 的追加式审计账本。

仓库附带一条确定性记录（时钟漂移 + NTP 回拨 + 700 s 断网 + 本地满盘），
并用同一批记录对照运行两种留存策略，自动核对恢复后的告警与“哪些数据被明确丢弃”。

**当前状态：单元测试 55/55 通过；对照核对 20/20 通过（`output/verification.json`，CLI 退出码 0）。**

---

## 1. 需求与实现的对应

| 任务要求 | 实现位置 | 核对方式 |
|---|---|---|
| 磁盘受限，普通指标可降采样 | `retention.py` 60 s 桶（avg/min/max/last/count/lineage）+ `enforce_bucket_quota` 滚动驱逐最旧桶；`disk.py` 字节核算的 `SimDisk` + 真实落盘 `ManagedFS` | C04、C05；账本逐条记录驱逐 |
| 故障前后短尖峰、心跳不可被当普通数据丢掉 | `retention.AnomalyPreserving`：全部 heartbeat 点级保留；越限簇 ±守卫带；持续越限只保留有界 onset 窗口（120 s 上限）；断网/满盘切换 ±30 s 边界带；pinned 层永不被配额驱逐 | C07–C13、C18；`tests/test_retention_alerts.py` |
| 断网缓存与告警共享对时间间隔的定义 | `intervals.TimeGrid` 唯一网格；`Agent` 把**同一个** `bucket_grid` 实例注入 `RetentionStore` 与 `AlertEngine`，`native_grid` 同理 | 单元测试断言 `store.grid is agent.bucket_grid is engine.bucket_grid` |
| 区别掉样与真实为零，不得零填充 | 半开区间 `[start,end)`；`BucketAccumulator.avg is None` 直到首个观测、显式 `zero_seen`；`CoverageMap` 缺席索引即 gap；`classify_value_presence` 三态 | C17；`tests/test_intervals.py` |
| 有时钟漂移、断网、本地满盘的记录 | `scenario.py` 确定性生成器（LCG 种子 `26111527`）：4 条 `clock_anchor` 分段校正（含 t=850 s 回拨 30 s）、400–1100 s 断网、t=640 s 满盘 marker + 确定性 ENOSPC | C01–C03；漂移审计 0 ms 误差 |
| 固定降采样 vs 按异常保留对照 | `comparison.run_strategy` 同记录、同网格、同桶、同 9000 B 桶配额、同磁盘参数，仅策略不同 → 驱逐集合完全一致，差异只来自 pinned 层 | C05–C19；`output/comparison_report.md` |
| 核对恢复后的告警 | t=1100 s 网络恢复时先 compaction→flush→在**实际缓存快照**上评估告警，存 `recovery_alerts_*.json` 与 `recovery_store_snapshot` | C13、C16、C18 |
| 核对哪些数据已明确丢弃 | `ledger.DropLedger`（JSONL，追加式）：`compaction`（`lost_seqs=[]`）与 `quota_eviction`（精确 `source_seqs` 血缘 + `lost_seqs`）；`Agent.reconcile` 把 720 个样本 seq 恰好分一次类 | C04 两策略；`reconciliation_*.json`；55 个测试含 470/173/297 精确计数 |

## 2. 快速开始

```bash
# 环境：Python 3.11+，仅标准库；在仓库根目录 /workspace 下执行

# 一键：55 个 unittest + 20 项对照核对（生成 output/ 全部证据）
./scripts/verify.sh

# 或分步执行
python3 -m unittest discover -s tests -v          # 单元/集成测试
python3 -m metric_agent.cli compare --out output   # 双策略对照 + 报告 + 校验

# 单独重放某一种策略（产物在 --out 目录）
python3 -m metric_agent.cli replay --strategy hybrid --out /tmp/replay-hybrid
python3 -m metric_agent.cli replay --strategy fixed  --out /tmp/replay-fixed

# 可选：重新生成确定性夹具（仓库已附带生成结果）
python3 -m metric_agent.scenario scenarios/data
```

CLI `compare` 在任一核对失败时退出码为 1，可直接用于 CI。

## 3. 目录结构

```
metric_agent/
  intervals.py    # Interval 半开区间、TimeGrid 共享网格、ClockCorrector 漂移分段、
                  # BucketAccumulator（None avg / zero_seen）、CoverageMap、三态分类
  model.py        # Sample/Alert/Rule/ControlEvent/DropRecord、default_rules、
                  # ProtectionPolicy、AgentConfig
  disk.py         # SimDisk 容量/外部占用/ENOSPC 字节核算；ManagedFS 原子写+记账
  ledger.py       # DropLedger 追加式审计（重放恢复、区间重叠查询、汇总）
  retention.py    # BucketRec/RetentionStore（桶+pointwise pinned 层、配额驱逐）、
                  # FixedDownsample、AnomalyPreserving（窗口选择）、build_strategy
  alerts.py       # AlertEngine：point / bucket_avg / coverage 三种分辨率，
                  # source_anomaly / source_gap / retention_gap / mixed_gap 成因，
                  # 心跳缺口与账本 join，同规则 episode 合并
  agent.py        # Agent 编排：记录摄入→校正→raw spool→压力 compaction→
                  # 断网缓存→恢复 flush/告警→finalize→reconcile；MockGateway
  scenario.py     # 确定性夹具生成器 + ground truth + JSONL 读写
  comparison.py  # 双策略运行、漂移/零缺口/稀释审计、20 项 Check、中文报告渲染
  cli.py          # build-scenario | compare | replay
tests/            # 55 个 unittest：test_intervals / test_disk_ledger /
                  # test_retention_alerts / test_scenario_e2e
scripts/          # verify.sh（测试+对照）、replay.sh（单策略重放）
scenarios/data/   # scenario_records.jsonl（727 条）+ ground_truth.json
docs/DESIGN.md    # 设计说明：语义、数据流、驱逐优先级、审计模型、验证矩阵
output/           # 运行产物（报告、verification.json、告警、对账、账本、真实状态树）
```

## 4. 本次确定性运行的核对结论

> 以下数字由 `./scripts/verify.sh` 在本仓库代码上实测产生，重复运行字节级一致
> （夹具 PRNG 固定种子；策略与配额参数固定）。

**漂移校正（C01–C03）**：720 个样本校正后与 ground truth 最大误差 **0 ms**；
若不校正，**192** 个样本落入错误的 60 s 桶，校正后为 **0**。

**降采样稀释是数学事实（C19，`output/dilution_check.json`，用共享 `BucketAccumulator`
从真值样本计算，与桶后来是否被驱逐无关）**：

| 尖峰窗口 | 原生峰值 | 所在 60 s 桶均值 | 阈值 85 | 固定视角 |
|---|---|---|---|---|
| 故障前 t=300–320 s（86/98/91，seq 122/126/130） | 98 | **61.85%**（6 点） | 85 | 不告警 |
| 恢复后 t=1150–1170 s（91/99/94，seq 463/467/471） | 99 | **65.72%**（6 点） | 85 | 不告警 |

**恢复后 / 终态告警对照**（完整表见 `output/comparison_report.md` 第 3 节）：

| 告警 | fixed 终态 | hybrid 终态 | hybrid 恢复检查点(t=1100) |
|---|---|---|---|
| 故障前 CPU 尖峰 [300,330) | 无（桶被稀释且已被配额驱逐，`DROP-0023` 丢 seq 122/126/130） | ✅ `A001 point/source_anomaly`，证据恰为 {122,126,130} | ✅ 已含 |
| 恢复后 CPU 尖峰 [1150,1180) | 无 | ✅ `A005 point`，证据 {463,467,471} | （发生在恢复之后） |
| tx 突发峰值 seq 469（t=1160，值 7） | 桶均值 2 < 5，漏报 | ✅ `A006 point` 含 seq 469 | — |
| 心跳真实缺口 [660,690)（槽 660/670/680 无源） | 60 s 均值不可见；仅产生 `retention_gap` 数据丢失通知（终态 `A001` 带 19 个账本引用，恢复点 7 个） | ✅ `A003 coverage/source_gap`，三槽精确、不补零 | ✅ 已含 |
| 持续磁盘临界 t≥480（≥95%） | ✅ 恢复点 `[480,1140)` 桶均值告警（C16）；终态只剩尾部 `[1200,1860)` | ✅ 两个 episode `[480,770)` 与 `[1070,1860)`，point+bucket 合并覆盖 480 s  onset | ✅ `[480,1140)` |

**明确丢弃对账（C04、`output/reconciliation_*.json`、`output/drop_ledger_*.jsonl`）**：

| disposition（720 个样本 seq，每个恰好一次） | fixed | hybrid |
|---|---:|---:|
| `pinned_raw`（点级保留） | 0 | **376** |
| `in_aggregate_bucket`（仍在桶血缘中） | 250 | 171 |
| `explicitly_dropped`（账本 `lost_seqs` 权威集合） | **470** | **173** |
| `unaccounted` | 0 | 0 |

两策略的桶字节数相同、配额相同，因此 **79 条 `quota_eviction` 条目与驱逐区间/血缘完全一致**
（各 82 条账本 = 3 条 compaction + 79 条驱逐）；hybrid 的 pinned 层把其中
**297 个本会失去最后表示的序列救回**（470 − 173 = 297，含两组 CPU 尖峰与 tx 峰值）。
每条驱逐都可在 JSONL 中按 `drop_id / metric / 区间 / source_seqs / lost_seqs / bytes_freed` 审计；
compaction 只做折叠，`lost_seqs=[]`（原始记录进入桶血缘）。

**真零 vs 缺样（C17）**：t=800 s 的 `net.tx_errors` 缺一条原生记录，其余 5 个槽均为显式 0；
恢复快照中该 60 s 桶 `count=5, avg=0.0, zero_seen=true`，分类为
`observed_zero_with_one_missing_native_slot`——既没有把缺槽补成 0，也没有把真实 0 当成缺口。

## 5. 产物

- `output/comparison_report.md` — 六节中文对照报告（场景、共享语义、两策略结果、对照表、20 项清单、复现）
- `output/verification.json` — 20 项检查的 expected/actual 机器可读结果
- `output/drift_check.json` / `output/zero_gap_check.json` / `output/dilution_check.json`
- `output/alerts_{fixed,hybrid}.json`、`output/recovery_alerts_{fixed,hybrid}.json`
- `output/reconciliation_{fixed,hybrid}.json`、`output/drop_ledger_{fixed,hybrid}.jsonl`、`output/gateway_{fixed,hybrid}.json`
- `output/artifacts/<strategy>/` — 真实状态树：`data/store/buckets.json`、`data/store/pinned.jsonl`、
  `data/raw/raw_spool.jsonl`、`ledger/drop_ledger.jsonl`、`gateway/BATCH-*.json` + `deliveries.jsonl`、`events.jsonl`

## 6. 作为库 / 接入真实采集

`Agent` 是流式编排器，不依赖任何后台守护进程：

```python
from metric_agent.model import AgentConfig
from metric_agent.agent import Agent
from metric_agent.scenario import GRID_ORIGIN_MS

agent = Agent(AgentConfig(strategy="hybrid", state_dir="/var/lib/metric-agent"),
              grid_origin_ms=GRID_ORIGIN_MS)
for line in open("records.jsonl", encoding="utf-8"):
    agent.process_record(json.loads(line))   # 真实部署中逐采集记录调用
summary = agent.finalize()                    # 尾批 compaction + 最终 flush + 告警
print(agent.reconcile()["counts"])            # 720 序列级去向对账
```

可调参数见 `model.AgentConfig`（桶/原生步长、`aggregate_quota_bytes`、磁盘容量与外部占用、
`ProtectionPolicy` 守卫带宽/簇间隔/episode 上限/保护阈值、`default_rules()`）。
对照实验使用的压力参数在 `comparison.py` 顶部（配额 9000 B、模拟盘 192 KiB / 外部占用 96 KiB）。

设计细节与取舍见 **[`docs/DESIGN.md`](docs/DESIGN.md)**。
