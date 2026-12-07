# 磁盘受限节点指标代理：固定降采样 vs 按异常保留 — 对照核对报告

场景 `drift-outage-diskfull-v1`；记录数 727；原生采样 10s，降采样桶 60s；时间原点 `1789999980000`。

**核对结果：✅ ALL CHECKS PASSED（20/20）**

## 1. 场景中注入的三类运行条件

- **时钟漂移 + 回拨**：设备钟先快 0.3%（+5s 偏移），t=850s 发生 NTP 回拨 30s 并改为快 0.1%；4 条 `clock_anchor` 记录用于分段校正。
- **断网**：t=400s 至 1100s 网关不可达，代理本地缓存，t=1100s 恢复并 flush。
- **本地满盘**：t=640s 的 `disk_event=full` 触发确定性 ENOSPC 压力路径，代理执行 compaction + 配额驱逐并写审计。
- **故障前后短尖峰**：t=300–320s CPU 86/98/91（故障前）；t=1150–1170s CPU 91/99/94 且 `net.tx_errors` 3/7/2（恢复后）。
- **心跳缺口与真零**：`node.heartbeat` 在 t=660/670/680s 三个槽位无源记录（真实缺口）；`net.tx_errors` 其余时刻均为显式 0，且 t=800s 该指标缺一条记录。

## 2. 共享时间间隔语义

缓存桶键、compaction 批次、告警窗口与心跳槽位全部由同一个 `TimeGrid(step, origin)` 定义（`metric_agent/intervals.py`）；`Agent` 把**同一个** `bucket_grid` 实例传给 `RetentionStore` 与 `AlertEngine`。半开区间 `[start,end)`；无观测的桶/槽是 **gap**，绝不补 0；值为 0 的观测是 `observed_zero`。时钟先经 `ClockCorrector` 按锚点分段校正到规范时间轴，再进入网格。

漂移校正核对：720 个样本最大校正误差 **0 ms**；不校正时 **192** 个样本落入错误 60s 桶，校正后误桶数 **0**。

## 3. 策略 `fixed` 运行结果

### 3.1 恢复后（end-of-replay 全量保留数据）告警

| id | rule | resolution | cause | interval (rel) | evidence seqs | ledger refs |
|---|---|---|---|---|---|---|
| A001 | heartbeat_missing | bucket_avg | retention_gap | 0s–1140s | — (0) | DROP-0006,DROP-0010,DROP-0014,DROP-0018… (19) |
| A002 | disk_critical | bucket_avg | source_anomaly | 1200s–1860s | 484,488,492,496,500,504,508,512… (61) | — (0) |

### 3.2 网络恢复检查点（t=1100s flush 时，缓存中实际保留的数据）告警

| id | rule | resolution | cause | interval (rel) | evidence seqs | ledger refs |
|---|---|---|---|---|---|---|
| A001 | heartbeat_missing | bucket_avg | retention_gap | 0s–420s | — (0) | DROP-0006,DROP-0010,DROP-0014,DROP-0018… (7) |
| A002 | disk_critical | bucket_avg | source_anomaly | 480s–1140s | 196,200,204,208,212,216,220,224… (62) | — (0) |

### 3.3 缓存 / 磁盘 / 审计

- 磁盘模拟：容量 196608 B，外部占用 98304 B，代理数据占用 11543 B，剩余 86761 B；ENOSPC 处理次数 1（含 marker 注入）。
- 留存：桶记录 45 条（桶区 8950 B，配额 9000 B）；点级保护点 0 个（保护区分 0 B）。
- 账本：82 条；compaction: 3 条 / 覆盖 720 源记录 / 最终丢失 0 源序列 / 释放 104866 B; quota_eviction: 79 条 / 覆盖 470 源记录 / 最终丢失 470 源序列 / 释放 13124 B
- 对账：总样本 720， disposition={'pinned_raw': 0, 'in_aggregate_bucket': 250, 'explicitly_dropped': 470, 'unaccounted': 0}；完全对账=True。
- Flush 批次：[('recovery', 45, 0), ('final', 45, 0)]

### 3.4 明确丢弃明细（quota_eviction，前 60 条；全量见 JSONL）

| drop_id | metric | interval (rel) | source seqs | lost seqs | bytes |
|---|---|---|---|---|---|
| DROP-0003 | cpu.usage_pct | 0s–60s | 6 | 6 | 169 |
| DROP-0004 | disk.used_pct | 0s–60s | 6 | 6 | 169 |
| DROP-0005 | net.tx_errors | 0s–60s | 6 | 6 | 152 |
| DROP-0006 | node.heartbeat | 0s–60s | 6 | 6 | 152 |
| DROP-0007 | cpu.usage_pct | 60s–120s | 6 | 6 | 171 |
| DROP-0008 | disk.used_pct | 60s–120s | 6 | 6 | 171 |
| DROP-0009 | net.tx_errors | 60s–120s | 6 | 6 | 154 |
| DROP-0010 | node.heartbeat | 60s–120s | 6 | 6 | 154 |
| DROP-0011 | cpu.usage_pct | 120s–180s | 6 | 6 | 171 |
| DROP-0012 | disk.used_pct | 120s–180s | 6 | 6 | 171 |
| DROP-0013 | net.tx_errors | 120s–180s | 6 | 6 | 154 |
| DROP-0014 | node.heartbeat | 120s–180s | 6 | 6 | 154 |
| DROP-0015 | cpu.usage_pct | 180s–240s | 6 | 6 | 158 |
| DROP-0016 | disk.used_pct | 180s–240s | 6 | 6 | 171 |
| DROP-0017 | net.tx_errors | 180s–240s | 6 | 6 | 154 |
| DROP-0018 | node.heartbeat | 180s–240s | 6 | 6 | 154 |
| DROP-0019 | cpu.usage_pct | 240s–300s | 6 | 6 | 177 |
| DROP-0020 | disk.used_pct | 240s–300s | 6 | 6 | 176 |
| DROP-0021 | net.tx_errors | 240s–300s | 6 | 6 | 160 |
| DROP-0022 | node.heartbeat | 240s–300s | 6 | 6 | 160 |
| DROP-0023 | cpu.usage_pct | 300s–360s | 6 | 6 | 178 |
| DROP-0024 | disk.used_pct | 300s–360s | 6 | 6 | 177 |
| DROP-0025 | net.tx_errors | 300s–360s | 6 | 6 | 160 |
| DROP-0026 | node.heartbeat | 300s–360s | 6 | 6 | 160 |
| DROP-0027 | cpu.usage_pct | 360s–420s | 6 | 6 | 177 |
| DROP-0028 | disk.used_pct | 360s–420s | 6 | 6 | 177 |
| DROP-0029 | net.tx_errors | 360s–420s | 6 | 6 | 160 |
| DROP-0030 | node.heartbeat | 360s–420s | 6 | 6 | 160 |
| DROP-0031 | cpu.usage_pct | 420s–480s | 6 | 6 | 177 |
| DROP-0032 | disk.used_pct | 420s–480s | 6 | 6 | 177 |
| DROP-0033 | net.tx_errors | 420s–480s | 6 | 6 | 160 |
| DROP-0035 | node.heartbeat | 420s–480s | 6 | 6 | 160 |
| DROP-0036 | cpu.usage_pct | 480s–540s | 6 | 6 | 177 |
| DROP-0037 | disk.used_pct | 480s–540s | 6 | 6 | 177 |
| DROP-0038 | net.tx_errors | 480s–540s | 6 | 6 | 160 |
| DROP-0039 | node.heartbeat | 480s–540s | 6 | 6 | 160 |
| DROP-0040 | cpu.usage_pct | 540s–600s | 6 | 6 | 178 |
| DROP-0041 | disk.used_pct | 540s–600s | 6 | 6 | 177 |
| DROP-0042 | net.tx_errors | 540s–600s | 6 | 6 | 160 |
| DROP-0043 | node.heartbeat | 540s–600s | 6 | 6 | 160 |
| DROP-0044 | cpu.usage_pct | 600s–660s | 6 | 6 | 177 |
| DROP-0045 | disk.used_pct | 600s–660s | 6 | 6 | 178 |
| DROP-0046 | net.tx_errors | 600s–660s | 6 | 6 | 160 |
| DROP-0047 | node.heartbeat | 600s–660s | 6 | 6 | 160 |
| DROP-0048 | cpu.usage_pct | 660s–720s | 6 | 6 | 177 |
| DROP-0049 | disk.used_pct | 660s–720s | 6 | 6 | 177 |
| DROP-0050 | net.tx_errors | 660s–720s | 6 | 6 | 160 |
| DROP-0051 | node.heartbeat | 660s–720s | 3 | 3 | 145 |
| DROP-0052 | cpu.usage_pct | 720s–780s | 6 | 6 | 177 |
| DROP-0053 | disk.used_pct | 720s–780s | 6 | 6 | 164 |
| DROP-0054 | net.tx_errors | 720s–780s | 6 | 6 | 160 |
| DROP-0055 | node.heartbeat | 720s–780s | 6 | 6 | 160 |
| DROP-0056 | cpu.usage_pct | 780s–840s | 6 | 6 | 165 |
| DROP-0057 | disk.used_pct | 780s–840s | 6 | 6 | 177 |
| DROP-0058 | net.tx_errors | 780s–840s | 5 | 5 | 155 |
| DROP-0059 | node.heartbeat | 780s–840s | 6 | 6 | 160 |
| DROP-0060 | cpu.usage_pct | 840s–900s | 6 | 6 | 177 |
| DROP-0061 | disk.used_pct | 840s–900s | 6 | 6 | 177 |
| DROP-0062 | net.tx_errors | 840s–900s | 6 | 6 | 160 |
| DROP-0063 | node.heartbeat | 840s–900s | 6 | 6 | 160 |
| … | | | 19 more entries in `drop_ledger_fixed.jsonl` | | |

## 3. 策略 `hybrid` 运行结果

### 3.1 恢复后（end-of-replay 全量保留数据）告警

| id | rule | resolution | cause | interval (rel) | evidence seqs | ledger refs |
|---|---|---|---|---|---|---|
| A001 | cpu_spike | point | source_anomaly | 300s–330s | 122,126,130 (3) | — (0) |
| A002 | disk_critical | point | source_anomaly | 480s–770s | 196,200,204,208,212,216,220,224… (29) | — (0) |
| A003 | heartbeat_missing | coverage | source_gap | 660s–690s | — (0) | — (0) |
| A004 | disk_critical | point | source_anomaly | 1070s–1860s | 431,435,439,444,448,452,456,460… (74) | — (0) |
| A005 | cpu_spike | point | source_anomaly | 1150s–1180s | 463,467,471 (3) | — (0) |
| A006 | tx_errors_burst | point | source_anomaly | 1160s–1170s | 469 (1) | — (0) |

### 3.2 网络恢复检查点（t=1100s flush 时，缓存中实际保留的数据）告警

| id | rule | resolution | cause | interval (rel) | evidence seqs | ledger refs |
|---|---|---|---|---|---|---|
| A001 | cpu_spike | point | source_anomaly | 300s–330s | 122,126,130 (3) | — (0) |
| A002 | disk_critical | point | source_anomaly | 480s–1140s | 196,200,204,208,212,216,220,224… (62) | — (0) |
| A003 | heartbeat_missing | coverage | source_gap | 660s–690s | — (0) | — (0) |

### 3.3 缓存 / 磁盘 / 审计

- 磁盘模拟：容量 196608 B，外部占用 98304 B，代理数据占用 72235 B，剩余 26069 B；ENOSPC 处理次数 1（含 marker 注入）。
- 留存：桶记录 45 条（桶区 8950 B，配额 9000 B）；点级保护点 376 个（保护区分 60692 B）。
- 账本：82 条；compaction: 3 条 / 覆盖 720 源记录 / 最终丢失 0 源序列 / 释放 104866 B; quota_eviction: 79 条 / 覆盖 470 源记录 / 最终丢失 173 源序列 / 释放 13124 B
- 对账：总样本 720， disposition={'pinned_raw': 376, 'in_aggregate_bucket': 171, 'explicitly_dropped': 173, 'unaccounted': 0}；完全对账=True。
- Flush 批次：[('recovery', 45, 263), ('final', 45, 376)]

### 3.4 明确丢弃明细（quota_eviction，前 60 条；全量见 JSONL）

| drop_id | metric | interval (rel) | source seqs | lost seqs | bytes |
|---|---|---|---|---|---|
| DROP-0003 | cpu.usage_pct | 0s–60s | 6 | 6 | 169 |
| DROP-0004 | disk.used_pct | 0s–60s | 6 | 6 | 169 |
| DROP-0005 | net.tx_errors | 0s–60s | 6 | 6 | 152 |
| DROP-0006 | node.heartbeat | 0s–60s | 6 | 0 | 152 |
| DROP-0007 | cpu.usage_pct | 60s–120s | 6 | 6 | 171 |
| DROP-0008 | disk.used_pct | 60s–120s | 6 | 6 | 171 |
| DROP-0009 | net.tx_errors | 60s–120s | 6 | 6 | 154 |
| DROP-0010 | node.heartbeat | 60s–120s | 6 | 0 | 154 |
| DROP-0011 | cpu.usage_pct | 120s–180s | 6 | 6 | 171 |
| DROP-0012 | disk.used_pct | 120s–180s | 6 | 6 | 171 |
| DROP-0013 | net.tx_errors | 120s–180s | 6 | 6 | 154 |
| DROP-0014 | node.heartbeat | 120s–180s | 6 | 0 | 154 |
| DROP-0015 | cpu.usage_pct | 180s–240s | 6 | 6 | 158 |
| DROP-0016 | disk.used_pct | 180s–240s | 6 | 6 | 171 |
| DROP-0017 | net.tx_errors | 180s–240s | 6 | 6 | 154 |
| DROP-0018 | node.heartbeat | 180s–240s | 6 | 0 | 154 |
| DROP-0019 | cpu.usage_pct | 240s–300s | 6 | 3 | 177 |
| DROP-0020 | disk.used_pct | 240s–300s | 6 | 3 | 176 |
| DROP-0021 | net.tx_errors | 240s–300s | 6 | 3 | 160 |
| DROP-0022 | node.heartbeat | 240s–300s | 6 | 0 | 160 |
| DROP-0023 | cpu.usage_pct | 300s–360s | 6 | 0 | 178 |
| DROP-0024 | disk.used_pct | 300s–360s | 6 | 0 | 177 |
| DROP-0025 | net.tx_errors | 300s–360s | 6 | 0 | 160 |
| DROP-0026 | node.heartbeat | 300s–360s | 6 | 0 | 160 |
| DROP-0027 | cpu.usage_pct | 360s–420s | 6 | 0 | 177 |
| DROP-0028 | disk.used_pct | 360s–420s | 6 | 0 | 177 |
| DROP-0029 | net.tx_errors | 360s–420s | 6 | 0 | 160 |
| DROP-0030 | node.heartbeat | 360s–420s | 6 | 0 | 160 |
| DROP-0031 | cpu.usage_pct | 420s–480s | 6 | 1 | 177 |
| DROP-0032 | disk.used_pct | 420s–480s | 6 | 1 | 177 |
| DROP-0033 | net.tx_errors | 420s–480s | 6 | 1 | 160 |
| DROP-0035 | node.heartbeat | 420s–480s | 6 | 0 | 160 |
| DROP-0036 | cpu.usage_pct | 480s–540s | 6 | 0 | 177 |
| DROP-0037 | disk.used_pct | 480s–540s | 6 | 0 | 177 |
| DROP-0038 | net.tx_errors | 480s–540s | 6 | 0 | 160 |
| DROP-0039 | node.heartbeat | 480s–540s | 6 | 0 | 160 |
| DROP-0040 | cpu.usage_pct | 540s–600s | 6 | 0 | 178 |
| DROP-0041 | disk.used_pct | 540s–600s | 6 | 0 | 177 |
| DROP-0042 | net.tx_errors | 540s–600s | 6 | 0 | 160 |
| DROP-0043 | node.heartbeat | 540s–600s | 6 | 0 | 160 |
| DROP-0044 | cpu.usage_pct | 600s–660s | 6 | 0 | 177 |
| DROP-0045 | disk.used_pct | 600s–660s | 6 | 0 | 178 |
| DROP-0046 | net.tx_errors | 600s–660s | 6 | 0 | 160 |
| DROP-0047 | node.heartbeat | 600s–660s | 6 | 0 | 160 |
| DROP-0048 | cpu.usage_pct | 660s–720s | 6 | 0 | 177 |
| DROP-0049 | disk.used_pct | 660s–720s | 6 | 0 | 177 |
| DROP-0050 | net.tx_errors | 660s–720s | 6 | 0 | 160 |
| DROP-0051 | node.heartbeat | 660s–720s | 3 | 0 | 145 |
| DROP-0052 | cpu.usage_pct | 720s–780s | 6 | 1 | 177 |
| DROP-0053 | disk.used_pct | 720s–780s | 6 | 1 | 164 |
| DROP-0054 | net.tx_errors | 720s–780s | 6 | 1 | 160 |
| DROP-0055 | node.heartbeat | 720s–780s | 6 | 0 | 160 |
| DROP-0056 | cpu.usage_pct | 780s–840s | 6 | 6 | 165 |
| DROP-0057 | disk.used_pct | 780s–840s | 6 | 6 | 177 |
| DROP-0058 | net.tx_errors | 780s–840s | 5 | 5 | 155 |
| DROP-0059 | node.heartbeat | 780s–840s | 6 | 0 | 160 |
| DROP-0060 | cpu.usage_pct | 840s–900s | 6 | 6 | 177 |
| DROP-0061 | disk.used_pct | 840s–900s | 6 | 6 | 177 |
| DROP-0062 | net.tx_errors | 840s–900s | 6 | 6 | 160 |
| DROP-0063 | node.heartbeat | 840s–900s | 6 | 0 | 160 |
| … | | | 19 more entries in `drop_ledger_hybrid.jsonl` | | |

## 4. 两种策略的关键对照结论

| 核对项 | 固定降采样 fixed | 按异常保留 hybrid |
|---|---|---|
| 故障前 CPU 尖峰 (t=300–320) | 60s 桶均值 **61.85%**（6 点，峰值 98.0）< 85 阈值，稀释数学成立（C19）；含该尖峰的桶随后被配额驱逐，seq [122, 126, 130] 进入 `lost_seqs`（C05/C06） | 尖峰窗口点级保留，seq [122, 126, 130] 全部 pinned，告警证据精确到 seq（C07/C08） |
| 恢复后 CPU 尖峰 (t=1150–1170) | 60s 桶均值 **65.72%**（6 点，峰值 99.0）< 85，无告警（C14/C19） | 点级告警，证据 seq [463, 467, 471]（C09） |
| 心跳 660–690s 三槽缺口 | 60s 均值视图看不到 30s 孔洞；被驱逐的旧心跳桶只产生 `retention_gap` 数据丢失通知（带 ledger refs，C15） | 10s 槽位覆盖检查直接报 `source_gap` [660s,690s)（C10） |
| 持续磁盘临界 (t≥480) | 桶均值仍超 95，恢复检查点即告警（C16）；终态证据随滚动驱逐只余尾部 |  onset 点级窗口 + 桶证据合并，覆盖 480s 起（C12） |
| tx 错误突发 (t=1160, 值 7) | 60s 均值=2 < 阈值 5，漏报 | 点级保留峰值 seq 469，告警（C11） |
| 真零 vs 缺样 (t=800 缺 tx) | 桶 count=5、avg=0、`zero_seen=true`（C17） | 同左 |
| 明确丢弃总量 | 最终 470 个源序列被驱逐丢失，250 个仍在桶中 | 173 个丢失；376 个点级保留（其中 297 个本会被驱逐的序列由 pinned 层救回） |

## 5. 验证检查清单

| ID | 检查 | 结果 | 说明 |
|---|---|---|---|
| C01 | scenario record trace loaded | ✅ | 727 records (720 samples + 7 control/anchor) |
| C02 | drift correction aligns every sample to ground truth | ✅ | max correction error 0 ms over 720 samples |
| C03 | clock drift would mis-bucket uncorrected timestamps | ✅ | uncorrected mis-buckets=192; after correction=0 |
| C04-fixed | fixed: every metric seq accounted | ✅ | counts={'pinned_raw': 0, 'in_aggregate_bucket': 250, 'explicitly_dropped': 470, 'unaccounted': 0} |
| C04-hybrid | hybrid: every metric seq accounted | ✅ | counts={'pinned_raw': 376, 'in_aggregate_bucket': 171, 'explicitly_dropped': 173, 'unaccounted': 0} |
| C05 | fixed: pre-failure spike bucket explicitly evicted under disk pressure | ✅ | eviction entries for cpu [1790000280000,1790000340000): 1; pre spike seqs [122, 126, 130] lost=[122, 126, 130]; trigger times rel=[1100000] |
| C06 | fixed: pre-spike drop happened at/before network recovery | ✅ | earliest trigger rel=1100000 ms; recovery rel=1100000 ms |
| C07 | hybrid: pre-failure spike kept pointwise (not dropped) | ✅ | pre seqs pinned=[122, 126, 130]; pre seqs in ledger lost=[] |
| C08 | hybrid alerts PRE-failure CPU spike with exact evidence | ✅ | cpu_spike pre alerts=[(300000, [122, 126, 130], 'point')] |
| C09 | hybrid alerts POST-recovery CPU spike with exact evidence | ✅ | cpu_spike post alerts=[(1150000, [463, 467, 471])] |
| C10 | hybrid detects the real heartbeat slot gap (660-690s), not zero-fill | ✅ | heartbeat alerts=[(660000, 690000, 'source_gap')] |
| C11 | hybrid alerts the tx error burst via retained point | ✅ | tx alerts evidence=[[469]] |
| C12 | hybrid disk-critical alert covers the 480s onset | ✅ | disk alerts=[(480000, 770000, 'point'), (1070000, 1860000, 'point')] |
| C13 | hybrid recovery checkpoint already carries pre-spike + heartbeat gap | ✅ | recovery rules=[('cpu_spike', 'source_anomaly', 300000), ('disk_critical', 'source_anomaly', 480000), ('heartbeat_missing', 'source_gap', 660000)] |
| C14 | fixed downsampling misses BOTH short CPU spikes (avg dilution + eviction) | ✅ | final cpu alerts=0; recovery cpu alerts=0; pre bucket avg=None |
| C15 | fixed cannot see the 30s heartbeat hole at 60s avg resolution; its heartbeat gaps are classified as our own eviction | ✅ | source-gap alerts=0; retention-gap alerts=[(0, 1140000, ['DROP-0006', 'DROP-0010', 'DROP-0014', 'DROP-0018', 'DROP-0022', 'DROP-0026', 'DROP-0030', 'DROP-0035', 'DROP-0039', 'DROP-0043', 'DROP-0047', 'DROP-0051', 'DROP-0055', 'DROP-0059', 'DROP-0063', 'DROP-0067', 'DROP-0071', 'DROP-0075', 'DROP-0079'])] |
| C16 | fixed still alerts the SUSTAINED disk condition at recovery | ✅ | fixed recovery disk=[(480000, 1140000, 'bucket_avg')] |
| C17 | true zero stays distinct from missing slot (tx bucket at t=800 gap) | ✅ | fixed=observed_zero_with_one_missing_native_slot count=5 avg=0.0; hybrid count=5 avg=0.0 |
| C19 | plain 60s averaging mathematically hides both spikes below threshold | ✅ | pre bucket avg=61.85 (peak 98.0); post bucket avg=65.72 (peak 99.0); threshold=85; bucket counts 6/6 |
| C18 | recovery delivery: hybrid ships pre-spike raw points; fixed has no pre-spike bucket (evicted) | ✅ | hybrid recovery pinned contains pre=[122, 126, 130]; fixed recovery cpu bucket keys=['1790000460000-1790000520000', '1790000520000-1790000580000', '1790000580000-1790000640000', '1790000640000-1790000700000', '1790000700000-1790000760000', '1790000760000-1790000820000', '1790000820000-1790000880000', '1790000880000-1790000940000', '1790000940000-1790001000000', '1790001000000-1790001060000', '1790001060000-1790001120000'] |

## 6. 复现

```bash
python3 -m metric_agent.scenario scenarios/data   # 重新生成确定性记录（可选，仓库已含）
python3 -m metric_agent.cli compare --records scenarios/data/scenario_records.jsonl --truth scenarios/data/ground_truth.json --out output
python3 -m unittest discover -s tests -v
```

产物：`output/comparison_report.md`、`output/verification.json`、`output/alerts_{fixed,hybrid}.json`、`output/recovery_alerts_{fixed,hybrid}.json`、`output/drop_ledger_{fixed,hybrid}.jsonl`、`output/reconciliation_{fixed,hybrid}.json`、`output/drift_check.json`、`output/zero_gap_check.json`、`output/dilution_check.json`、`output/artifacts/<strategy>/`（真实缓存文件、账本、网关批次）。
