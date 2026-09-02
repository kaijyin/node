# Peer 稳态延迟分析

`analyze_peer_latency.py` 将 `node_abci_peer_sessions` 记录的 live ABCI peer
session，按高度区间关联到 `node_fast_block_times`，统计不同 peer 在节点接近
同步时的延迟分布。

## 指标口径

```text
ingress latency = begin_block_wall_time - block_time
apply latency = apply_duration
completion latency = ingress latency + apply latency
```

默认仅把 `ingress latency <= 2 秒` 的区块纳入稳态分布。这样可以排除大部分
节点追历史块的阶段，但该指标仍不是纯网络 RTT：它还包含 peer 发送、节点本地
排队和时钟偏差。

session 的归属规则与 peer recorder 文档一致：从当前 session 的
`first_height` 开始，到下一 session 的 `first_height - 1`。若多个 session
具有相同 `first_height`，最后建立的 session 获得该高度，之前的 session 为
零区块区间。

## 直接运行

从仓库任意目录运行均可；默认会自动使用 `/home/ec2-user/hl/node/data`：

```bash
python3 /home/ec2-user/hl/node/peer_latency/analysis/analyze_peer_latency.py
```

程序默认把顺序读取限制为 25 MiB/s，避免与在线节点争满磁盘。可按 UTC 日期
限制分析范围：

```bash
python3 /home/ec2-user/hl/node/peer_latency/analysis/analyze_peer_latency.py \
  --start-date 20260902 \
  --end-date 20260902
```

调整稳态阈值和控制台最小样本数：

```bash
python3 /home/ec2-user/hl/node/peer_latency/analysis/analyze_peer_latency.py \
  --sync-threshold-seconds 2 \
  --min-stable-samples 100
```

把完整机器可读结果写为 JSON 和 CSV：

```bash
python3 /home/ec2-user/hl/node/peer_latency/analysis/analyze_peer_latency.py \
  --output-dir /home/ec2-user/hl/node/peer_latency/results/historical
```

输出文件：

- `peer_latency_summary.json`：覆盖范围、统计配置、每个 peer 的全量及稳态分布。
- `peer_latency_near_sync.csv`：便于长期追加到监控或导入 notebook 的扁平表。

JSON 直接输出到 stdout：

```bash
python3 /home/ec2-user/hl/node/peer_latency/analysis/analyze_peer_latency.py \
  --format json --quiet
```

其他常用参数：

- `--start-height` / `--end-height`：进一步限制高度。
- `--quantile-bin-ms`：分位数直方图精度，默认 `0.1ms`，最大舍入误差
  `0.05ms`。直方图使内存占用不随稳态区块数线性增长。
- `--read-mbps 0`：关闭读取限速，仅建议节点不在线时使用。
- `--data-dir`：覆盖 node 数据根目录。
- `--peer-sessions-dir` / `--fast-block-times-dir`：分别覆盖两个输入目录。

当前日期文件可能仍在追加。程序启动时会捕获最后一条完整 fast-block 记录作为
固定截止高度，因此单次报告内部的统计窗口是一致的；文件末尾尚未写完的 JSON
行会被安全忽略。

## 测试

```bash
python3 -m unittest \
  /home/ec2-user/hl/node/peer_latency/analysis/test_analyze_peer_latency.py
```
