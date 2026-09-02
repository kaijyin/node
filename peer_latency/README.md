# Node peer latency 自动实验

`run_peer_latency_experiment.py` 会重复部署 Hyperliquid node，识别本轮实际承担
live ABCI 数据的 peer，等待 node 追到稳态，再采集固定时长的 `node_ingress`
分布。默认每个 peer 正式采样 1 小时，成功记录 10 个不同 peer 后停止，因此
正式采样时间至少 10 小时。

## 默认实验口径

一次成功实验按以下状态推进：

1. 执行 `/home/ec2-user/hl/node/deploy_node.sh`，强制重新创建 node 及相关服务。
2. 从 `node_abci_peer_sessions` 等待本次部署后的 live ABCI peer。
3. 要求同一 peer 连续 60 秒的样本全部满足 `node_ingress <= 500ms`，至少
   30 个样本，且相邻样本不得中断超过 5 秒。
4. `deploy_node.sh` 确认 node API 和 orderbook 稳定后，才开始计算稳态窗口；
   从稳态窗口结束后的下一个区块开始采集 1 小时。
5. 保存全部 1 小时样本并计算 count、mean、stdev、p50、p95、p99、min、
   max，以及超过 500ms 的数量与比例。
6. 正式测试期间每 5 秒检查一次 `127.0.0.1:8000`，连续 15 秒无法连接则本轮
   作废，以确保该小时内 orderbook server 正常提供连接。
7. 再次部署。已经成功测过的 peer 不会重复计入 10 组；遇到重复 peer 会记录
   为失败 attempt 并重新部署。测量期间发生 peer 切换，本轮也会作废重来。

500ms 只用于进入测量前的稳态门槛，不会过滤正式测量窗口里的尖峰，因此 max
和高分位数不会产生幸存者偏差。这里的 `node_ingress` 定义为：

```text
begin_block_wall_time - block_time
```

它包含 peer 传输、本机排队以及两端时钟偏差，不等同于网络 RTT。

## 运行

先只检查最终配置，不部署：

```bash
python3 /home/ec2-user/hl/node/peer_latency/run_peer_latency_experiment.py \
  --dry-run
```

按默认参数启动长时间实验：

```bash
python3 /home/ec2-user/hl/node/peer_latency/run_peer_latency_experiment.py
```

默认结果目录是 `peer_latency/results/run_<UTC时间>`。10 组正式采样本身至少
需要 10 小时，加上重新部署、追块和稳态等待，总运行时间会更长。建议在 `tmux`
或 systemd 中运行。

仅用于开发阶段快速验证整条流程的短窗口示例（不属于正式实验）：

```bash
python3 /home/ec2-user/hl/node/peer_latency/run_peer_latency_experiment.py \
  --allow-short-run \
  --target-peers 1 \
  --stability-seconds 10 \
  --stability-min-samples 10 \
  --sample-seconds 60
```

正式运行会拒绝少于 10 个 peer 或每 peer 少于 3600 秒的配置；只有显式提供
`--allow-short-run` 才能绕过这两个下限。

可中断后续跑；已成功测量的 peer 会继续去重：

```bash
python3 /home/ec2-user/hl/node/peer_latency/run_peer_latency_experiment.py \
  --output-dir /home/ec2-user/hl/node/peer_latency/results/run_20260902T120000Z \
  --resume
```

如果原 run 使用了非默认参数，恢复时必须再次传入相同参数；只允许调整
`--target-peers` 和 `--max-attempts`。这可以防止把旧的短窗口混入正式的一小时
结果。

如果希望使用更轻量的自定义重启命令，可通过 `--deploy-command` 传入。该字符串
使用 shell 风格拆词，但不会通过 shell 执行：

```bash
python3 /home/ec2-user/hl/node/peer_latency/run_peer_latency_experiment.py \
  --deploy-command '/path/to/redeploy-node-only.sh'
```

默认 deployment 失败会立即停止，避免无人值守时持续破坏一个无法启动的环境；
peer 重复、等待 peer 超时、稳态超时或测量中切换 peer 则会记录原因并自动进入
下一次部署。正式窗口内相邻样本中断超过 5 秒也会作废，防止把停止追块的时间
算成有效的 1 小时。orderbook 连续不可连接超过 15 秒同样会作废。默认最多尝试
100 次。

每次切换 peer 会按正常部署流程重建 node、orderbook、pruner 和 peer-recorder。
因此每个 1 小时测试窗口内可以正常连接 orderbook，但小时之间的自动部署会让
已有 WebSocket 短暂断开；调用方需要像面对正常 node 重启一样自动重连。

## 输出

每个 run 目录包含：

- `state.json`：当前状态、进度和恢复信息。
- `attempts.jsonl`：每次部署的结果，包括未通过的原因。
- `summary.json`：完整汇总、实验配置、seed 配置快照和各 peer 统计。
- `summary.csv`：每个成功 peer 一行的扁平统计。
- `samples/*.csv.gz`：每个成功 peer 的逐区块原始样本。
- `deploy_logs/*.log`：每次部署的完整日志。

`summary.json` 同时记录 session event id、容器 id、起止高度与时间，可以回溯到
原始 `node_fast_block_times` 和 `node_abci_peer_sessions`。

## 常用参数

- `--target-peers`：成功的唯一 peer 数，默认 10。
- `--stability-threshold-ms`：稳态 ingress 上限，默认 500。
- `--stability-seconds`：连续稳态时长，默认 60。
- `--sample-seconds`：每个 peer 的正式采样时长，默认 3600。
- `--peer-timeout-seconds`：每次部署后等待 live peer 的上限，默认 900。
- `--stability-timeout-seconds`：拿到 peer 后等待稳态的上限，默认 1800。
- `--orderbook-host` / `--orderbook-port`：orderbook 探活地址，默认
  `127.0.0.1:8000`。
- `--orderbook-check-seconds`：orderbook 探活间隔，默认 5 秒。
- `--orderbook-outage-grace-seconds`：连续不可连接的容忍时间，默认 15 秒。
- `--max-attempts`：包括失败部署轮次在内的总 attempt 上限，默认 100。

历史数据的跨 peer 离线分析器已迁移到 `analysis/`，使用方法见
[`analysis/README.md`](analysis/README.md)。

## 测试

```bash
python3 -m unittest discover \
  -s /home/ec2-user/hl/node/peer_latency \
  -p 'test_*.py'
```
