# Node peer latency 自动实验

## 正常节点自动 peer 管理

`peer_guard.py` 已接入正常的 `deploy_node.sh`，与下面的批量探索实验互相独立。
同一脚本的 `record` 模式由 Compose `peer-guard` sidecar 持续运行，负责从 node
日志生成 `node_abci_peer_sessions`；唯一的检查模式 `hourly` 消费这些 session。
`hourly` 是保留的命令及审计标签名称；实际检查频率由 systemd timer 控制，为每 15 分钟一次。
默认策略如下：

1. `deploy_node.sh` 在 node API 和 orderbook 就绪后执行一次检查。只有本次确实清空
   ABCI/EVM 状态并 fresh deploy 时才使用 `hourly --initial`；保留状态的普通部署直接
   使用 `hourly`。
2. fresh deploy 后先自由追块 300 秒，再按最近完整窗口评估。预热期间如果 peer 改变，
   对新 peer 重新预热；普通部署、手动换 peer 和自动换 peer 都不执行该预热。
3. 每次检查取当前 session 最近完整、连续、无过滤的 300 秒 `node_ingress`。如果新
   peer 尚未积累完整五分钟，只等待五分钟窗口形成，不额外等待追块时间。
4. 窗口至少需要 30 个样本、最大样本间隔不超过 5 秒，最新样本不超过 15 秒。
   这些条件只验证窗口完整性，不过滤窗口内的高延迟样本。
5. 五分钟延迟 P50 不高于 165ms 就接受；高于 165ms、但不超过 30,000ms 时记录为
   拒绝并精确关闭当前 outbound TCP/4001。node 自动选出新 peer 后立即开始下一次
   五分钟检查，不再预热。
6. 五分钟延迟 P50 高于 30,000ms 时，执行 `HL_DEPLOY_FORCE_FRESH_STATE=1` 的完整
   `deploy_node.sh`，清理可重建的 ABCI/EVM 状态并重新部署。部署脚本不递归启动另一
   个 guard；当前 guard 在部署完成后先预热 5 分钟，再评估最近 5 分钟窗口。
7. 以上过程持续到接受一个 peer 或达到默认 6 小时安全超时。部署完成后启用
   `hyperliquid-peer-guard.timer`，以后每 15 分钟直接检查最近完整五分钟。
   timer 的启动等待和重复间隔均为 15 分钟，调度精度设为 1 秒。

定时统计只写入 JSON，不再生成重复的 CSV：

```text
/home/ec2-user/hl/node/peer_latency/analysis/summaries/automatic_peer_guard/summary.json
```

每条记录包含触发来源、decision、action、peer IP、session event id、5 分钟起止时间和
高度、count、mean、stdev、p50、p95、p99、min、max、最大样本间隔以及超阈值
数量。单独使用运行期 summary，避免改写已经冻结的正式探索实验结果。

查看当前 peer 和检查参数（只读）：

```bash
python3 /home/ec2-user/hl/node/peer_latency/peer_guard.py status
```

立即执行一次运行期检查：

```bash
systemctl --user start hyperliquid-peer-guard.service
journalctl --user -u hyperliquid-peer-guard.service -n 100 --no-pager
```

立即异步检查当前 live ABCI peer：

```bash
/home/ec2-user/hl/node/check_peer_now.sh
```

无参数时，脚本本身不关闭连接、不重启 node，也不清理本地状态，只会立即启动
`hyperliquid-peer-guard.service`。peer guard 先检查当前 peer：P50 合格就保持不动；
P50 高于 165ms 就自动换 peer 并直接检查新 peer 的五分钟；P50 高于 30 秒则自动
fresh deploy，先预热 5 分钟再评估最近 5 分钟窗口，不需要再次运行脚本。

忽略当前延迟，手动断开一次 live ABCI peer，然后检查新连接：

```bash
/home/ec2-user/hl/node/check_peer_now.sh --switch
```

`--switch` 在前台输出进度，使用与自动检查相同的互斥锁；部署或其他检查正在进行时
会报错退出，不会打断已有任务。它只精确断开当前 outbound TCP/4001，由 node 自行
选择 peer，可能再次连到同一 IP。检查必须等待断开后的新 session 满五分钟，不额外
预热，之后仍按上述 P50 策略继续切换或 fresh deploy，直到接受一个 peer 或失败。
对应延迟记录的 `trigger` 为 `manual_switch`；如果随后触发 fresh deploy，后续记录
使用 `fresh_redeploy`。也可直接运行 `peer_guard.py hourly --switch`，不能与 `--initial`
同时使用。

持续切换，直到找到不同于本轮起始 IP、且五分钟 P50 严格低于 160ms 的 peer：

```bash
/home/ec2-user/hl/node/check_peer_now.sh --switch --different-ip --p50-below 160
```

`--different-ip` 会在每次连回起始 IP 时直接再次断开，跳过对它的测量；其他 IP 则
采集完整五分钟，不满足 P50 条件就继续切换。`--p50-below` 仅覆盖本次手动检查的
阈值，等于该值也不接受，定时检查默认仍为 P50 ≤ 165ms。每条测量记录会保存本次
阈值、`accept_p50_comparison: "<"` 和 `selection.excluded_peer_ip`。该条件在 fresh
deploy 后仍有效；整个流程受原有默认 6 小时超时限制，不保证一定存在符合条件的 peer。

首次选 peer 时额外要求完整五分钟的均值严格低于 165ms，同时保留默认 P50 ≤ 165ms：

```bash
/home/ec2-user/hl/node/check_peer_now.sh --switch --mean-below 165 --switch-only
```

`--mean-below` 仅为本次手动筛选增加均值条件；均值等于阈值也不接受，不会过滤尖峰。
为避免切换后的补块阶段主导初始均值，此模式先留出一个测量窗口的稳定时间（默认
300 秒），再采集完整五分钟，窗口内的所有样本仍参与计算。这个额外等待仅用于本次
均值初筛，普通手动切换和后续定时 P50 检查仍直接使用最近完整五分钟。
它不能与 `--p50-below` 同时使用。后续每 15 分钟的定时检查仍只按默认 P50 策略
决策，允许均值短期波动。`--switch-only` 使本轮所有不合格窗口都只触发 peer 切换，
即使 P50 超过 30 秒也不执行 fresh deploy；默认自动策略保持原样。
这两个参数都要求 `--switch`，可额外加 `--different-ip` 排除本轮起始 IP。
记录中的 `thresholds` 会保存本次附加均值阈值和是否禁用了 fresh deploy，整个流程
仍受默认 6 小时超时限制。

可用环境变量覆盖默认值：`HL_PEER_GUARD_MEASUREMENT_SECONDS`、
`HL_PEER_GUARD_WARMUP_SECONDS`、`HL_PEER_GUARD_ACCEPT_P50_MS`、
`HL_PEER_GUARD_FRESH_DEPLOY_P50_MS`、`HL_PEER_GUARD_DEPLOY_SCRIPT`、
`HL_PEER_GUARD_MINIMUM_SAMPLES`、
`HL_PEER_GUARD_MAX_SAMPLE_GAP_SECONDS` 和 `HL_PEER_GUARD_CHECK_TIMEOUT_SECONDS`。
若临时禁用初始和定时检查，设置 `HL_PEER_GUARD_ENABLED=0`；只跳过部署时的
初始检查、但继续安装每 15 分钟巡检时，设置 `HL_PEER_GUARD_DEPLOY_CHECK=0`。

下面的 20-peer 探索程序默认在它调用 `deploy_node.sh` 时设置
`HL_PEER_GUARD_ENABLED=0`，防止正常节点策略提前筛掉实验目标。

## 批量 peer 探索实验

`run_peer_latency_experiment.py` 会重复部署 Hyperliquid node，识别本轮实际承担
live ABCI 数据的 peer，等待 node 追到稳态，再采集固定时长的 `node_ingress`
分布。默认每个 peer 正式采样 15 分钟，成功记录 20 个不同 peer 后停止，因此
正式采样时间至少 5 小时。

## 默认实验口径

一次成功实验按以下状态推进：

1. 执行
   `HL_DEPLOY_BUILD=0 HL_DEPLOY_RECREATE=0 HL_DEPLOY_READY_TIMEOUT_SECONDS=1800
   HL_DEPLOY_FRESH_STATE=1 /home/ec2-user/hl/node/deploy_node.sh`，
   首次清理可从网络重建的 ABCI/EVM 运行状态并重启 node；确认这次网络 bootstrap
   已追到实时后，可创建 `hyperliquid_data/.network_bootstrap_verified` 标记。后续轮次
   会保留运行中的可信同步状态，仅关闭当前 outbound TCP/4001 会话来选择新 peer；
   node、orderbook、pruner、peer-guard、镜像以及 `node/data` 下的行情输出都会
   保留。若需要忽略标记再次全量重建，可额外设置
   `HL_DEPLOY_FORCE_FRESH_STATE=1`。
2. 从 `node_abci_peer_sessions` 等待本次部署后的 live ABCI peer。
3. 要求同一 peer 连续 60 秒的样本全部满足 `node_ingress <= 500ms`，至少
   30 个样本，且相邻样本不得中断超过 5 秒。
4. `deploy_node.sh` 确认 node API 和 orderbook 稳定后，才开始计算稳态窗口；
   从稳态窗口结束后的下一个区块开始采集 15 分钟。
5. 保存全部 15 分钟样本并计算 count、mean、stdev、p50、p95、p99、min、
   max，以及超过 500ms 的数量与比例。
6. 正式测试期间每 5 秒向 `127.0.0.1:8000/ws` 发起真实 WebSocket 握手；连续
   15 秒无法得到 HTTP 101 则本轮作废，以确保该窗口内 orderbook server 正常
   提供连接，而不是仅检查 `docker-proxy` 仍在监听。
7. 再次部署。已经成功测过的 peer 不会重复计入 20 组；遇到重复 peer 会记录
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

默认结果目录是 `peer_latency/results/run_<UTC时间>`。20 组正式采样本身至少
需要 5 小时，加上重新部署、追块和稳态等待，总运行时间会更长。建议在 `tmux`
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

正式运行会拒绝少于 20 个 peer 或每 peer 少于 900 秒的配置；只有显式提供
`--allow-short-run` 才能绕过这两个下限。

可中断后续跑；已成功测量的 peer 会继续去重：

```bash
python3 /home/ec2-user/hl/node/peer_latency/run_peer_latency_experiment.py \
  --output-dir /home/ec2-user/hl/node/peer_latency/results/run_20260902T120000Z \
  --resume
```

如果原 run 使用了非默认参数，恢复时必须再次传入相同参数；只允许调整
`--target-peers` 和 `--max-attempts`。这可以防止把旧的短窗口混入正式的 15 分钟
结果。

如果希望使用更轻量的自定义重启命令，可通过 `--deploy-command` 传入。该字符串
使用 shell 风格拆词，但不会通过 shell 执行：

```bash
python3 /home/ec2-user/hl/node/peer_latency/run_peer_latency_experiment.py \
  --deploy-command '/path/to/redeploy-node-only.sh'
```

deployment 失败、peer 重复、等待 peer 超时、稳态超时或测量中切换 peer，都会
记录原因并自动进入下一次部署；单次部署默认最多等待 node 恢复 30 分钟。
正式窗口内相邻样本中断超过 5 秒也会作废，防止把停止追块的时间算成有效的
15 分钟。orderbook 连续不可连接超过 15 秒同样会作废。默认最多尝试 400 次，
以防无法启动的环境无限重试。

首次可信网络 bootstrap 之后，每次切换 peer 会保留已同步状态和现有容器，仅强制
重连 live ABCI peer。因此每个 15 分钟测试窗口内可以正常连接 orderbook，窗口间
也不会主动重启 WebSocket 服务；如果 peer handoff 过久导致输入流中断，orderbook
自身仍可能触发其既有的重启恢复逻辑，调用方应保持自动重连。
正式实验开始前应至少成功执行过一次普通 `deploy_node.sh`，确保本机镜像已经
构建完成；实验轮次不会删除或重新构建这些镜像。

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

正式实验结束后，用 `analysis/summarize_experiment.py` 从压缩原始样本重新计算并
严格核验 20 组结果；具体命令和输出说明见
[`analysis/README.md`](analysis/README.md)。

## 常用参数

- `--target-peers`：成功的唯一 peer 数，默认 20。
- `--stability-threshold-ms`：稳态 ingress 上限，默认 500。
- `--stability-seconds`：连续稳态时长，默认 60。
- `--sample-seconds`：每个 peer 的正式采样时长，默认 900。
- `--peer-timeout-seconds`：每次部署后等待 live peer 的上限，默认 900。
- `--stability-timeout-seconds`：拿到 peer 后等待稳态的上限，默认 1800。
- `--orderbook-host` / `--orderbook-port`：orderbook 探活地址，默认
  `127.0.0.1:8000`。
- `--orderbook-check-seconds`：orderbook 探活间隔，默认 5 秒。
- `--orderbook-outage-grace-seconds`：连续不可连接的容忍时间，默认 15 秒。
- `--max-attempts`：包括失败部署轮次在内的总 attempt 上限，默认 400。

历史数据的跨 peer 离线分析器已迁移到 `analysis/`，使用方法见
[`analysis/README.md`](analysis/README.md)。

## 测试

```bash
python3 -m unittest discover \
  -s /home/ec2-user/hl/node/peer_latency \
  -p 'test_*.py'
```
