# 运行节点

## 机器配置要求

| 角色       | vCPU | 内存   | 存储空间   |
| ---------- | ---- | ------ | ---------- |
| 验证节点   | 32   | 128 GB | 1 TB SSD   |
| 非验证节点 | 16   | 128 GB | 500 GB SSD |

目前仅支持 Ubuntu 24.04。

端口 4001 和 4002 用于 gossip 通信，必须对公网开放。否则，节点 IP 地址在 p2p 网络中的优先级会被其他节点降低。

如需获得最低延迟，请在日本东京运行节点。

---

## 设置

### 配置网络

测试时，请按以下方式配置网络：

- **Testnet**：
  ```bash
  echo '{"chain": "Testnet"}' > ~/visor.json
  ```
- **Mainnet**：
  ```bash
  echo '{"chain": "Mainnet"}' > ~/visor.json
  ```

### 下载 Visor 二进制文件

visor 二进制程序负责启动和管理子节点进程。

- **Testnet**：
  ```bash
  curl https://binaries.hyperliquid-testnet.xyz/Testnet/hl-visor > ~/hl-visor && chmod a+x ~/hl-visor
  ```
- **Mainnet**：
  ```bash
  curl https://binaries.hyperliquid.xyz/Mainnet/hl-visor > ~/hl-visor && chmod a+x ~/hl-visor
  ```

---

## 验证二进制文件签名

为提高安全性，二进制文件均带有签名。公钥位于本仓库的 `pub_key.asc` 文件中。

1. **导入公钥：**

   ```bash
   gpg --import pub_key.asc
   ```

2. **验证二进制文件：**
   签名文件位于 `{binary}.asc`。
   - **Testnet**：
     ```bash
     curl https://binaries.hyperliquid-testnet.xyz/Testnet/hl-visor.asc > hl-visor.asc
     gpg --verify hl-visor.asc hl-visor
     ```
   - **Mainnet**：
     ```bash
     curl https://binaries.hyperliquid.xyz/Mainnet/hl-visor.asc > hl-visor.asc
     gpg --verify hl-visor.asc hl-visor
     ```

`hl-visor` 也会自动验证 `hl-node`，验证失败时不会升级。**重要提示：** 必须按照上述方式导入公钥。也可以使用 `gpg --sign-key` 对该公钥签名，以免验证签名时出现警告。

---

## 运行非验证节点

使用以下命令启动非验证节点：

```bash
~/hl-visor run-non-validator
```

节点需要在网络中寻找合适的对等节点来获取数据流，因此启动过程可能需要一些时间。出现 `applied block X` 之类的日志，表示节点正在接收实时数据。

> **注意：** 无论在 `~/visor.json` 中配置的是 Testnet 还是 Mainnet，都使用同一条命令。

---

## 读取 L1 数据

### 服务禁用 swap

node 和 orderbook 在 Compose 中使用 `hyperliquid-noswap.slice`，该父级通过
`MemorySwapMax=0` 禁止子容器新增 swap。`deploy_node.sh` 会自动安装并启用
[`systemd/hyperliquid-noswap.slice`](systemd/hyperliquid-noswap.slice)。直接使用
Compose 部署前，先运行一次：

```bash
bash /home/ec2-user/hl/node/install_no_swap.sh
```

安装脚本也会在线保护旧容器，并为其现有 Docker scope 写入 `/etc/systemd/system`
持久化 drop-in，覆盖同一容器的重启。以后重建的容器从 Compose 指定的父级继承
限制。无需为了应用此策略重启 node 或 orderbook。

Hunter 的 alpha1、alpha2 和
`hunter-market-data@.service` 部署模板同样设置 `MemorySwapMax=0`。现有采集器
实例和未来新 session 都应使用此限制。

检查实际进程所属 cgroup 的 `memory.swap.max`，以及所有父级的同名文件；任一层
为 `0` 即禁止新增 swap。既有 swap 页面不会立即全部回读，`memory.swap.current`
暂时大于零不表示设置失效。此配置不锁定内存，也不替代物理内存容量规划。

### 数据输出

节点会将数据写入 `~/hl/data`。在默认配置下，网络每天会产生约 100 GB 日志，因此建议归档或删除旧文件。

### 定时清理

`pruner` 每 5 分钟运行一次。`MARKET_DATA_RETENTION_COIN_DAYS` 中的 `BTC=60` 将 BTC 行情归档及其中的 ALO 延迟探测记录滚动保留 60 天。
使用 `hyperliquid-live-prune.timer` 的主机每次从 `/etc/hl/pruner/env` 读取规则，变更时需与 Compose 默认值同步。
ETH、SOL、XRP、ZEC、NEAR、`xyz:NVDA`、`xyz:SKHX` 和 `xyz:ANT` 的行情归档保留 7 天，其他在采合约默认保留 5 天。
`MARKET_DATA_RETENTION_ADDRESS_DAYS` 将 55d6、账号 1（6b11）和账号 2（5dd7）的链上请求和回执
（`replicaActions`）以及已采集的成交、订单和仓位记录（`monitor_address`）保留 60 天。
2026-12-20 入榜的 59 个 BTC 做市地址中，55d6 沿用 60 天规则，其余 58 个地址的独立保留期为 20 天，其 BTC `monitor_address` 记录随合约保留 60 天。
清理器通过 `MARKET_DATA_RETENTION_ADDRESS_DAYS_FILE` 读取只读挂载的
[`pruner/market_data_address_days.txt`](pruner/market_data_address_days.txt)，每行填一个 `地址=天数`。
文件与环境变量的地址不能重复。文件缺失、为空或规则无效时，本轮清理会在删除前停止。
地址监控采用地址和合约两者中较长的窗口，并保留回放所需的起始快照。
`MARKET_DATA_XYZ_KEEP_COINS=xyz:NVDA,xyz:SKHX,xyz:ANT` 指定继续归档的三个股票合约。
其他 `xyz` 合约的独立会话在确认关闭后立即过期清理，并删除停止采集合约的
专属价格与普通地址监控归档。单独配置过保留期的地址在这些合约上也按地址窗口清理。
仍在写入的会话受保护。与其他币种共用索引、检查点的
会话按原有保留窗口整体清理，避免损坏其他币种回放。留空该变量关闭名单规则。
清理范围包括配置的 `MARKET_DATA_PATH` 以及数据目录下的 `market-data-v<版本>-<UTC时间>` 目录。
宿主机绝对软链接在容器内不可访问时，程序会解析到挂载目录中的同名归档，
并在日志中记录映射；无法解析或归档校验失败会报错。
清理保留窗口起点所需的 L4、仓位快照和索引，不按文件修改时间直接删除行情。
若 native 输入采集已结束且全部位于保留窗口之前，其旧价格快照不再延长该窗口。
Compose 将 `replica_cmds` 的 `NODE_REPLICA_RETENTION_MINUTES` 设为 120，即保留 2 小时；
mempool 和 streaming 输出也保留 120 分钟，成交、TWAP、订单状态、盘口差分的
by-block 输出保留 60 分钟。各自的 `NODE_*_RETENTION_MINUTES` 仍可覆盖这些值；
独立运行脚本且未提供保留配置时，原始行情默认保留 60 分钟。
按文件最后写入时间判断过期，额外保留 1 分钟边界和完整文件，
因此实际文件可能覆盖超过配置的窗口；不会截断正在写入的文件或删除目录。
`prune_live_data.py` 只接受这些行情目录，跳过软链接和多硬链接文件，删除前再次核对
inode、大小、mtime/ctime。通过只读 `/host/proc` 检查宿主机全部进程的 FD 和映射；
若过期文件仍被使用，该数据流本轮全部保留，避免破坏滞后读取者后续所需的文件链。
进程检查不完整时中止原始行情清理。此检查需要容器的 `SYS_PTRACE` 能力，
但不使用宿主机 PID namespace。cron 会传递 `NODE_PROC_PATH`。
ABCI 完成状态仍保留 120 分钟，未完成状态、节点数据库及其他诊断数据不适用原始行情保留规则；
行情归档按上述合约保留期独立清理。

先查看清理计划（省略 `--apply` 不会删除数据）：

```bash
docker compose exec pruner sh -c 'python3 /home/hluser/scripts/prune_market_data.py \
  --root "$MARKET_DATA_PATH" --data-root /home/hluser/hl/data --all-versions \
  --days "$MARKET_DATA_RETENTION_DAYS" --coin-days "$MARKET_DATA_RETENTION_COIN_DAYS" \
  --xyz-keep "$MARKET_DATA_XYZ_KEEP_COINS" --address-days "$MARKET_DATA_RETENTION_ADDRESS_DAYS" \
  --address-days-file "$MARKET_DATA_RETENTION_ADDRESS_DAYS_FILE" \
  --plan-output /tmp/market-retention-plan.json'
```

### Live ABCI peer 记录

Compose 中的 `peer-guard` sidecar 会运行 `peer_guard.py record`，读取 node
容器的 `json-file` 日志，并将
每次成功的 live ABCI peer 连接（`send_abci=false`）绑定到连接后第一条
`node_fast_block_times` 记录。结果按 UTC 日期追加到：

```
~/hl/data/node_abci_peer_sessions/YYYYMMDD
```

每行是一个 JSON session，主要字段为 `peer_ip`、`connected_at_ns`、
`first_height` 和 `first_begin_block_wall_time`。从该 `first_height` 到下一条
session 的 `first_height - 1`，可归属于当前 peer。初始状态下载使用的
`send_abci=true` peer 不会写入。peer guard recorder 只读原始
`node_fast_block_times`，不会向其中增加或改写字段。

如需自动重复部署、只测试不同 peer，并在达到 `node_ingress <= 500ms` 的
连续 1 分钟稳态后为每个 peer 采集 15 分钟分布、直到完成 20 个唯一 peer，见
[`peer_latency/README.md`](peer_latency/README.md)。

正常部署执行 `deploy_node.sh` 时会先执行一次 peer 延迟巡检，随后每 15 分钟执行同一检查。

**仅记录模式。** 在工作区根目录的 `override_peer_guard_config.json` 设置
`"record_only": true` 后，单上游和多上游均只采集分布与 Mempool 状态。
有完整窗口时写入 `decision=observed`、`action=keep_peer` 并计入
`observed_only_count`。跳过延迟和 Mempool 准入判定、断连、选点、禁连和重新部署。
正在运行的巡检循环需重新启动以读取配置。定时器和会话记录器继续运行。

**固定单上游时只监控。** 当 `override_gossip_config.json` 中的 `root_node_ips`
去重后只有一个 IP，`reserved_peer_ips` 为空且 `try_new_peers` 为 `false` 时，
巡检记录延迟和 mempool 状态，`peer_policy.mode` 为 `monitor_only`。
未启用 `record_only` 时，即使检查结果为 `rejected`，实际动作仍为 `keep_peer`。没有新鲜的完整窗口时记录日志，
等下次巡检。此模式下不执行断连、禁连或自动重部署，手动 `--switch` 也会跳过。
上游自行断开后，节点仍可按原有机制重连。

以下切换和重部署规则适用于有其他上游候选或开启节点发现的配置。
只有实际清空 ABCI/EVM 状态的 fresh deploy 才先自由追块 5 分钟。普通部署、
定时检查和换 peer 都直接从 `data/node_fast_block_times/YYYYMMDD` 尾部读取当前
session 最近完整、连续、无过滤的 1 分钟 `node_ingress`，不回读整个 session。
每条 summary 同时保存 `recent_window`（最近 1 分钟，用于切换判断）和
`check_interval`（上次检查到本次检查的所有原始 block，通常为 15 分钟）。
两组都包含 `node_ingress_ms` 和 `apply_time_ms` 的样本数、均值、标准差、
P50/P90/P95/P99、最小值和最大值；`apply_time_ms = apply_duration * 1000`。
周期统计跨 peer/session 保留追块、间断和尖峰；边界持久化，延迟检查按实际间隔
汇总，不截掉超过 15 分钟的部分。所有 peer 都会采集并记录分布；`override_gossip_config.json` 中的
root peer 的异常延迟只记录、不切换；无论 peer 是否为 root，本地 consensus state
落后至少 12 分钟都会触发 fresh deploy，即使区块流已经停更。对非 root peer，
P50 不高于 165ms 就接受；高于 165ms、但不超过 30 秒时精确关闭当前 outbound
TCP/4001，并对 node 自动选出的新 peer 直接检查 1 分钟。P50 高于 30 秒则执行强制
fresh deploy，完成后先预热 5 分钟，再评估最近 1 分钟窗口。巡检结果在
`peer_latency/analysis/summaries/automatic_peer_guard/summary.json`（仅输出 JSON），详见
[`自动巡检 summary 说明`](peer_latency/analysis/summaries/automatic_peer_guard/README.md)。重连只
关闭当前 outbound TCP/4001，不会重启 node 或 orderbook 容器。

`peer_guard` 从 gossip 配置同目录的 `override_peer_guard_config.json` 读取
`require_mempool`。该文件或字段缺失时默认启用。设置为 JSON 布尔值 `false` 时，
巡检仍记录 mempool 健康情况，缺失或过期不触发换线或拉黑。策略的输入保护独立生效。
`HL_PEER_GUARD_ENFORCE_ROOT_LATENCY=1` 让多根节点也遵循延迟阈值，
`HL_PEER_GUARD_SWITCH_ONLY=1` 将超限动作限制为换线，禁止巡检触发全新部署。
测量时长取自 `HL_PEER_GUARD_MEASUREMENT_SECONDS`，单位为秒。

默认启用的 mempool 检查使用原始全市场数据。在当前 session 得到最近完整连续的稳态
窗口（默认 1 分钟、至少 30 个连续高度，所有 block 的 ingress 不超过 1 秒）后，
读取 `data/mempool_txs/hourly/YYYYMMDD/hour` 的有限尾部。必须存在本 session 的
完整、非空 bundle，且记录内接收时间距现在不超过 30 秒；文件 mtime、空 action、
未写完的 JSON 行不能作为健康凭据。超时可用
`HL_PEER_GUARD_MEMPOOL_STALE_SECONDS` 配置。缺失或过期直接触发 `switch_peer`，
包括 root peer；这一故障只换 peer，不触发 fresh deploy。换后重新取得完整稳态
窗口并检查 mempool，不能只凭区块恢复接受节点。追块、窗口不完整时记录
`deferred_until_stable`；读取权限/磁盘错误报告检查失败，不据此切节点。
这项规则沿用现有 15 分钟巡检周期，记录在每条 summary 的 `mempool` 字段中；
它验证 node 原始流，collector 到策略的交付由策略自己的输入门控保护。

有关示例及所有可写入数据类型的更多信息，请参阅[文档](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/nodes/reading-l1-data)。

- **交易区块：**
  解析为交易的区块会流式写入：

  ```
  ~/hl/data/replica_cmds/{start_time}/{date}/{height}
  ```

- **状态快照：**
  每 10,000 个区块保存一次状态快照：

  ```
  ~/hl/data/periodic_abci_states/{date}/{height}.rmp
  ```

  如需将状态转换为 JSON 以便检查：
  - **Testnet**：
    ```bash
    ./hl-node --chain Testnet translate-abci-state ~/hl/data/periodic_abci_states/{date}/{height}.rmp /tmp/out.json
    ```
  - **Mainnet**：
    ```bash
    ./hl-node --chain Mainnet translate-abci-state ~/hl/data/periodic_abci_states/{date}/{height}.rmp /tmp/out.json
    ```

  如需从状态快照文件计算 L4 订单簿快照（完整的链上订单信息）：

  ```bash
  ./hl-node --chain <chain> compute-l4-snapshots <abci-state-path> <out-path>
  ```

---

## 命令行参数

运行验证节点或非验证节点时，可以使用以下参数。输出数据的结构记录在[此处](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/nodes/l1-data-schemas)。

- `--write-trades`：将交易流式写入 `~/hl/data/node_trades/hourly/{date}/{hour}`。
- `--write-fills`：以 API 成交数据格式将成交流式写入 `~/hl/data/node_fills/hourly/{date}/{hour}`，同时将 TWAP 状态流式写入 `~/hl/data/node_twap_statuses/{date}/{hour}`。如果同时设置此参数和 `--write-trades`，此参数会覆盖后者。HIP-3 成交记录中包含 `deployerFee` 字段。
- `--write-order-statuses`：将每个 L1 订单状态写入 `~/hl/data/node_order_statuses/hourly/{date}/{hour}`。请注意，订单数据量可能非常大。
- `--write-raw-book-diffs`：将每个 L1 原始订单簿变更写入 `~/hl/data/node_raw_book_diffs/hourly/{date}/{hour}`。请注意，原始订单簿变更的数据量可能非常大。
- `--write-hip3-oracle-updates`：将每个 HIP-3 部署者预言机更新操作写入 `~/hl/data/hip3_oracle_updates/hourly/{date}/{hour}`。
- `--write-misc-events`：将其他事件数据写入 `~/hl/data/misc_events/hourly/{date}/{hour}`。更多详情请参阅[文档](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/nodes/reading-l1-data#miscellaneous-events)。
- `--write-system-and-core-writer-actions`：将 CoreWriter 以及 HyperCore 到 HyperEVM 的转账数据写入 `~/hl/data/system_and_core_writer_actions/hourly/{date}/{hour}`，数据以 HyperEVM 交易哈希和唯一系统 nonce 建立索引。
- `--batch-by-block`：将上述文件改为每行写入一个区块，而不是每行写入一个事件。批量数据结构为 `{local_time, block_time, block_number, events}`，其中 `events` 是一个列表。
- `--stream-with-block-info`：在处理事件时立即写入，而不是等待整个区块处理完成；使用与 `--batch-by-block` 相同的数据结构，以包含区块元数据。
- `--replica-cmds-style`：配置写入 `~/hl/data/replica_cmds/{start_time}/{date}/{height}` 的内容。
  可选值：
  - `actions`（默认）— 仅写入操作
  - `actions-and-responses` — 同时写入操作和响应
  - `recent-actions` — 仅保留最新两个高度的文件
- `--disable-output-file-buffering`：将每一行立即刷新到文件。这可以降低延迟，但会增加磁盘 I/O。
- `--serve-eth-rpc`：启用 EVM RPC（参见下一节）。
- `--serve-info`：启用本地 HTTP 服务器来处理 info 请求（参见下一节）。

例如，使用所有参数运行非验证节点：

```bash
~/hl-visor run-non-validator --write-trades --write-order-statuses --serve-eth-rpc
```

> **注意：** 这些参数与网络配置相互独立。只需确保 `~/visor.json` 已正确配置为 Testnet 或 Mainnet。

---

## EVM 和 Info 服务器

以下是上游可选功能说明。当前本地 Docker 部署不启用 Info 服务，也不映射
其 HTTP 端口；orderbook 直接读取 ABCI 快照和流式文件，部署就绪检查读取
`node_fast_block_times`。本地部署说明见 [README_misc.md](README_misc.md)。

添加 `--serve-eth-rpc` 参数以启用 EVM JSON-RPC：

```bash
~/hl-visor run-non-validator --serve-eth-rpc
```

服务器运行后便可发送 RPC 请求。例如，使用以下命令获取最新区块：

```bash
curl -X POST --header 'Content-Type: application/json' --data '{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["latest",false],"id":1}' http://localhost:3001/evm
```

同样，`--serve-info` 会在 `http://localhost:3001/info` 启用本地服务器，以 API 请求/响应格式处理 info 请求。
更多详情请参阅[文档](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint)。
运行本地 info 服务器有助于规避速率限制，并减少对外部运营方的信任假设。
目前，本地服务器仅支持完全由本地状态决定的部分请求。尤其需要注意，目前不支持历史时间序列查询和 WebSocket。可以使用节点的 `--write-*` 参数来满足历史记录和流式处理需求。

本地 info 服务器目前支持以下请求：

```
    meta
    spotMeta
    clearinghouseState
    spotClearinghouseState
    openOrders
    exchangeStatus
    frontendOpenOrders
    liquidatable
    activeAssetData
    maxMarketOrderNtls
    vaultSummaries
    userVaultEquities
    leadingVaults
    extraAgents
    subAccounts
    userFees
    userRateLimit
    spotDeployState
    perpDeployAuctionStatus
    delegations
    delegatorSummary
    maxBuilderFee
    userToMultiSigSigners
    userRole
    perpsAtOpenInterestCap
    validatorL1Votes
    marginTable
    perpDexs
    webData2（不计算与用户无关的 assetCtxs）
```

info 服务器还支持将大型本地快照数据写入文件的请求。如果 info 服务器正在运行，使用该功能可以获得最新状态，通常比使用较旧的状态快照文件更合适。

info 请求格式为：

```
    {"type": "fileSnapshot", "request": <SnapshotRequest>, "outPath": <string>, "includeHeightInOutput": <bool>}
```

`<SnapshotRequest>` 格式为：

```
    {"type": "referrerStates"}
    {"type": "l4Snapshots", "includeUsers": <bool>, "includeTriggerOrders": <bool>}
```

目前不支持 `l2Book` 等部分 info 请求，因为它们只对少量资产建立索引，并且可以在标准速率限制内轻松轮询或订阅。

为确保服务器信息为最新状态，可以定期请求 `exchangeStatus`，比较 L1 时间戳与本地时间戳。如果返回的 L1 时间明显过旧，则应忽略服务器信息。

> **以上内容同时适用于 Testnet 和 Mainnet。**

---

## 委托

Testnet 的原生代币是 **HYPE**，其代币地址为：

```
0x7317beb7cceed72ef0b346074cc8e7ab
```

**委托流程（同时适用于两个网络）：**

1. **质押存入：**
   将代币从现货余额转入质押余额：
   - **Testnet：**
     ```bash
     ./hl-node --chain Testnet --key <delegator-wallet-key> staking-deposit <wei>
     ```
   - **Mainnet：**
     ```bash
     ./hl-node --chain Mainnet --key <delegator-wallet-key> staking-deposit <wei>
     ```

2. **委托代币：**
   将代币委托给验证者：
   - **Testnet：**
     ```bash
     ./hl-node --chain Testnet --key <delegator-wallet-key> delegate <validator-address> <amount-in-wei>
     ```
   - **Mainnet：**
     ```bash
     ./hl-node --chain Mainnet --key <delegator-wallet-key> delegate <validator-address> <amount-in-wei>
     ```

   可以添加 `--undelegate` 参数来取消委托。

3. **查看委托：**
   - **Testnet：**
     ```bash
     curl -X POST --header "Content-Type: application/json" --data '{ "type": "delegations", "user": <delegator-address>}' https://api.hyperliquid-testnet.xyz/info
     ```
   - **Mainnet：**
     使用对应的 Mainnet API 端点（如可用）。

4. **提取质押：**
   发起质押提取（需等待 5 分钟解绑期）：
   - **Testnet：**
     ```bash
     ./hl-node --chain Testnet --key <delegator-wallet-key> staking-withdrawal <wei>
     ```
   - **Mainnet：**
     ```bash
     ./hl-node --chain Mainnet --key <delegator-wallet-key> staking-withdrawal <wei>
     ```

   解绑期结束后，提取的资金会自动计入交易所余额。

---

## 运行验证节点

_注意：运行验证节点前，必须先完成上述非验证节点设置。_

### 生成配置

生成两个钱包：

- **验证者钱包：** 持有资金并接收委托奖励（冷钱包）。
- **签名者钱包：** 仅用于签署共识消息（热钱包）。

为简化配置，两个钱包也可以使用同一个地址。

为签名者钱包创建配置文件：

```bash
echo '{"key": "<signer-key>"}' > ~/hl/hyperliquid_data/node_config.json
```

请妥善保管 `<signer-key>` 和 `<validator-key>`。

### 确保验证者用户存在

签名者地址和验证者地址都必须拥有非零的永续合约 USDC 余额，才能发送签名操作。使用以下命令输出地址：

- **Testnet：**
  ```bash
  ~/hl-node --chain Testnet --key <signer-key> print-address
  ~/hl-node --chain Testnet --key <validator-key> print-address
  ```
- **Mainnet：**
  ```bash
  ~/hl-node --chain Mainnet --key <signer-key> print-address
  ~/hl-node --chain Mainnet --key <validator-key> print-address
  ```

### 加入网络

Testnet 的验证者集合完全无需许可。

- **注册并自我委托：**

  在 **Testnet** 上（自我委托 10,000，即 1000000000000 wei）：

  ```bash
  ~/hl-node --chain Testnet --key <validator-key> send-signed-action '{"type": "CValidatorAction", "register": {"profile": {"node_ip": {"Ip": "1.2.3.4"}, "signer": "<signer-address>", "name": "...", "description": "..." }, "initial_wei": 1000000000000}}'
  ```

  在 **Mainnet** 上：

  ```bash
  ~/hl-node --chain Mainnet --key <validator-key> send-signed-action '{"type": "CValidatorAction", "register": {"profile": {"node_ip": {"Ip": "1.2.3.4"}, "signer": "<signer-address>", "name": "...", "description": "..." }, "initial_wei": 1000000000000}}'
  ```

请确保向其他验证者开放端口 4000-4010。目前只使用 4001-4006，但将来可能会使用该范围内的其他端口。请向公网开放这些端口，或者配置防火墙以允许验证者访问；验证者可在状态快照的 `c_staking` 中找到。请注意，验证者集合和 IP 地址都是动态的。

### 运行验证节点

- **Testnet：**
  ```bash
  curl https://binaries.hyperliquid-testnet.xyz/Testnet/hl-visor > hl-visor && ./hl-visor run-validator
  ```
- **Mainnet：**
  ```bash
  curl https://binaries.hyperliquid.xyz/Mainnet/hl-visor > hl-visor && ./hl-visor run-validator
  ```

> **调试提示：** 如需立即查看 stderr 并禁用自动重启，请运行：
>
> - **Testnet：**
>   ```bash
>   ./hl-node --chain Testnet run-validator
>   ```
> - **Mainnet：**
>   ```bash
>   ./hl-node --chain Mainnet run-validator
>   ```

如需加快启动速度，请使用已知且可靠的对等节点。对等节点可以设置 `reserved_peer_ips`，以始终允许指定 IP 连接。

- **Testnet：**
  ```bash
  echo '{ "root_node_ips": [{"Ip": "1.2.3.4"}], "try_new_peers": false, "chain": "Testnet", "reserved_peer_ips": [] }' > ~/override_gossip_config.json
  ```
- **Mainnet：**
  ```bash
  echo '{ "root_node_ips": [{"Ip": "1.2.3.4"}], "try_new_peers": false, "chain": "Mainnet", "reserved_peer_ips": ["5.6.7.8"] }' > ~/override_gossip_config.json
  ```

### 开始参与验证

首次注册或更改 IP 后，验证者会自动进入 jailed 状态，即最初不会参与共识。当看到预期输出流式写入以下路径后：

```
~/hl/data/node_logs/consensus/hourly/{date}/{hour}
```

发送以下操作以开始参与共识：

- **Testnet：**
  ```bash
  ~/hl-node --chain Testnet --key <signer-key> send-signed-action '{"type": "CSignerAction", "unjailSelf": null}'
  ```
- **Mainnet：**
  ```bash
  ~/hl-node --chain Mainnet --key <signer-key> send-signed-action '{"type": "CSignerAction", "unjailSelf": null}'
  ```

如需退出共识，即执行“自我监禁”，请发送以下操作，并等待验证者退出活跃集合后再关闭节点：

- **Testnet：**
  ```bash
  ~/hl-node --chain Testnet --key <signer-key> send-signed-action '{"type": "CSignerAction", "jailSelf": null}'
  ```
- **Mainnet：**
  ```bash
  ~/hl-node --chain Mainnet --key <signer-key> send-signed-action '{"type": "CSignerAction", "jailSelf": null}'
  ```

### 监禁机制

性能和在线率对于 Mainnet L1 至关重要。为此，HyperBFT 共识采用了一项关键机制：监禁（jailing）。验证者被监禁后仍可通过向对等节点转发消息来参与共识网络，但不会投票或提议区块。为避免被监禁，建议与按质押权重计算至少三分之一的验证者之间保持不超过 200 毫秒的双向延迟。

验证者被监禁后，只能通过 `unjailSelf` 操作解除监禁；该操作只有在 L1 时间超过“jailed until”时间后才会成功。自我监禁不会延长监禁期限。

如果验证者反复被监禁，请检查 stdout 是否有崩溃迹象或其他异常日志。`~/hl/data/node_logs/status/` 中的日志也可能有助于诊断延迟或连接问题。

### 发布锚定报价资产利率

为支持[锚定报价资产](https://hyperliquid.gitbook.io/hyperliquid-docs/hypercore/aligned-quote-assets)，验证者需运行 [`aqa-publisher`](https://github.com/native-markets/aqa-publisher)。该二进制程序是发布锚定报价资产利率的参考实现。活跃验证者每天在 UTC 时间 22:00 通过 [`validatorL1Stream`](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#validator-vote-on-risk-free-rate-for-aligned-quote-asset) 操作发布一次投票。验证者应使用专用代理密钥发布该利率，并在验证节点之外的另一台机器上运行。

```bash
# 克隆参考实现
git clone https://github.com/native-markets/aqa-publisher

# 填写验证者钱包并选择网络
cd aqa-publisher && cp .env.example .env && vim .env

# 通过 Docker 安排后台运行
docker build -t aqa-publisher .   # 构建镜像
docker-compose up -d              # 运行服务
docker-compose logs -f            # 查看日志
```

### 告警

建议验证者设置告警系统，以保持最佳在线率。

- **Testnet 示例（Slack 告警）：**
  ```bash
  echo '{"testnet_slack_channel": "C000...", "slack_key": "Bearer xoxb-..."}' > ~/hl/api_secrets.json
  ```
  测试 Slack 告警配置：
  ```bash
  ~/hl-node --chain Testnet send-slack-alert "hello hyperliquid"
  ```

对于 **Mainnet**，请使用类似配置；如有需要，请使用 Mainnet 专用的密钥和频道。

### 哨兵节点

验证者应将机器的大部分资源用于运行共识，而不是为大量非验证节点提供服务或运行开销较高的本地服务器。
验证者可以在 `~/hl/hyperliquid_data/node_config.json` 中指定对等节点 IP，例如 `"sentry_ips": ["1.2.3.4", "5.6.7.8"]`，最多连接两个非验证节点。
哨兵节点应由验证者自行运行，可以用作公共根对等节点、API 服务器、EVM RPC 等。

---

## 日志

`node_logs/consensus` 目录包含共识算法发送和接收的大部分消息，通常可用于调试。

例如，如需检查 `2024-12-10T09:25` 左右是否向验证者 `0x5ac9...` 发送了 Vote 消息，可以运行：

```bash
grep destination...0x5ac9 ~/hl/data/node_logs/consensus/hourly/20241210/9 | grep T09:25 | grep Vote
```

出现问题的验证者可能会在自己没有提议区块的轮次遇到超时。在共识日志中搜索 `suspect` 有助于确定原因，而该问题通常与被监禁有关。

子进程的崩溃日志写入：

```
~/hl/data/visor_child_stderr/{date}/{node_binary_index}
```

---

## 验证者端点

查看当前验证者信息：

- **Testnet：**
  ```bash
  curl -X POST --header "Content-Type: application/json" --data '{ "type": "validatorSummaries"}' https://api.hyperliquid-testnet.xyz/info
  ```
- **Mainnet：**
  使用对应的 Mainnet 端点（如可用）。

更改验证者资料（例如更新 IP 地址）：

- **Testnet：**
  ```bash
  ~/hl-node --chain Testnet --key <validator-key> send-signed-action '{"type": "CValidatorAction", "changeProfile": {"node_ip": {"Ip": "1.2.3.4"}, "name": "..."}}'
  ```
- **Mainnet：**
  ```bash
  ~/hl-node --chain Mainnet --key <validator-key> send-signed-action '{"type": "CValidatorAction", "changeProfile": {"node_ip": {"Ip": "1.2.3.4"}, "name": "..."}}'
  ```

其他验证者资料选项包括：

- `disable_delegations`：设为 true 时禁止委托。
- `commission_bps`：设置验证者在剩余质押奖励按委托质押比例分配前收取的奖励比例。默认值为 10000，表示所有奖励均归验证者所有；该值不允许提高。
- `signer`：允许验证者设置一个用于签署共识消息的热地址。

---

## Mainnet 非验证节点种子对等节点

如需在 Mainnet 上运行非验证节点，`~/override_gossip_config.json` 中必须至少包含一个 IP 地址。

可以通过 API 查询近期可用的对等节点列表：

```bash
curl -X POST --header "Content-Type: application/json" --data '{ "type": "gossipRootIps" }' https://api.hyperliquid.xyz/info
```

验证者社区还运行了多个独立的根对等节点，供 Mainnet 非验证节点连接。

| 运营方                        | 根节点 IP       | 地点 |
| ----------------------------- | --------------- | ---- |
| ASXN                          | 64.31.48.111    | 日本 |
| ASXN                          | 64.31.51.137    | 日本 |
| B-Harvest                     | 180.189.55.18   | 韩国 |
| B-Harvest                     | 180.189.55.19   | 韩国 |
| Nansen x HypurrCollective     | 72.46.86.185    | 日本 |
| Nansen x HypurrCollective     | 72.46.86.159    | 日本 |
| Hypurrscan                    | 13.230.78.76    | 日本 |
| Hypurrscan                    | 52.195.133.97   | 日本 |
| Infinite Field                | 52.68.71.160    | 日本 |
| Infinite Field                | 13.114.116.44   | 日本 |
| LiquidSpirit x Rekt Gang      | 79.127.159.173  | 日本 |
| LiquidSpirit x Rekt Gang      | 199.254.199.194 | 日本 |
| Imperator.co                  | 23.81.40.69     | 日本 |
| Imperator.co                  | 212.95.58.62    | 德国 |
| Enigma                        | 109.123.230.189 | 日本 |
| TMNT                          | 31.223.196.172  | 日本 |
| TMNT                          | 31.223.196.238  | 日本 |
| ValiDAO                       | 72.46.87.141    | 新加坡 |
| Hyperbeat x P2P.org x Hypio   | 199.254.199.12  | 日本 |
| Luganodes                     | 35.74.132.113   | 日本 |
| Luganodes                     | 35.79.2.229     | 日本 |
| HypurrCorea: SKYGG x DeSpread | 23.81.41.3      | 日本 |
| HypurrCorea: SKYGG x DeSpread | 15.235.231.247  | 新加坡 |
| Purrposeful x HyBridge x PiP  | 199.254.199.48  | 日本 |
| Purrposeful x HyBridge x PiP  | 64.34.83.57     | 日本 |

---

## 流式传输内存池交易

对延迟敏感的用户可以在 `~/override_gossip_config.json` 中设置 `split_client_blocks: true`，将尚未提交的内存池交易流式写入 `~/hl/data/mempool_txs/{date}`。这些交易会在节点提交前立即广播，因此该文件不包含响应。如需记录此类数据，节点与验证网络之间的所有对等节点都必须启用 `split_client_blocks`。未来网络升级后，可能会为所有节点启用此设置，而无需配置该选项。

默认情况下，内存池交易会以随机顺序流式发送给对等节点。节点可以在 `~/hl/file_mod_time_tracker/node_gossip_priority_config.json` 中设置 `{"enabled": true}`，以遵循链上 gossip 拍卖的优先级顺序。

## 故障排除

子进程的崩溃日志写入：

```
~/hl/data/visor_child_stderr/{date}/{node_binary_index}
```

---
