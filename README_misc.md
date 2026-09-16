This file contains optional configuration. Refer to `README.md` the essential information.

## Running as a System Service
Many node operators prefer to run the node as a system service.

Create the system service config file:
```
sudo nano /etc/systemd/system/hl-visor.service
```

Add the required information to the config, replace ALL instances of USERNAME:
```
[Unit]
Description=HL-Visor Non-Validator Service
After=network.target

[Service]
Type=simple
User=USERNAME
WorkingDirectory=/home/USERNAME
ExecStart=/home/USERNAME/hl-visor run-non-validator
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target

```
Enable the service:
```
sudo systemctl enable hl-visor.service
```

Start the service:
```
sudo systemctl start hl-visor
```

And finally to follow the logs use command:
```
journalctl -u hl-visor -f
```

### Running with Docker
To select the three lowest-scoring Mainnet root nodes, install the generated
gossip configuration, and deploy the full Docker stack, run:

```bash
./deploy_node.sh
```

The deployment stops before changing the running containers if seed selection
or generated-config validation fails. It returns successfully only after the
node info API is responsive and the orderbook container remains running.

To build the node, run:

```bash
docker compose build
```

To run the node, run:

```bash
docker compose up -d
```

## Additional Configuration
The default number of gossip peers for non-validating nodes is 8. To configure a different number between 8 and 100 inclusive, put that integer as `n_gossip_peers` in `override_gossip_config.json`. This does not require restarting the node to take effect.

To override the public IP address of the node:
```
echo "1.2.3.4" > ~/hl/override_public_ip_address
```

## 流式盘口模式（2026-09-16）

Compose 使用节点 `--stream-with-block-info --disable-output-file-buffering`。
orderbook 固定消费流式输入，已移除自身的 `--independent-l4` 和 `--stream-with-block-info` 开关。
它在内存中聚合事件，以 `node_fast_block_times` 封块，通过有界阻塞队列直接交给处理器；
L4 同时按事件发布，不生成或读取 `node_*_streaming_by_block` 副本。
协议、启动恢复与队列限制见 `../order_book_server_cpp/README.md`。

原始流式日志使用 `NODE_STREAMING_RETENTION_MINUTES`，默认 120 分钟。
恢复依赖保留窗口内一个已完成的 ABCI 快照以及它之后连续的原始事件和 timing。
历史批量目录沿用原清理配置。本次任务已停止 alpha1、alpha2，升级采集器不会自动启动策略。
