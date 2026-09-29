# Node 与系统每秒监控

服务：`hyperliquid-system-monitor.service`。只依赖系统 Python 3、SQLite 和 Docker CLI。

- 每秒写入一条系统监控记录。
- 默认保留最近 **24 小时**；启动时清理一次，之后每 **300 秒**批量删除过期记录。
  过期数据最多多保留约五分钟，不逐秒执行 DELETE。
- 数据库：`node/data/system-monitor/monitor.sqlite`；区块时序明细也保留在同一数据库，按相同规则清理。
  SQLite 复用删除后释放的页，数据库文件不会每次删除后立即缩小。
- 服务使用 root 读取各进程 `/proc/PID/io`，只保存进程名、PID 和启动时钟，不保存命令行或环境变量。
- 自动重新识别 node 容器、cgroup 和 `hl-node` PID，支持容器重建及进程重启。

## 记录内容

| 数据 | 来源与口径 |
| --- | --- |
| node_ingress 的 P50/P95/最大值、区块数、高度范围 | `node/data/node_fast_block_times/YYYYMMDD`；`begin_block_wall_time - block_time` |
| 区块处理耗时 P95/最大值 | 同一日志的 `apply_duration` |
| nvme0n1 读/写/总吞吐、读写 IOPS | Linux 块设备累计计数的每秒增量；吞吐为十进制 MB/s |
| r_await/w_await、aqu-sz、util_pct | 请求平均等待/完成时间、平均队列深度、设备忙碌时间比例 |
| node 容器 I/O、CPU 压力 | 实际 node cgroup 的 `io.pressure` / `cpu.pressure`；保存 total、avg10/60/300 和每秒阻塞占比 |
| node 容器 CPU 使用量 | `cpu.stat` 的增量，100% 表示一个逻辑 CPU |
| 系统 I/O/CPU 压力、CPU 忙碌、iowait、steal、Dirty/Writeback | `/proc/pressure`、`/proc/stat`、`/proc/meminfo` |
| 写盘量最多的 5 个进程 | PID、进程名、启动 ticks、读写 MB/s、取消写入量；按 `(PID, start_ticks)` 区分 PID 复用 |
| 采样质量 | 实际间隔、采集耗时、时钟跳变、进程读取权限、区块日志积压和最近区块年龄 |

每条记录覆盖 `[start_ns, end_ns)`，时间为 UTC。速率按实际单调时钟间隔计算。
区块按 **begin_block_wall_time** 归入对应采样窗口，不按日志读取时间归类。
迟到的区块记录会补齐已有窗口的延迟统计，因此最新一两条记录可能暂未包含全部区块。
没有区块时，区块数为 0、分位数为 NULL，不把缺数据当成零延迟。

原始时序文件只增量读取，首次读取每个已有文件的末尾 256 KiB；支持跨 UTC 日期、半行写入及文件替换。
服务停机期间的磁盘/进程采样无法补录。进程若在两次采样之间启动并退出，可能无法计入进程排行。
进程 `write_bytes` 是内核对任务的 I/O 归账，受缓存和回写影响，不能直接相加当作设备同秒吞吐。
`%util` 不是带宽配额使用率；容器 PSI 反映容器整体阻塞，不能单凭它认定磁盘带宽是 node_ingress 的原因。

## 管理与查看

在 `/home/ec2-user/hl` 中执行：

```sh
sudo systemctl status hyperliquid-system-monitor.service
python3 node/monitor/monitor.py --status
python3 node/monitor/monitor.py --export-csv /tmp/node-monitor-last-hour.csv --minutes 60
```

CSV 包含延迟统计、设备/系统/node 指标和进程排行 JSON；导出文件必须尚不存在。
手动导出的 CSV 不属于服务数据库，不参与自动清理。

安装或更新 unit：

```sh
sudo install -d -o root -g ec2-user -m 2775 /home/ec2-user/hl/node/data/system-monitor
sudo install -m 0644 node/monitor/hyperliquid-system-monitor.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now hyperliquid-system-monitor.service
```

Python 源码更新后执行 `sudo systemctl restart hyperliquid-system-monitor.service`。
采样器独占数据库旁的 `monitor.lock`，防止重复启动。

## 检查

```sh
python3 -m unittest discover -s node/monitor/tests -v
sudo python3 node/monitor/monitor.py --database /tmp/node-monitor-smoke.sqlite --samples 10
```

自动测试覆盖吞吐与 PSI 单位、PID 复用、迟到区块补齐、去重、跨日文件读取、五分钟清理节奏及停机后的保留窗口。
清理仅作用于本服务数据库中的 `samples`、`blocks`；不使用文件 mtime 删除其他数据目录。
