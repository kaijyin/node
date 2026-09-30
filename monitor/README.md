# Node 与系统每秒监控

服务：`hyperliquid-system-monitor.service`。只依赖系统 Python 3、SQLite 和 Docker CLI。

- 每秒写入一条系统监控记录。
- 默认保留最近 **24 小时**；启动时清理一次，之后每 **300 秒**批量删除过期记录。
  过期数据最多多保留约五分钟，不逐秒执行 DELETE。
- 数据库：`node/data/system-monitor/monitor.sqlite`；区块时序明细也保留在同一数据库，按相同规则清理。
  SQLite 复用删除后释放的页，数据库文件不会每次删除后立即缩小。
- 服务使用 root 读取各进程 `/proc/PID/stat` 和 `/proc/PID/io` 的增量，记录每秒 CPU 和磁盘 I/O 排名。
- 只对上榜进程读取可执行文件、命令行和 cgroup；不读取环境变量。命令行读取上限为 2048 字节，截断和读取失败均有标记。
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
| CPU 最高的 5 个进程 `top_cpu` | 同一采样间隔内 `utime + stime` 的增量；100% 表示一个逻辑 CPU，不包括已回收子进程的 CPU |
| 磁盘读写总量最高的 5 个进程 `top_io` | 按 `read_bytes + write_bytes` 的增量排名，包含只读进程；分别记录读/写/总 MB/s |
| 写盘量最多的 5 个进程 `top_writers` | 保留原写盘排名，记录读写 MB/s 和取消写入量 |
| 每个上榜进程的身份 | PID、PPID、进程名、启动 ticks、完整可执行文件路径、命令行和 cgroup；按 `(PID, start_ticks)` 区分 PID 复用 |
| monitor 自身开销 `monitor` | 进程 CPU 使用率、RSS MiB；另记录进程扫描耗时 `process_scan_ms` 和采集/构建指标耗时 `collection_ms` |
| 采样质量 | 实际间隔、采集耗时、时钟跳变、进程读取权限、区块日志积压和最近区块年龄 |

每条记录覆盖 `[start_ns, end_ns)`，时间为 UTC。速率按实际单调时钟间隔计算。
区块按 **begin_block_wall_time** 归入对应采样窗口，不按日志读取时间归类。
迟到的区块记录会补齐已有窗口的延迟统计，因此最新一两条记录可能暂未包含全部区块。
没有区块时，区块数为 0、分位数为 NULL，不把缺数据当成零延迟。

原始时序文件只增量读取，首次读取每个已有文件的末尾 256 KiB；支持跨 UTC 日期、半行写入及文件替换。
服务停机期间的磁盘/进程采样无法补录。进程若在两次采样之间启动并退出，可能无法计入进程排行。
进程 `write_bytes` 是内核对任务的 I/O 归账，受缓存和回写影响，不能直接相加当作设备同秒吞吐。
`top_io` 衡量该进程在所有块设备上的读写吞吐，不是文件占用空间或单独一块设备的指标。`/proc/PID/io` 还可能包含已等待退出子进程的归账，父进程回收子进程时可能出现一次跳增；不能将所有 PID 的归账值相加推算磁盘实际吞吐。
`%util` 不是带宽配额使用率；容器 PSI 反映容器整体阻塞，不能单凭它认定磁盘带宽是 node_ingress 的原因。

进程排名来自相邻采样的差值，不使用 `ps %CPU` 的进程生命周期平均值。采样期间新建进程从零计数；此前已存在但本轮才可见的进程不当作突发用量。
同一进程跨排名只读取一次详情；每秒刷新命令行，以跟踪同 PID 下的 `exec()`。若进程已退出或 PID 被复用，保留采到的用量并标记 `command_status`，不关联新进程的指令。
常见显式密钥参数（如 `--key`、`--private-key`、`--token`、`--password`、Authorization header）会替换为 `[REDACTED]`，并设置 `command_redacted`。这不是对任意内嵌 shell/Python 代码的全面脱敏。

采样不执行每秒 `ps`/`top`/`iotop` 子进程，CPU 计数复用原本已读取的 stat。unit 继续限制为最多一个逻辑 CPU 的 20% 和 192 MiB 内存。`collection_ms` 包括进程详情及指标构建，不包括 SQLite 写入和定期清理；自身 CPU 指标覆盖前后快照间的 Python 进程 CPU 消耗，外部 Docker CLI 的 CPU 不计入该进程值。

## 管理与查看

在 `/home/ec2-user/hl` 中执行：

```sh
sudo systemctl status hyperliquid-system-monitor.service
python3 node/monitor/monitor.py --status
python3 node/monitor/monitor.py --export-csv /tmp/node-monitor-last-hour.csv --minutes 60
```

CSV 包含延迟统计、设备/系统/node 指标和进程排行 JSON；导出文件必须尚不存在。
新增 `top_cpu_json`、`top_io_json`、`monitor_json`，保留 `top_writers_json`。新记录的 `metrics_version=2`；旧记录与新记录可混合导出，旧记录缺失的新增排名输出空列表。
手动导出的 CSV 不属于服务数据库，不参与自动清理。

`--top-processes N` 控制三份排名各自保留的数量（默认 5，范围 1–50）；旧参数名 `--top-writers N` 仍然可用。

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

自动测试覆盖 CPU 增量、只读进程排名、PID 复用、命令行截断/脱敏/退出竞争、混合版本 CSV，以及原有区块补齐、去重和保留窗口。
清理仅作用于本服务数据库中的 `samples`、`blocks`；不使用文件 mtime 删除其他数据目录。
