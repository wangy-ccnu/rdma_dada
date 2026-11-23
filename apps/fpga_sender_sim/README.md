# fpga_sender_sim

`fpga_sender_sim` 是 Project VDIF v1 的 UDP 测试发送端。Station 身份只来自 VDIF
header，不从源 IP/port 推断。schema v1 保留原有功能测试模式，由操作系统选择源地址和
端口；schema v2 显式绑定 source IP/port，一个进程模拟一个 Station；schema v3 在同一
固定 source IP/port 和同一 UDP socket 上模拟一组 `station_ids`。

```bash
cmake --build build --target fpga_sender_sim --parallel
./build/fpga_sender_sim config/fpga_sender_sim.example.json
./build/fpga_sender_sim config/fpga_sender_sim.paced.example.json
```

示例采用 CI8、TFP/IQ payload、`512 samples/packet` 和 `1 us/sample`，因此每个 packet
覆盖 `512 us`。32-byte header 加 4096-byte payload 形成 4128-byte UDP datagram，适合
配置的 9000-byte IPv4 path MTU。

## 时间与模式

- `BURST`：按 group index 尽快发送，用于第一版功能和丢包重排测试；
- `REALTIME`：要求所有发送端配置相同、且仍在未来的 `start_utc`，程序等待该 UTC，并按
  `group_index × nsamp_per_packet × sample_interval_ps` 的绝对时间发送；
- `PACED`（schema v2/v3）：所有物理 sender 使用共同的未来 `start_utc`，按
  `transmit.target_gbps` 的 UDP datagram payload 速率发送；schema v3 的
  `time.group_count` 是天文时间组数，总包数为 `group_count × station_ids.size()`；
- schema v3 对每个时间组发送本机全部 Station，下一组轮换首个 Station，避免固定
  Station 永远先到或后到；组内所有 Station 保持完全相同的 VDIF 时间 key；
- `sample_interval_ps` 使用十进制字符串，避免浮点数造成不同服务器的时间 key 不一致；
- `frame_number_within_second` 是当前秒内 packet 起始时间的零基 ordinal，不要求每秒
  group 数为整数。

## 确定性 payload

TFP 中每个复数 sample 按 IQ 分量写入。分量 bit pattern 为：

```text
u = (station_id + 7*group + 3*t + 5*f + 11*p + component)
    mod 2^component_bits
component: I=0, Q=1
```

CI8 写一个 byte；CI16 按 little-endian 写两个 byte。该值按 two's-complement 解释，因此
可以根据 Station、group、T/F/P 在接收端独立计算期望结果。

schema v2/v3 的 `payload_mode=REPEAT_TEMPLATE` 在启动时为每个配置的 Station 生成一次
payload。每个 packet 复用模板内容填充发送槽，并生成 32-byte VDIF header；两种
发送后端使用同一生成路径。`DETERMINISTIC` 继续逐 group 使用上述公式。

## UDP batch 与统计

Linux `PACED` 路径预分配 `batch_packets` 个 record 和 `mmsghdr/iovec` 描述符，通过
`sendmmsg()` 批量发送；macOS 使用相同 UDP 契约的单包 fallback。source port 只模拟
不同 FPGA 流，所有流仍发送到同一个接收端口。

进程结束时输出一行 JSON，包含 source/destination、Station ID 列表、逐 Station
scheduled/sent 闭合、target/actual payload Gbps、PPS、packet/byte/batch/retry/
failure/overrun 计数、实际发送模板的
`payload_prefix_hex` 和 `SEND`/`SENDMMSG` backend。接收端验收应使用该前缀核对首个
Station 的 ATFP 数据，不能在控制器中写死某个 payload 值。
测速必须使用足够长的窗口；2% 速率门禁由测试控制端执行。

`PACED` 可用 `fpga_sender_sim CONFIG.json --progress-1hz` 开启进度 JSONL。发送期间按
现有 pacing 检查点约每秒输出并刷新一行 `sender_progress`，并在发送路径进入和退出时
各记录一次。`accepted_packets` 是本地 UDP socket 已接受的包数，不代表接收端已收到；
`completed_station_groups` 只统计所有 Station 均已被接受的组。最后完整组的 epoch、
秒、frame 和零基 ordinal 在没有完整组时均为 `null`。正常结束的汇总行保持不变。

## RAW_PACKET 发包对照

Linux 上用 `-DBUILD_RAW_PACKET_SENDER=ON` 额外构建
`fpga_sender_sim_raw_packet`（仅需 libibverbs，不依赖 PSRDADA）。
该程序用 `CONFIG.json --raw-packet DEVICE PORT SOURCE_MAC DESTINATION_MAC`
发送与 socket 后端相同的 IPv4/UDP/VDIF 数据，支持 `--progress-1hz`；
`--probe-only` 只创建并释放发送资源，不发包。要求发端测试程序具备
`CAP_NET_RAW`，网卡支持 RAW_PACKET IPv4/UDP 校验和卸载。提交数
`tx_posted_packets` 和完成数 `tx_completed_packets` 均不代表接收成功，
实发和实收以 NIC 计数和接收记录为准。

版本化实网对照使用 `scripts/task8c_rate_point.py` 的
`--receiver-host qtpulsar4 --pipeline-stage receive --compute-consumer dbnull`，
配合 `--same-host-sender-cpus CPU,CPU` 和 `--sender-backend SENDMMSG` 或
`RAW_PACKET`。RAW_PACKET 也支持只填一个 CPU，由一个发端发送全部 Station。
该 receive-only 路径只测到 raw ring；发端未达到限速门槛时，仍按实发包数
核对接收和 raw 字节闭合。

单核 60G ATFP 解包诊断使用 `--qtp4-buffer-profile one-second-60g`，
配合 `--pipeline-stage unpack --direct-unpack-nt --same-host-sender-cpus 12`。
此配置固定 60 秒正式＋1 秒准备、469 Station、每块 53 组、raw 74 块和
compute 75 块，保留接收等待、占用与 unpack 计时证据。默认并行补零；
相同几何的串行对照用 `--unpack-missing-fill-mode serial`。
默认内存门槛仅计 NUMA1 空闲页；明确允许估算可回收文件页时才使用
`--allow-numa-file-cache`，不主动清缓存。

## 故障注入

- `drop_groups`：不发送指定 group；
- `duplicate_groups`：指定 group 连续发送两次完全相同的 datagram；
- `invalid_header_groups`：将 Project VDIF Word 7 保留字段置为非零。

三个列表必须严格递增、索引小于 `group_count`，且彼此不能重叠。每次 `send` 都必须返回
完整 record 长度，否则进程以失败退出。
