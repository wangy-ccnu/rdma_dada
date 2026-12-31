# SABRE 项目状态

更新于 2026-12-31 · 默认分支 `pipeline-architecture` · [公开代码基线 `78352ab`](https://github.com/wangy-ccnu/rdma_dada/tree/78352abca33460dd9eff5c4878b0f293eef7b22b)

**469 阵元的端到端测试已在 qths1 上通过。** 使用一张 RTX 3090，Power 和 Stokes
各完成三轮 60 秒测量，UDP 总载荷速率约 30.249 Gb/s，六轮均无丢包。35 Gb/s 的
通过记录只覆盖 qtpulsar4 的接收与解包。60 Gb/s 接收与解包的单轮诊断观察到持续积压。

## 接口与发布范围

| 接口 | 进度 | 使用范围 |
| --- | --- | --- |
| 前端 Project VDIF v1 | 已实现并验收 | 每条记录含 32 字节包头和 `TFP` 载荷。包格式见[前端协议](../doc/PROJECT_VDIF_PROFILE_V1.md) |
| 波束形成端 PSRDADA Header v1 | 当前公开实现 | [版本常量](../include/rdma_dada/pipeline/dada_header.h)为 1。历史服务器验收适用于相应实验版本与配置 |
| 波束形成端 PSRDADA Header v2 | 本地开发完成，待服务器验收 | RAW、Compute、Output 各有 28、27、31 个字段。`NSAMP` 表示满块时间轴长度。本地可移植测试 56/56 通过。实现和测试代码尚未发布 |
| Beam UDP 与搜索端 Header v3 | 设计稿，尚未实现 | 计划按波束路由，接收后拼接各频段。搜索端两个环的版本号 3 为建议值 |

v2 的本地测试关闭了 RDMA 和 CUDA，覆盖配置编译、头部生成、读回和字段校验。
真实 PSRDADA 共享内存、RDMA 实网和 CUDA 全链路仍需单独验证。网络包格式和
PSRDADA 环的版本分别管理。

## 当前数据流与进程边界

```text
多 Station UDP / Project VDIF
  -> rdma2dada（1 个 QP、1 个 CQ、1 个接收线程，NSGE=2）
  -> RAW 环（32 字节 VDIF 头 + TFP 载荷）
  -> vdif_unpack_worker（并行解析、时间对齐、按序发布）
  -> Compute 环（ATFP/CI8 复电压）
  -> pipeline_worker
       H2D -> ComplexConvert(ATFP/CI8 -> TFPA/CF32)
       -> Beamform -> [Power | Stokes] -> [TimeIntegrate] -> D2H
  -> Output 环
       -> dada_dbnull 或 dada_dbdisk
```

各进程共用由 Observation JSON 编译出的 `resolved_observation.json`。
`station_ids` 定义天线轴的顺序。编译器校验记录与块的尺寸，生成环配置、各阶段的
4096 字节头、校验报告和 SHA256 清单。GPU 中间结果保存在同一进程的设备缓冲区。
性能测试使用 `dada_dbnull -s -z` 排空数据，检查落盘内容时使用 `dada_dbdisk`。

### 应用

| 组件 | 已有能力 | 验收范围与后续工作 |
| --- | --- | --- |
| [`fpga_sender_sim`](../apps/fpga_sender_sim/README.md) | 多源模拟、固定源端口、定速发包和错误注入，支持 SENDMMSG 与 Linux RAW_PACKET | SENDMMSG 已有正式基线。RAW_PACKET 高速结果列入诊断 |
| [`rdma2dada`](../apps/rdma2dada/README.md) | 按目的地址和端口筛选流量，网卡分离网络头并将 VDIF 记录直接写入 RAW 环。停止时排空 1 秒 | 约 30 Gb/s 正式通过。80 Gb/s 单次接收少 110 包 |
| [`vdif_unpack_worker`](../apps/vdif_unpack_worker/README.md) | Station 映射、乱序重排、零星缺包补零、尾块与 EOD，支持私有窗口或直写 Compute 环 | 约 30 Gb/s 和特定配置的 35 Gb/s 正式通过。当前直写默认并行补零仍待正式回归 |
| [`pipeline_worker`](../apps/pipeline_worker/README.md) | `SYNCHRONOUS_DIRECT` 单槽或 `STAGED_PIPELINE` 1–4 槽。注册整个 Compute 环，按块序发布结果 | 469 阵元的 Power、Stokes 已通过约 30 Gb/s 全链路验收 |
| [分阶段测试控制器](../scripts/task8c_rate_point.py) | 支持 `receive`、`unpack`、`gpu`、`full`，记录 CPU、NUMA、队列、环、时间窗和端口配置 | 已有重复验收基线。记录每轮计数、错误、EOD 和清理结果 |
| [结果索引](results/README.md) | 按拓扑、速率、日期和配置检索 JSON/CSV 结果，保留经核实的失败记录 | 公开索引仅收录选定实验。原始运行文件单独保存 |
| `dada2rdma` 与 `pipelinectl` | 已定义输出发包、运行编排和进程监督的职责 | 待实现 |

直接调用 `vdif_unpack_worker` 默认使用 `window-copy + memcpy`。选择
`direct-compute-ring` 后可以启用非临时写入（NT），缺失载荷默认并行补零，也可显式
选择串行。直写模式由协调线程按序发布，支持 [48 或 75 个物理块](../src/io/psrdada/direct_compute_ring_store.cpp)。
60 Gb/s 的 ATFP 配置使用 RAW 74 块、Compute 75 块、每块 53 组、8 个工作线程。
2026-11-10 的 qths2 测试覆盖 14 项、每项三轮，共 252 个 CPU/PSRDADA 用例，
当时尚未启用默认并行补零。

### 算法模块

| 模块 | 输入 → 输出 | 状态 | 备注 |
| --- | --- | --- | --- |
| `vdif_unpack` | raw VDIF/TFP → payload-only ATFP/CI8 | 完成约 30 Gb/s 的 1/2/4 线程对照 | 各轮 P95 服务时间的中位数依次为 28.38、11.24、9.05 ms。后两组按 13.312 ms 块间隔估算的余量为 18.43% 和 47.09% |
| `host_to_device` | host bytes → device bytes | 已验收 | 异步 CUDA copy，由 worker stream 调用 |
| `complex_convert` | ATFP CI8/CI16 → TFPA CF32 | 已验收 | CUDA fused transpose/convert/scale，worker 第一版输入 CI8 |
| `beamform` | TFPA CF32 + FPAB weights → TFPB CF32 | 已验收 | CPU oracle，CUDA FP32/TF32，NPY 权重，A→B |
| `power` | TFPB CF32 → TFPB F32 | 已验收 | 实部平方加虚部平方，CPU/CUDA |
| `stokes` | TFPB CF32, P=2 → TFBS F32 | 已验收 | AA、BB、AB_REAL、AB_IMAG，CPU/CUDA |
| `time_integrate` | TFPB/TFBS F32 → 缩短 T 的 F32 | 已验收，优化暂缓 | SUM/MEAN，block-local，性能优化待整链证据驱动 |
| `device_to_host` | device bytes → host bytes | 已验收 | 异步 CUDA copy，由 worker stream 调用 |
| 通用 module registry | 配置模块列表 → 兼容链 | 待开发 | 当前 worker 使用固定合法链，registry 在整链基线后开发 |

Power 和 Stokes 互斥，可分别追加时间积分。Stokes 要求 `NPOL=2`，按顺序输出
`AA,BB,AB_REAL,AB_IMAG` 四项相干产品。下游可以据此推导 I、Q、U、V。
当前生产处理链的输入为 `ATFP/CI8`。原来的串行 `TFPA` 解包路径已由并行 `ATFP` 解包取代。详见[模块契约](../doc/ALGORITHM_MODULE_CONTRACTS.md)。

## 正式验收与性能边界

除特别注明外，性能验收先预热一次，再正式测量至少三次，每轮检查记录数、块数、
输出字节数、EOD、稳态运行和资源清理。网络速率统计 UDP 载荷，包含 VDIF 头。
GPU-only 速率只统计写入 Compute 环的科学数据。后者绕过了网络和解包。

### 接收、解包与功能验证

| 范围 | 结果 | 说明 |
| --- | --- | --- |
| CPU 参考与 CUDA 数值 | 通过 | [`module-numerical-20260906T100000Z`](results/accepted-module-results.json) 覆盖五种操作、十个模块与后端组合，三轮通过。另有 H2D、D2H 和组合链验证 |
| PSRDADA 与 CUDA 集成 | 通过 | 公开基线的 worker 连续三轮通过头部、块尺寸、EOD 和资源清理检查。ATFP 解包覆盖满块、尾块、连续传输及补零 |
| 30 Gb/s 仅接收 | 正式通过 | 60 秒基线每轮接收和发布 54,505,814 条，无长度、CQ 或重投递错误。停止后排空约 1 秒，四轮 `completions_after_stop=0` |
| 30 Gb/s 接收放置对照 | 直写通过，中转复制失败 | 直写 `rdma2dada-30Gbps-60s-20260829T054121Z` 四轮计数闭合。中转复制 `rdma2dada-30Gbps-60s-20260829T055947Z` 三轮正式测量的缺口中位数为 0.541%，计入准备期发包。按[结果裁决](results/evidence-adjudications.json)保留 `PERFORMANCE_FAIL` |
| 30 Gb/s 接收与解包 | 正式通过 | 接收线程位于 CPU 13，解包使用 CPU 14–19，消费端位于 CPU 20，NUMA 1，准备期 1 秒。发送、接收、解包和消费计数一致 |
| 469 阵元解包线程对照 | 单线程失败，双线程和四线程通过 | [三组结果](results/unpack-worker-scaling-20260905.md)均含预热和三轮测量。单线程四轮均丢包，双线程与四线程的 P95 服务时间均低于 13.312 ms 块间隔 |
| qtpulsar4 约 30 Gb/s | 仅接收及直写＋NT 解包均通过 | 2026-11-18 每轮发送、接收、发布均为 55,873,377 包。Compute 环 48 块，串行补零，NT 回退为 0。实验编号 `rdma2dada-30.2505Gbps-60s-20261118T121835Z`、`unpack-30.2505Gbps-60s-20261118T124220Z` |
| qtpulsar4 35 Gb/s 接收与解包 | 仅所测配置通过 | 2026-11-19，`qtp4-unpack-sweep-6cb5cd7d0844-01` 实发 35.003458521–35.003458528 Gb/s，每轮 64,656,340 包计数闭合。4 线程、串行补零、RAW/Compute 为 16/48 块。qths1 的历史 35 Gb/s 配置未通过 |
| 直写默认并行补零 | 待正式回归 | 2026-11-19 小样本 12/12 和 6 对逐字节比较通过。此前正式测试使用串行补零 |

### 完整链路与科学数值

双阵元原型在 0.1 和 30 Gb/s 完成重复测试。生产规模的对照固定为 469 阵元、
350 波束、3 个 CUDA 槽，按每 128 个采样点求均值。Power 使用 4 个通道和 1 个极化，
Stokes 使用 2 个通道和 2 个极化。

| 实验 | Power | Stokes | 所测范围 |
| --- | --- | --- | --- |
| 2026-08-29，约 30.249 Gb/s | 3/3 通过 | 3/3 通过 | [公开索引](results/accepted-results.json)中的 `full-30.2505Gbps-60s-20260829T033639Z` 和 `full-30.2505Gbps-60s-20260829T075447Z` |
| 2026-10-29，qths2，2 × 32 GB | 1/3 无损 | 0/3 无损 | 直写＋NT。每轮正式段预期 54,957,420 包，缺包中位数分别为 162 和 147,370。首个计数缺口发生在发送与接收之间 |
| 2026-11-23，qths1，4 × 32 GB | 3/3 无损 | 3/3 无损 | 直写＋NT。每轮 60 秒，约 30.248564 Gb/s。输出、EOD 和清理通过 |
| 2026-11-24，qths1，双阵元已知电压 | 3/3，每轮 62,496 值 | 3/3，每轮 124,992 值 | 实发约 129 Mb/s。对求和与差分波束的 F32 读回值累计比较 562,464 次，逐值一致，无缺包。这一项验证数值正确性 |

11 月两项结果来自验收回传记录 `aj-full-power-stokes-20261123T103920Z` 和
`aj-science-20261124T024137Z-wr52`。公开索引尚未收录这两组原始汇总，双阵元验证工具
也未随本分支发布。两台接收机的内存配置不同，表中只报告各自的实测结果。

### GPU-only 吞吐

**2026 年 8 月，阻塞写入。** 当前公开分支的 [GPU 测试写入程序](../tools/gpu_pressure_writer.cpp)
在环满时等待。Power 单槽和三槽均完成 1 Gb/s 正确性测试及 30 Gb/s 重复压力测试。
`gpu-30Gbps-60s-20260829T113850Z` 和 `gpu-30Gbps-60s-20260829T114602Z` 实测约 30.368 Gb/s。
[历史索引](results/accepted-results.json)保留了两组更高负载的测试。

| 模式 | 通过的测试点 | 更高负载 |
| --- | --- | --- |
| 单槽 | `gpu-47.5Gbps-60s-20260829T123253Z`，实测约 47.549 Gb/s | 目标 50 Gb/s 的单次测试失败 |
| 三槽，提前传输一个输入块 | `gpu-90Gbps-60s-20260830T104917Z`，目标 90 Gb/s，实测 89.842–90.060 Gb/s | 92.1875 Gb/s 单次通过，正式第 1 轮失败。92.5 Gb/s 单次失败 |

**2026 年 11 月，固定节拍写入。** 该实验使用 469 阵元、350 波束、FP32 和 128 点均值积分，
Compute 和 Output 环各有 8 块。实验使用[固定节拍写入程序](https://github.com/wangy-ccnu/rdma_dada/blob/2bf4a93fd0e9c5d3976a250b9ad3f2e1b6ae1f2c/tools/gpu_pressure_writer.cpp)，
环满时记一次丢块并继续发下一块。下表给出完成三轮零丢块测量的最高测试点和相邻高负载的
失败轮。实测速率按 60 秒窗口内发布的载荷计算，排除两个预填充块。丢块率的分母为窗口内
按节拍计划写入的块数。

| 产品与执行模式 | 三轮无损实测中位数（Gb/s） | 下一档目标（Gb/s） | 失败轮实测（Gb/s） | 丢块数 / 计划块数 | 失败轮性质 |
| --- | ---: | ---: | ---: | ---: | --- |
| Power 单槽 | 47.549 | 50 | 48.834 | 227 / 7,560 | 预热 |
| Power 三槽 | 87.506 | 90 | 90.084 | 33 / 13,560 | 正式第 1 轮 |
| Stokes 单槽 | 45.152 | 47.5 | 46.850 | 105 / 7,140 | 单次探索 |
| Stokes 三槽 | 82.712 | 85 | 85.016 | 14 / 12,780 | 正式第 1 轮 |

Power 三槽在目标 90 Gb/s 的预热轮通过，Stokes 三槽在目标 85 Gb/s 的探索轮和预热轮
也通过，但均未完成三轮无损测量。Stokes 三槽在目标 90 Gb/s 的探索轮丢失 669/13,560 块。
因此 8 月的名义 90 Gb/s 只适用于阻塞写入。固定节拍实验的写入程序位于独立分支，
完整控制脚本版本和运行记录尚未随本分支发布。

编译器的 GPU 预算预留块间隔的 20%，报告各级吞吐需求、主机与设备之间的传输量和显存需求。
历史 30 Gb/s 预算的块处理时限为 11.184810 ms，RTX 3090 配置回归三轮通过。预算用于配置检查，实际吞吐以上述测量为准。

## 高吞吐诊断与未通过边界

| 范围 | 实测结果 | 判定 |
| --- | --- | --- |
| qtpulsar1 → qtpulsar4，双核 RAW_PACKET，目标 80 Gb/s 仅接收 | 单次实发约 79.997 Gb/s，发送 147,765,485 包，接收并发布 147,765,375 包，少 110 包 | 发端达率，无损接收未通过。`raw-packet-sendmmsg-80G-20261120T125317Z` |
| 同链路，单核 RAW_PACKET，目标 80 Gb/s 仅接收 | 单次实发 70.345 Gb/s，收发均为 147,765,485 包，耗时 69.37 秒 | 该轮零丢包，发端未达到目标。`raw-packet-single-core-80G-20261120T131630Z` |
| 同链路，单核 RAW_PACKET，60 Gb/s 接收与解包 | 实发 60.0015 Gb/s，发送 110,831,266 包，接收并发布 50,225,824 包，缺口 54.68%。RAW 环峰值 72/74 块，接收等待空块 29.60 秒。解包平均每块 30.88 ms，块间隔 13.68 ms | `PERFORMANCE_FAIL`，清理通过。`raw-single-unpack-60G-20261120T133232Z` |
| 8 线程并行补零，40 Gb/s 接收与解包 | 2026-11-19 单次正式段缺 9,277,270 包，约 12.76%。补零均值 0.599 ms，早期对照为 5.349 ms | `PERFORMANCE_FAIL`。两轮线程数和补零量不同，无法单独归因于并行补零 |
| qths1 ATFP/GATFP，80 Gb/s 本机离线重放 | 各重放一次，均无缺包，生产者无需等待空块。拷贝约 15.04/14.34 GB/s，RAW 服务 P95 为 6.66/7.52 ms | 未经过网卡、PSRDADA 或 GPU。GATFP 未显示优势，未合入。qtpulsar4 的 40 Gb/s 实网对照存在窗口问题，不用于布局比较 |

60 Gb/s 诊断中，解包耗时超过块到达间隔，RAW 环持续积压。增加环容量只能延后耗尽空块的时间。
该轮缺少相同配置的仅接收对照，无法精确分摊各阶段的缺包原因。补零可维持输出尺寸，
判断无损仍须逐级核对输入记录数。

## 剩余工作

1. 在真实 PSRDADA 环上验证 Header v2 的生成、读取、拒绝错误字段、尾块和连续传输，再验证 RDMA 与 CUDA 全链路的数值、吞吐、EOD 和清理。
2. 独立验收直写默认并行补零。保留缺包、补零、环占用、背压和清理记录，分开报告串行与并行结果。
3. 定位 60 和 80 Gb/s 的接收与解包瓶颈，在实际 ATFP 布局下按目标速率重复测量。
4. 验证长时间观测、连续传输、0.001%–0.1% 零星缺包和异常恢复。配置的 Station 缺席或异常退出时，应中止整次传输并停止接收链。
5. 按观测需求评估约 500 阵元、直接输出 I/Q/U/V 和 CI16 完整链路。当前 469 阵元结果只覆盖已测输入与输出格式。
6. 完成通用模块注册、`pipelinectl` 进程监督及 `dada2rdma` 按波束发送。多服务器控制目前保留在独立分支。

[测试命令](../tests/README.md) · [验收规程](agents/testing.md) · [结果索引说明](results/README.md)
