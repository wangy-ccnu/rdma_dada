# SABRE: The Streaming Array Beamforming and Reception Engine

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="doc/images/sabre-beamforming.png">
  <img src="doc/images/sabre-beamforming.gif" width="1440" alt="SABRE sends phased array signals through the RAW and Compute rings to a GPU. The GPU forms multiple beams and writes them to the Output ring. / 多组相控阵的信号经 RAW 和 Compute 环进入 GPU，合成的多波束数据写入 Output 环。">
</picture>

SABRE forms multiple beams in real time from the voltage streams of a radio telescope array.
It uses an RDMA-capable network interface to receive Project VDIF packets over UDP, aligns samples
from all antennas, and combines them on a GPU. The output can be complex beam voltages, power per
polarization, or dual-polarization coherency products. Power and coherency products support optional
time integration.

SABRE 是面向射电望远镜阵列的实时多波束形成系统。它通过支持 RDMA 的网卡接收 UDP 承载的
Project VDIF 数据包，对齐各天线的电压采样，再由 GPU 合成多个波束。系统可输出波束复电压、
各极化的功率或双极化相干产品。功率和相干产品均可按需进行时间积分。

[Architecture / 系统架构](doc/PIPELINE_ARCHITECTURE.md) ·
[Configuration / 观测配置](config/README.md) ·
[Ring headers / 环形缓冲区头](doc/PIPELINE_ARCHITECTURE.md#header-propagation-across-a-d) ·
[Project status / 项目状态](docs/PROJECT_STATUS.md)

## Data flow / 数据流

Three PSRDADA ring buffers connect the receiver, CPU unpacker, GPU processor, and output consumer.

三个 PSRDADA 环形缓冲区串联接收、CPU 解包、GPU 处理和下游读取。

| Ring | Writer / 写入进程 | Data | 数据内容 |
| --- | --- | --- | --- |
| RAW | [`rdma2dada`](apps/rdma2dada/README.md) | Project VDIF records with a 32-byte header and a `TFP` payload | 每条记录含 32 字节的 Project VDIF 包头和 `TFP` 载荷 |
| Compute | [`vdif_unpack_worker`](apps/vdif_unpack_worker/README.md) | Time-aligned complex voltages from all antennas, `ATFP/CI8` | 所有天线按时间对齐的复电压，布局为 `ATFP/CI8` |
| Output | [`pipeline_worker`](apps/pipeline_worker/README.md) | Beam voltages (`TFPB/CF32`), power (`TFPB/F32`), or coherencies (`TFBS/F32`) | 波束复电压（`TFPB/CF32`）、功率（`TFPB/F32`）或相干产品（`TFBS/F32`） |

### Reception / 接收

A single receive thread manages one queue pair and one completion queue. Each receive request uses
two scatter/gather entries (`NSGE=2`). The NIC sends the 42-byte Ethernet/IPv4/UDP header to scratch
memory and writes the VDIF record directly into a RAW slot. The receiver keeps two RAW blocks open
to publish records in order and signal end of data (EOD) after the final block.

单个接收线程管理一个队列对和一个完成队列。每个接收请求指定两个缓冲区（`NSGE=2`）。
网卡将 42 字节的 Ethernet/IPv4/UDP 头写入临时缓冲区，将 VDIF 记录直接写入 RAW 环的对应位置。
接收进程同时管理两个 RAW 块，按序发布数据，并在末块后发送数据结束标记（EOD）。

### Unpacking and beamforming / 解包与波束形成

The unpacker uses the order of `station_ids` for the antenna axis. Each full Compute block covers the same
time interval for every antenna. On the GPU, the worker transposes and scales `ATFP/CI8` samples into
`TFPA/CF32` before applying the beamforming weights. In Stokes mode, it publishes the two
auto-powers and the real and imaginary parts of the cross product `X × conj(Y)`.

解包进程按 `station_ids` 的顺序排列天线轴，每个 Compute 满块覆盖所有天线的同一时间段。GPU 将 `ATFP/CI8`
数据转置、缩放并转换为 `TFPA/CF32`，再应用波束形成权重。Stokes 模式按顺序输出 X、Y 两路自功率，
以及互相关量 `X × conj(Y)` 的实部和虚部。

| Axis / 轴 | A | T | F | P | B | S |
| --- | --- | --- | --- | --- | --- | --- |
| English | Antenna | Time | Frequency | Polarization | Beam | Coherency product |
| 中文 | 天线 | 时间 | 频率 | 极化 | 波束 | 相干产品 |

## Ring headers / 环形缓冲区头

Each ring starts a transfer with one 4,096-byte ASCII header. The data blocks that follow contain
only records or samples. The observation compiler derives the headers from the observation settings
and the processing chain.

每个环在一次传输开始时写入一个 4,096 字节的 ASCII 头，后续数据块只存放记录或采样。
观测配置编译器根据观测参数和处理链生成各环的头文件。

| Ring | Header / 头文件 | Contents | 内容 |
| --- | --- | --- | --- |
| RAW | `raw.header` | Observation start time, antenna count, and VDIF record layout | 观测起始时间、天线数和 VDIF 记录布局 |
| Compute | `unpacked.header` | Reordered voltage layout and payload byte rate | 重排后的电压数据布局和载荷字节率 |
| Output | `output.header` | Beam count, output product, and sampling interval | 波束数、输出产品和采样间隔 |

Time integration changes the output sampling interval (`TSAMP`). For example, averaging every
128 samples turns 13,312 samples at 1 µs into 104 samples at 128 µs. Both blocks span 13.312 ms.

时间积分会改变输出采样间隔（`TSAMP`）。例如，每 128 点求一次均值后，输入满块的 13,312 个
采样点变为 104 个输出点，采样间隔从 1 µs 变为 128 µs。两个块均覆盖 13.312 ms。

## Linux build / Linux 构建

The full pipeline requires a C++11 compiler, CMake 3.18 or later, `pkg-config`, the development
files for libibverbs and PSRDADA, and CUDA Toolkit 12.0 or later. We recommend CMake 3.24 or later
for CUDA builds. The default CUDA architecture is `86` (RTX 3090).

完整流水线需要 C++11 编译器、CMake 3.18 及以上版本、`pkg-config`、libibverbs 和 PSRDADA 开发文件，
以及 CUDA Toolkit 12.0 及以上版本。构建 CUDA 模块时建议使用 CMake 3.24 及以上版本。
默认 CUDA 架构为 `86`（RTX 3090）。

**Full pipeline / 完整流水线**

```bash
BUILD_RDMA_PIPELINE=ON USE_CUDA=ON bash scripts/build.sh
ctest --test-dir build --output-on-failure
```

**RDMA reception without CUDA / RDMA 接收，不启用 CUDA**

```bash
BUILD_RDMA_PIPELINE=ON USE_CUDA=OFF bash scripts/build.sh
ctest --test-dir build --output-on-failure
```

**CUDA algorithms only / 仅构建 CUDA 算法模块**

```bash
BUILD_RDMA_PIPELINE=OFF USE_CUDA=ON bash scripts/build.sh
ctest --test-dir build -L cuda --output-on-failure
```

**PSRDADA reference revision / PSRDADA 参考版本** `151198ea3ec4a3a237f51e6217a5a2d7ff39194e`

## Observation configuration / 观测配置

Start with [`config/observation.example.json`](config/observation.example.json). It defines reception
and unpacking with an empty `processing.modules` list. Check the configuration before generating
the shared plan and ring headers. Choose an output directory that does not yet exist.

从 [`config/observation.example.json`](config/observation.example.json) 开始。示例中的
`processing.modules` 为空，仅配置接收和解包。先检查配置，再生成各进程共用的观测计划和各环的头文件。
请选择尚不存在的输出目录。

```bash
./build/observation_config_compile --config config/observation.example.json --preflight-only
./build/observation_config_compile --config config/observation.example.json --output-dir observation-artifacts
```

Use `ring_plan.json` to size the rings. All workers read the same `resolved_observation.json`.
When disk recording is enabled, `blocks_per_file` sets the number of data blocks per `.dada` file.

按 `ring_plan.json` 创建各环。所有进程读取同一份 `resolved_observation.json`。
启用落盘时，`blocks_per_file` 指定每个 `.dada` 文件包含的数据块数。

### GPU processing / GPU 处理

For beamforming, save a copy of the example as `config/observation.json` and specify the
[processing modules and weights](apps/pipeline_worker/README.md). The beam dimension of the NPY
weights and the selected modules determine the output block size. The compiler also generates
`output.header` and two internal snapshots, `converted.header` and `beamformed.header`.

如需形成波束，请将示例另存为 `config/observation.json`，并指定[处理模块和权重](apps/pipeline_worker/README.md)。
NPY 权重的波束维度和所选模块共同决定输出块大小。编译器还会生成 `output.header`，
并将两个中间阶段的元数据保存为 `converted.header` 和 `beamformed.header`。

```bash
./build/observation_config_compile --config config/observation.json --output-dir beamforming-artifacts
```

Create the Compute and Output rings using `beamforming-artifacts/ring_plan.json` before starting the GPU worker.

按 `beamforming-artifacts/ring_plan.json` 创建 Compute 和 Output 环后，再启动 GPU 处理进程。

```bash
./build/pipeline_worker beamforming-artifacts/resolved_observation.json
```

For a 30 Gb/s planning target, add `--budget-payload-gbps 30` to the compiler command.
The `gpu_pipeline_budget` section of `validation_report.json` reserves 20% of the block interval
and estimates stage throughput, host–device transfers, and GPU memory requirements.

如需按 30 Gb/s 估算资源需求，可在编译命令中添加 `--budget-payload-gbps 30`。
`validation_report.json` 中的 `gpu_pipeline_budget` 预留每个块间隔的 20%，
并估算各阶段所需吞吐量、主机与 GPU 之间的传输量和显存用量。

### Configuration tools / 配置工具

Inspect the [Project VDIF v1 packet format](doc/PROJECT_VDIF_PROFILE_V1.md) and the block sizes
in the legacy pipeline configuration. The conversion tool accepts a legacy `KEY=VALUE` file.

检查 [Project VDIF v1 包格式](doc/PROJECT_VDIF_PROFILE_V1.md)及旧版流水线配置的块大小。
转换工具可将旧版 `KEY=VALUE` 配置转为 JSON。

```bash
./build/packet_format_inspect config/packet_formats/frontend.example-v1.json
./build/pipeline_config_inspect config/pipeline.example.json
python3 scripts/convert_config_to_json.py config/pipeline.example.conf pipeline.converted.json
```

## Tests / 测试

[`scripts/task8c_rate_point.py`](scripts/task8c_rate_point.py) runs four test topologies and records
stage counters, process IDs, and cleanup results for each run.

[`scripts/task8c_rate_point.py`](scripts/task8c_rate_point.py) 支持四种测试拓扑，
逐轮记录各阶段计数、进程标识和清理结果。

| Mode / 模式 | Data path | 数据路径 |
| --- | --- | --- |
| `receive` | UDP senders → RAW | UDP 发送端 → RAW 环 |
| `unpack` | UDP senders → RAW → Compute | UDP 发送端 → RAW 环 → Compute 环 |
| `gpu` | Test writer → Compute → Output | 测试写入进程 → Compute 环 → Output 环 |
| `full` | UDP senders → RAW → Compute → Output | UDP 发送端 → RAW 环 → Compute 环 → Output 环 |

Reception and unpacking passed separate tests at approximately 30 Gb/s. In end-to-end tests with
469 simulated array elements, a receiver with four 32 GB memory modules sustained an aggregate UDP
payload rate of 30.249 Gb/s without record loss. Both Power and Stokes passed three 60-second runs
after one warm-up run per mode.

接收和解包分别通过了约 30 Gb/s 的测试。在 469 阵元模拟输入的全链路测试中，配备四条 32 GB 内存的
接收服务器以 30.249 Gb/s 的 UDP 总载荷速率运行。Power 和 Stokes 两种模式各预热一次，
再各完成三轮 60 秒的正式测试，六轮均无丢包。

[Testing guide / 测试指南](docs/agents/testing.md) · [Results index / 结果索引](docs/results/README.md)

## Repository layout / 目录结构

| Path / 路径 | Purpose | 用途 |
| --- | --- | --- |
| [`apps/`](apps/README.md) | Receiver, unpacker, GPU worker, and simulated sender | 接收、解包、GPU 处理和模拟发送进程 |
| [`config/`](config/README.md) | Observation examples and [packet profiles](config/packet_formats/README.md) | 观测配置示例与[包格式定义](config/packet_formats/README.md) |
| `include/rdma_dada/`, `src/` | Interfaces and implementations for configuration, data blocks, headers, and I/O | 配置、数据块、头信息和 I/O 的接口与实现 |
| [`modules/`](doc/ALGORITHM_MODULE_CONTRACTS.md) | Algorithms and their input and output layouts | 算法模块与输入输出布局 |
| `tools/` | Configuration inspection and storage diagnostics | 配置检查和存储诊断 |
| `scripts/` | Build, launch, and test scripts | 构建、启动和测试脚本 |
| `tests/` | Unit and integration tests | 单元测试和集成测试 |

Scripts launch applications, which manage the rings and run the selected modules.
Modules exchange metadata and block views through `AlgorithmModule` and depend only on the pipeline
and configuration interfaces. Applications access PSRDADA and libibverbs through the I/O layer.

脚本启动应用进程，应用负责管理各环并运行所选模块。算法模块通过 `AlgorithmModule` 交换元数据和数据块视图，
只依赖流水线与配置接口。应用通过 I/O 层访问 PSRDADA 和 libibverbs。
