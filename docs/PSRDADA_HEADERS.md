# PSRDADA Ring Header v2 手册

> **本地实现，待服务器验收。** 本文描述波束形成端的 `PIPELINE_VERSION 2`。当前[公开代码](../include/rdma_dada/pipeline/dada_header.h)仍使用 v1，v2 代码和测试尚未发布。各版本的验证范围见[项目状态](PROJECT_STATUS.md)。

RAW、Compute 和 Output 各有一份固定字段表，所有输出产品共用同一份 Output 表。网络输入沿用[前端 Project VDIF v1](../doc/PROJECT_VDIF_PROFILE_V1.md)。从 Output 向搜索服务器发包的方案见[Beam UDP 与搜索端设计稿](BEAM_UDP_SEARCH_HEADERS.md)。

| Ring | Header 文件 | 写入者 → 读取者 | `NSAMP` 示例值 | 字段数 |
| --- | --- | --- | ---: | ---: |
| [RAW · Ring A](#raw) | `raw.header` | `rdma2dada` → `vdif_unpack_worker` | 13312 | 28 |
| [Compute · Ring B](#compute) | `unpacked.header` | `vdif_unpack_worker` → `pipeline_worker` | 13312 | 27 |
| [Output · Ring D](#output) | `output.header` | `pipeline_worker` → 后续计算或落盘程序 | 104 | 31 |

每次传输先写一个 4096 B 的 ASCII header。每行由字段名、空格、值和换行符组成，末尾用零字节填满。字段值使用可打印 ASCII 字符，不能包含 `#` 或首尾空格。`TRANSFER_SIZE` 以十进制写入，最多 20 位数字。实际读取以每块有效字节数和 EOD 为准。

三个 ring 统一用 `NSAMP` 表示每个 Block 的时间维度 T 的长度，用 `TSAMP` 表示相邻时间采样点的间隔。Header 按满块填写，满块时长为 `NSAMP × TSAMP`，单位 µs。

写端根据观测计划和当前阶段的数据布局生成 `NSAMP`、`NBIT`、`RESOLUTION` 和 `BYTES_PER_SECOND`，这四项不能独立配置。`BYTES_PER_SECOND` 和 `TRANSFER_SIZE` 只统计当前 ring 的数据区。各 ring 按自身的满块字节数和满块时长计算字节率，四舍五入到整数 B/s。字节率无需为 `RESOLUTION` 的整数倍。

同一份观测计划下，三个 ring 共用一个 `CONFIG_ID`。读端先与 `resolved_observation.json` 中的配置标识核对，再按当前阶段校验样本格式、轴顺序、采样间隔和块大小。

零星缺包时，解包程序在 Compute 数据中对缺失天线对应的时间和通道位置补零，保持时间轴和天线顺序不变，并在解包统计中记录缺包数。任一配置的 Station 缺席或异常退出时，立即终止整次传输并停止接收链。

示例为 469 根天线、4 个通道、单极化、350 个波束的 Power 观测。计划时长 59.99616 s，原始采样间隔 1 µs，每 128 点求一次均值。

<a id="raw"></a>

## 1. RAW · Ring A · `raw.header`

| 字段 | 示例值 | 用途 | 含义与取值 |
| --- | --- | --- | --- |
| `HDR_VERSION` | `1.0` | 格式识别 | PSRDADA ASCII header 的格式版本。 |
| `HDR_SIZE` | `4096` | 读写边界 | header 总长度，单位 B，含末尾补零。 |
| `PIPELINE_VERSION` | `2` | 协议识别 | 本项目的 ring 字段及数据布局版本。 |
| `DATA_STAGE` | `RAW` | 阶段识别 | `RAW` 表示带 VDIF 包头的原始记录。 |
| `ORDER` | `TFP` | 包内布局 | 从慢到快为时间、通道、极化。天线由 VDIF 包头的 Station ID 标识。 |
| `SAMPLE_FORMAT` | `CI8` | 样本解码 | `CI8` 由两个有符号 8 位补码整数构成，先 I（实部），后 Q（虚部）。 |
| `NBIT` | `16` | 样本位宽 | 每个完整复电压样本的位数。`CI8` 为 16 bit。 |
| `NANT` | `469` | 解包 | 配置的天线总数。一个完整时间组内每根天线各有一条记录。 |
| `NSAMP` | `13312` | 时间轴 | 满块的 T 轴长度，单位为采样点。 |
| `NCHAN` | `4` | 频率轴 | 每个时间点的通道数，即 F 轴长度。 |
| `NPOL` | `1` | 极化轴 | 每个通道的极化数，即 P 轴长度，取 1 或 2。 |
| `POL_LABELS` | `UNKNOWN` | 极化解释 | 按输入顺序列出极化标签。双极化写 `X,Y`，单极化写已知标签，未知时写 `UNKNOWN`。 |
| `UTC_START` | `2026-08-26-00:00:00` | 时间定位 | 观测起始 UTC，格式为 `YYYY-MM-DD-hh:mm:ss`。 |
| `MJD_START` | `61278` | 时间定位 | 观测起始时刻的修正儒略日，单位为日。由 `UTC_START` 换算，日内时间以小数表示。 |
| `TSAMP` | `1` | 时间轴 | 相邻时间采样点的间隔，单位 µs。 |
| `FIRST_CHANNEL_ID` | `100` | 通道映射 | 连续频率通道的首个全局编号。 |
| `CENTER_FREQUENCY_HZ` | `1250000000` | 频率定位 | 观测频段的中心频率，单位 Hz。 |
| `BANDWIDTH_HZ` | `4000000` | 频率定位 | 所选通道覆盖的总带宽，单位 Hz。 |
| `OBSERVATION_ID` | `full-30.2505Gbps-60s-20260829T033639Z` | 观测索引 | 关联本次观测的配置、数据和运行记录。 |
| `TELESCOPE` | `CA` | 观测归档 | 望远镜标识。 |
| `CONFIG_ID` | `9bd0f8383d3a94b2784a8bd107dcc9ffca189e32f0caf1d00bdca34f53996905` | 配置校验 | 观测配置的 SHA-256 标识，覆盖包格式、天线顺序、采样参数、数据布局、块大小、处理链和权重文件内容。 |
| `PACKET_FORMAT_ID` | `project-vdif-v1` | 解包 | `project-vdif-v1` 每条记录含 32 B 小端 VDIF 包头，随后为单天线采样载荷。 |
| `BLOCK_BYTES` | `50336832` | 块边界 | 标称满块的字节数，包含所有记录的 VDIF 包头。 |
| `RESOLUTION` | `4128` | 记录对齐 | 单天线一条完整 VDIF 记录的字节数。本例为 32 B 包头加 4096 B 载荷。 |
| `BYTES_PER_SECOND` | `3781312500` | 数据率 | 所有天线的记录总字节率，单位 B/s。计入 VDIF 包头，排除网络头。 |
| `TRANSFER_SIZE` | `226864229760` | 传输规划 | 计划时间组数乘 `NANT × RESOLUTION`，单位 B，按无符号 64 位整数记录。 |
| `OBS_OFFSET` | `0` | 分段定位 | 当前段起点相对整次观测起点的字节偏移，按本 ring 的数据格式计，首段为 0。 |
| `FILE_SIZE` | `0` | 文件分卷 | 每个文件计划写入的数据字节数。0 表示未指定分卷大小。 |

- **满块时长与数据率**　本例满块时长为 `13312 × 1 µs = 13.312 ms`。标称字节率为 `BLOCK_BYTES × 10⁶ / (NSAMP × TSAMP) = 3781312500 B/s`。
- **时间定位**　RAW 的 T 轴是观测计划定义的逻辑时间轴。RAW 按 VDIF 记录存放，乱序或缺包时，块内各天线实际覆盖的时间范围可能不同。解包程序从与 `CONFIG_ID` 匹配的 `resolved_observation.json` 读取起始时标、组周期和计划组数，按每条记录的 VDIF 时间戳定位样本。

<a id="compute"></a>

## 2. Compute（Unpack 输出）· Ring B · `unpacked.header`

| 字段 | 示例值 | 用途 | 含义与取值 |
| --- | --- | --- | --- |
| `HDR_VERSION` | `1.0` | 格式识别 | PSRDADA ASCII header 的格式版本。 |
| `HDR_SIZE` | `4096` | 读写边界 | header 总长度，单位 B，含末尾补零。 |
| `PIPELINE_VERSION` | `2` | 协议识别 | 本项目的 ring 字段及数据布局版本。 |
| `DATA_STAGE` | `UNPACKED` | 阶段识别 | `UNPACKED` 表示已去掉 VDIF 包头、按天线重排的复电压。 |
| `ORDER` | `ATFP` | 块内布局 | 从慢到快为天线、时间、通道、极化。每根天线在块内占一个连续区段。 |
| `SAMPLE_FORMAT` | `CI8` | 样本解码 | `CI8` 由两个有符号 8 位补码整数构成，先 I（实部），后 Q（虚部）。 |
| `NBIT` | `16` | 样本位宽 | 每个完整复电压样本的位数。`CI8` 为 16 bit。 |
| `NANT` | `469` | 天线轴 | A 轴长度。天线顺序由观测计划的 `station_ids` 指定。 |
| `NSAMP` | `13312` | 时间轴 | 满块的 T 轴长度，单位为采样点。 |
| `NCHAN` | `4` | 频率轴 | 每个时间点的通道数，即 F 轴长度。 |
| `NPOL` | `1` | 极化轴 | 每个通道的极化数，即 P 轴长度，取 1 或 2。 |
| `POL_LABELS` | `UNKNOWN` | 极化解释 | 按输入顺序列出极化标签。双极化写 `X,Y`，单极化写已知标签，未知时写 `UNKNOWN`。 |
| `UTC_START` | `2026-08-26-00:00:00` | 时间定位 | 观测起始 UTC，格式为 `YYYY-MM-DD-hh:mm:ss`。 |
| `MJD_START` | `61278` | 时间定位 | 观测起始时刻的修正儒略日，单位为日。由 `UTC_START` 换算，日内时间以小数表示。 |
| `TSAMP` | `1` | 时间轴 | 同一天线相邻时间点的间隔，单位 µs。重排和补零保持采样间隔不变。 |
| `FIRST_CHANNEL_ID` | `100` | 通道映射 | 连续频率通道的首个全局编号。 |
| `CENTER_FREQUENCY_HZ` | `1250000000` | 频率定位 | 观测频段的中心频率，单位 Hz。 |
| `BANDWIDTH_HZ` | `4000000` | 频率定位 | 所选通道覆盖的总带宽，单位 Hz。 |
| `OBSERVATION_ID` | `full-30.2505Gbps-60s-20260829T033639Z` | 观测索引 | 关联本次观测的配置、数据和运行记录。 |
| `TELESCOPE` | `CA` | 观测归档 | 望远镜标识。 |
| `CONFIG_ID` | `9bd0f8383d3a94b2784a8bd107dcc9ffca189e32f0caf1d00bdca34f53996905` | 配置校验 | 观测配置的 SHA-256 标识，覆盖包格式、天线顺序、采样参数、数据布局、块大小、处理链和权重文件内容。 |
| `BLOCK_BYTES` | `49946624` | 块边界 | 标称满块的字节数。 |
| `RESOLUTION` | `3752` | 逻辑帧大小 | 一个时间点上全部天线的总字节数，等于 `NANT × NCHAN × NPOL × NBIT / 8`。 |
| `BYTES_PER_SECOND` | `3752000000` | 数据率 | 去掉 VDIF 包头后的复电压字节率，单位 B/s，等于 `RESOLUTION × 10⁶ / TSAMP`。 |
| `TRANSFER_SIZE` | `225105592320` | 传输规划 | 计划时间点数乘 `RESOLUTION`，含缺包补零位置，单位 B，按无符号 64 位整数记录。 |
| `OBS_OFFSET` | `0` | 分段定位 | 当前段起点相对整次观测起点的字节偏移，按本 ring 的数据格式计，首段为 0。 |
| `FILE_SIZE` | `0` | 文件分卷 | 每个文件计划写入的数据字节数。0 表示未指定分卷大小。 |

满块形状为 `[NANT, NSAMP, NCHAN, NPOL] = [469, 13312, 4, 1]`，须满足 `NSAMP × RESOLUTION = BLOCK_BYTES`。`ATFP` 中同一时刻的数据分散在各天线区段内，`RESOLUTION` 表示这些数据的字节总数。末块不足一整块时，用 `有效字节数 / RESOLUTION` 作为实际 T 轴长度，按此长度计算各天线区段的起点。

<a id="output"></a>

## 3. Output · Ring D · `output.header`

| 字段 | 示例值 | 用途 | 含义与取值 |
| --- | --- | --- | --- |
| `HDR_VERSION` | `1.0` | 格式识别 | PSRDADA ASCII header 的格式版本。 |
| `HDR_SIZE` | `4096` | 读写边界 | header 总长度，单位 B，含末尾补零。 |
| `PIPELINE_VERSION` | `2` | 协议识别 | 本项目的 ring 字段及数据布局版本。 |
| `DATA_STAGE` | `OUTPUT` | 阶段识别 | 固定写 `OUTPUT`，产品类型由 `PRODUCTS` 指定。 |
| `PRODUCTS` | `POWER` | 产品解码 | 波束复电压写 `VOLTAGE`，逐极化功率写 `POWER`，四个相干产品按存储顺序写 `AA,BB,AB_REAL,AB_IMAG`。 |
| `ORDER` | `TFPB` | 数据布局 | 各轴从慢到快排列。电压和功率用 `TFPB`（时间、通道、极化、波束），相干产品用 `TFBS`（时间、通道、波束、产品）。 |
| `SAMPLE_FORMAT` | `F32` | 样本解码 | 复电压用 `CF32`，先实部后虚部。功率和相干产品用 `F32`。每个浮点分量均为小端 IEEE 754 单精度。 |
| `NBIT` | `32` | 样本位宽 | 每个完整输出元素的位数。`CF32` 为 64 bit，`F32` 为 32 bit。 |
| `NSAMP` | `104` | 时间轴 | 满块的 T 轴长度，单位为采样点。 |
| `NCHAN` | `4` | 频率轴 | 每个时间点的通道数，即 F 轴长度。 |
| `NPOL` | `1` | 极化解释 | 输入极化数。`TFPB` 用作 P 轴长度。`TFBS` 下为 2，S 轴长度由 `PRODUCTS` 的项目数确定。 |
| `POL_LABELS` | `UNKNOWN` | 极化解释 | 按输入顺序列出极化标签。双极化写 `X,Y`，单极化写已知标签，未知时写 `UNKNOWN`。 |
| `NBEAM` | `350` | 波束轴 | 输出波束数，即 B 轴长度。 |
| `UTC_START` | `2026-08-26-00:00:00` | 时间定位 | 观测起始 UTC，格式为 `YYYY-MM-DD-hh:mm:ss`。 |
| `MJD_START` | `61278` | 时间定位 | 观测起始时刻的修正儒略日，单位为日。由 `UTC_START` 换算，日内时间以小数表示。 |
| `TSAMP` | `128` | 时间轴 | 相邻输出时间点的间隔，单位 µs。每 K 个输入时间点积分一次时，取输入间隔的 K 倍。 |
| `FIRST_CHANNEL_ID` | `100` | 通道映射 | 连续频率通道的首个全局编号。 |
| `CENTER_FREQUENCY_HZ` | `1250000000` | 频率定位 | 观测频段的中心频率，单位 Hz。 |
| `BANDWIDTH_HZ` | `4000000` | 频率定位 | 所选通道覆盖的总带宽，单位 Hz。 |
| `OBSERVATION_ID` | `full-30.2505Gbps-60s-20260829T033639Z` | 观测索引 | 关联本次观测的配置、数据和运行记录。 |
| `TELESCOPE` | `CA` | 观测归档 | 望远镜标识。 |
| `CONFIG_ID` | `9bd0f8383d3a94b2784a8bd107dcc9ffca189e32f0caf1d00bdca34f53996905` | 配置校验 | 观测配置的 SHA-256 标识，覆盖包格式、天线顺序、采样参数、数据布局、块大小、处理链和权重文件内容。 |
| `WEIGHTS_ID` | `gpu-pressure-f4-p1-a469-b350-i8-v1` | 权重追溯 | 生成波束所用的权重标识。 |
| `CONVERSION_SCALE` | `0.0078125` | 数值解释 | 整数电压转浮点电压时已应用的缩放系数。 |
| `WEIGHTS_SCALE` | `0.0078125` | 数值解释 | 权重反量化时已应用的缩放系数。 |
| `BLOCK_BYTES` | `582400` | 块边界 | 标称满块的字节数。 |
| `RESOLUTION` | `5600` | 帧对齐 | 一个输出时间帧的字节数，包含所有通道、波束及对应极化或相干产品。 |
| `BYTES_PER_SECOND` | `43750000` | 数据率 | 最终产品的字节率，单位 B/s，等于 `RESOLUTION × 10⁶ / TSAMP`。 |
| `TRANSFER_SIZE` | `2624832000` | 传输规划 | 计划输出时间点数乘 `RESOLUTION`，单位 B，按无符号 64 位整数记录。 |
| `OBS_OFFSET` | `0` | 分段定位 | 当前段起点相对整次观测起点的字节偏移，按本 ring 的数据格式计，首段为 0。 |
| `FILE_SIZE` | `0` | 文件分卷 | 每个文件计划写入的数据字节数。0 表示未指定分卷大小。 |

- **电压与功率**　`TFPB` 满块形状为 `[NSAMP, NCHAN, NPOL, NBEAM]`，每帧为 `NCHAN × NPOL × NBEAM × NBIT / 8` B。功率按每路极化独立计算，取复电压模平方。
- **相干产品**　`TFBS` 满块形状为 `[NSAMP, NCHAN, NBEAM, S]`，每帧为 `NCHAN × NBEAM × S × NBIT / 8` B。`S` 为 `PRODUCTS` 中逗号分隔的项目数。双极化 X、Y 对应四项，依次为 X 自功率、Y 自功率、`X × conj(Y)` 的实部和虚部。
- **满块校验**　须满足 `NSAMP × RESOLUTION = BLOCK_BYTES`。本例每 128 个输入点求一次均值，`NSAMP = 13312 / 128 = 104`，Power 满块形状为 `[104, 4, 1, 350]`，覆盖 `104 × 128 µs = 13.312 ms`。积分长度及求和或均值方式由 `CONFIG_ID` 对应的观测计划给出。
- **末块读取**　不足一整块时，用 `有效字节数 / RESOLUTION` 作为实际 T 轴长度。整次计划输出 `TRANSFER_SIZE / RESOLUTION = 468720` 个时间点，共 4506 个满块和一个 96 点末块。末块形状为 `[96, 4, 1, 350]`，header 中的 `NSAMP` 保持 104。
