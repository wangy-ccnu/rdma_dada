# Beam UDP 打包、VDIF 头与搜索服务器 Ring Header

> **设计稿，尚未实现。** 本文为搜索端的 `SEARCH_RAW` 和 `SEARCH_INPUT` 两个 ring 建议使用 `PIPELINE_VERSION 3`。Beam UDP 发送、搜索端接收和频段拼接均未进行服务器验收。

波束形成服务器按频段分工，搜索服务器按 Beam 分工。每个 UDP 包只携带一个 Beam 在一个发送源上的数据。搜索服务器接收该 Beam 的所有频段，拼成连续的时频矩阵。

| 接口 | 数据单位 | 单极化 Power 示例 | 说明 |
| --- | --- | --- | --- |
| [Output → UDP](#packet) | 同一 Beam 的一个或多个连续整块 | 2 块，208 个时间点，4 个通道 | 每包 3328 B 科学数据 |
| [Beam VDIF](#vdif) | 每包一个 32 B 二进制头 | Beam 12，通道 4–7 | UDP 载荷共 3360 B |
| [解包前 SEARCH_RAW](#search-raw) | 每条记录保留 VDIF 头 | 满块容纳 140 条记录 | 28 个 ASCII 字段，`NSAMP 208`，`NCHAN 4` |
| [解包后 SEARCH_INPUT](#search-input) | 每块包含本机全部 Beam 的完整频段 | `BTFP [35,208,16,1]` | 29 个 ASCII 字段，`NSAMP 208`，`NCHAN 16` |
| [拼接与末包](#reassembly) | 按 Beam、时间、频率定位 | Beam 12 得到 `[208,16]` | 末块仅发布有效时间点 |

本设计以[波束形成端 Output v2](PSRDADA_HEADERS.md#output) 的块布局为输入。该接口已有本地实现，代码尚未发布。Beam 包的 `PROFILE_VERSION` 建议取 `2`，与搜索端 ring 的版本号分别管理。[前端 Project VDIF v1](../doc/PROJECT_VDIF_PROFILE_V1.md) 保持不变。

<a id="packet"></a>

## 1. 从 Output Block 到 UDP 包

### 1.1 发送源与目的服务器

每个发送源负责一段连续的全局通道，生成全部 Beam。观测计划为每个全局 Beam ID 指定一个目的 IP 和 UDP 端口。同一台搜索服务器的 Beam 可以共用端口和一对 ring。

本文用 4 个发送源、350 个 Beam、10 台搜索服务器举例。每台搜索服务器接收 35 个 Beam。源数、每源通道数和 Beam 分配由观测配置确定。

| 发送源 `STATION_ID` | 全局通道 | 每源输出 | 发往 Search 0 | 发往 Search 1 | 发往 Search 9 |
| ---: | --- | --- | --- | --- | --- |
| 0 | 0–3 | Beam 0–349 | Beam 0–34 | Beam 35–69 | Beam 315–349 |
| 1 | 4–7 | Beam 0–349 | Beam 0–34 | Beam 35–69 | Beam 315–349 |
| 2 | 8–11 | Beam 0–349 | Beam 0–34 | Beam 35–69 | Beam 315–349 |
| 3 | 12–15 | Beam 0–349 | Beam 0–34 | Beam 35–69 | Beam 315–349 |

同一次传输中，所有源统一起始时刻、采样间隔、产品及极化顺序、数值格式、每块时间点数、每包块数、每包通道数、包长和最后一个包的有效时间点数。相同 Beam ID 在各源对应同一指向。各源的通道区间互不重叠，合起来恰好覆盖计划频段。

### 1.2 产品与数据排列

轴名从慢到快排列。`B` 为波束，`T` 为时间，`F` 为频率通道，`P` 为极化，`S` 为相干产品。每个包包含本源的全部通道和该产品的全部分量。

| VDIF `PRODUCT_CODE` | DADA `PRODUCTS` | 格式 / `NBIT` | `NPOL` | 每通道元素数 L | Output | 包内 | 解包后 |
| ---: | --- | --- | --- | ---: | --- | --- | --- |
| 1 | `VOLTAGE` | `CF32` / 64 | 1 或 2 | `NPOL` | `TFPB` | `TFP` | `BTFP` |
| 2 | `POWER` | `F32` / 32 | 1 或 2 | `NPOL` | `TFPB` | `TFP` | `BTFP` |
| 3 | `AA,BB,AB_REAL,AB_IMAG` | `F32` / 32 | 2 | 4 | `TFBS` | `TFS` | `BTFS` |

`F32` 是小端 IEEE 754 单精度浮点数。`CF32` 按实部、虚部依次保存两个 `F32`。Power 保存每路极化的功率。当前 Stokes 模块输出两路自功率和交叉项 `A × conj(B)` 的实部、虚部，接收端保持这四项的顺序，不转换为 I/Q/U/V。`TSAMP` 直接取 Output 的时间采样间隔，积分前后共用同一产品编码。

### 1.3 配置阶段确定每包块数

**最小打包单位是一个 Output Block 中属于同一 Beam 的全部数据。** 单个 Beam 的一块数据不沿时间或频率拆分。发送端按上表从交错的 Output 数据中提取各 Beam，按时间顺序拼接同一 Beam 的连续块。`BLOCK_BYTES / NBEAM` 是单 Beam 数据量，不能据此把原块直接切成等长连续区间。

以下量由观测计划和发送端 Output header 确定。本节的 `NSAMP`、`BLOCK_BYTES`、`RESOLUTION` 和 `NBEAM` 均取自发送端 Output。

| 参数 | 含义与计算 | Power 示例 |
| --- | --- | ---: |
| `TARGET_PAYLOAD_BYTES` | 科学数据目标字节数，可配置，默认 4096 B，不含 VDIF 和网络头 | 4096 |
| `NSAMP` | Output 满块的 T 轴长度，单位为采样点 | 104 |
| `BEAM_BLOCK_BYTES` | 单个 Beam 每满块的字节数，`BLOCK_BYTES / NBEAM` | 1664 |
| `BLOCKS_PER_PACKET` | 同一 Beam 每包合并的满块数，记作 K | 2 |
| `NSAMP_PER_PACKET` | 每包标称时间点数，`K × Output.NSAMP` | 208 |
| `PAYLOAD_BYTES` | 科学数据字节数，`K × BEAM_BLOCK_BYTES` | 3328 |
| `FRAME_BYTES` | 完整 VDIF 记录字节数，`32 + PAYLOAD_BYTES`，等于 UDP 载荷长度 | 3360 |
| `PACKET_PERIOD_PS` | 相邻两包首样本的标称时间差，`NSAMP_PER_PACKET × TSAMP × 10⁶` ps，`TSAMP` 用 µs | 26624000000 |

1. 校验 `NSAMP × RESOLUTION = BLOCK_BYTES`，`BLOCK_BYTES` 能被 `NBEAM` 整除，且 `BEAM_BLOCK_BYTES = NSAMP × NCHAN × L × (NBIT / 8)`。
2. 在满足以下条件的正整数 K 中，选择让 `|K × BEAM_BLOCK_BYTES − TARGET_PAYLOAD_BYTES|` 最小的值。距离相等时取较小的 K，减少等待时间。
   - `FRAME_BYTES` 是 8 B 的整数倍，`FRAME_BYTES / 8` 和 `NSAMP_PER_PACKET` 均能写入 24 bit 无符号字段。
   - `IP 头字节数 + 8 + FRAME_BYTES` 不超过各条路径可用的最小 IP MTU，且符合 IP 和 UDP 的长度限制。按实际封装预留开销，避免 IP 分片。参见 [RFC 8085 第 3.2 节](https://www.rfc-editor.org/rfc/rfc8085#section-3.2)。
3. 若单块超过目标大小且满足上述条件，取 `K = 1`。若没有可用的 K，配置阶段报错，调整 Output 块几何或网络配置。
4. 将结果写入各端共用的 `resolved_observation.json`。一次传输内固定 K 和包长。每个 Beam 独立暂存已提取的数据，凑满 K 块即发出，不跨传输拼包。

### 1.4 整块打包示例

两组示例均使用 350 个 Beam、每块 104 个时间点和 128 µs 的采样间隔。每条路径的 IP MTU 假设为 9000 B。后续各节使用 Power 示例，观测计划共 468720 个时间点，时长 59.99616 s。

| 参数 | Power，4 通道单极化 | 相干产品，2 通道双极化 |
| --- | ---: | ---: |
| Output `BLOCK_BYTES` | 582400 B | 1164800 B |
| 单 Beam 每块 | 1664 B | 3328 B |
| 每包块数 K | 2 | 1 |
| 每包时间点 | 208 | 104 |
| 科学数据 | 3328 B | 3328 B |
| VDIF 头 + 科学数据 | 3360 B | 3360 B |
| 每包覆盖时间 | 26.624 ms | 13.312 ms |

Power 的两块为 3328 B，三块为 4992 B，与目标相差 768 B 和 896 B，因此选两块。以发送源 1 的 Beam 12 为例，包 0 取块 0、1，包 1 取块 2、3。每个包均覆盖通道 4–7。只有观测末尾允许不足 K 块，处理见[第 5 节](#reassembly)。

| 从内到外 | 组成 | 长度 |
| --- | --- | ---: |
| 科学数据 | 同一 Beam 的两块数据 | 3328 B |
| UDP 载荷，即 SEARCH_RAW 的一条记录 | 32 B Beam VDIF 头 + 科学数据 | 3360 B |
| [UDP 长度字段](https://www.rfc-editor.org/rfc/rfc768) | 8 B UDP 头 + UDP 载荷 | 3368 B |
| IPv4 总长，无选项 | 20 B IPv4 头 + UDP 数据报 | 3388 B |

本例要求 IPv4 路径 MTU 至少为 3388 B。**整块规则也限制了可发送的 Output 块大小。** 例如，若改为 4 通道、单极化、每块 13312 个时间点的 `CF32` 电压，单 Beam 一块就有 `13312 × 4 × 8 = 425984 B`，在 9000 B MTU 下无法直接发送，需先减小 Output 块的时间点数。

<a id="vdif"></a>

## 2. Beam VDIF 头，32 B

每个 UDP 载荷包含一条记录，字节 0–31 为包头，从字节 32 起为 `TFP` 或 `TFS` 科学数据。头由 8 个小端无符号 32 bit 字组成。下表的位号以小端解码后的 Word 为准，最低位为 0。

`project-vdif-beam-v1` 是第一版 Beam 包格式的建议名称。项目私有扩展中，`PROFILE_VERSION = 1` 已用于前端天线包，Beam 包使用 `2`。基础字段参考 [VDIF 1.1.1 第 5、6 节](https://vlbi.org/wp-content/uploads/2019/03/VDIF_specification_Release_1.1.1.pdf)，通道数、浮点产品和跨秒计时使用项目私有约定，接收时须选择 Beam 解码器。

### 2.1 完整位域表

示例为发送源 1 发给 Search 0 的 Beam 12 第 0 包，观测起点为 `2026-08-26-00:00:00` UTC。

| Word / 字节偏移 | 位号 | 位宽 | 字段 | 示例值 | 含义与约束 |
| --- | --- | ---: | --- | --- | --- |
| 0 / 0 | 31 | 1 | `INVALID_DATA` | `0` | 0 表示数据有效，1 表示该包数据无效，无效包不能填入有效位置。 |
| 0 / 0 | 30 | 1 | `LEGACY_MODE` | `0` | 固定 0，使用完整 32 B 头。 |
| 0 / 0 | 29–0 | 30 | `SECONDS_FROM_REFERENCE_EPOCH` | `4838400` | 包内首个时间点所在的整秒，相对本次传输的参考历元。 |
| 1 / 4 | 31–30 | 2 | `RESERVED` | `0` | 保留位，写 0。 |
| 1 / 4 | 29–24 | 6 | `REFERENCE_EPOCH` | `53` | 自 2000-01-01 起的半年编号。53 对应 2026-07-01，传输期间固定。 |
| 1 / 4 | 23–0 | 24 | `FRAME_NUMBER_WITHIN_SECOND` | `0` | 当前秒内的时间窗序号，从 0 开始。同一时间窗的各 Beam、各源共用此值。 |
| 2 / 8 | 31–29 | 3 | `VDIF_VERSION` | `0` | 基础头版本，固定 0。 |
| 2 / 8 | 28–24 | 5 | `CHANNEL_COUNT_CODE` | `31` | 项目固定标记。实际通道数从 Word 5 的 `NCHAN` 读取。 |
| 2 / 8 | 23–0 | 24 | `FRAME_LENGTH_UNITS_8_BYTES` | `420` | 完整 VDIF 记录长度除以 8，含 32 B 包头。本例 `420 × 8 = 3360 B`。 |
| 3 / 12 | 31 | 1 | `DATA_TYPE` | `0` | 0 表示实数 `F32`，1 表示复数 `CF32`。 |
| 3 / 12 | 30–26 | 5 | `COMPONENT_BITS_MINUS_ONE` | `31` | 单个实分量的位宽减 1。`F32` 和 `CF32` 的每个分量均为 32 bit。 |
| 3 / 12 | 25–16 | 10 | `THREAD_ID` | `12` | 全局 Beam ID，范围 0–1023。所有源对同一 Beam 使用相同编号。 |
| 3 / 12 | 15–0 | 16 | `STATION_ID` | `1` | 波束形成发送源编号，范围 0–65535，用于核验该源负责的频段。 |
| 4 / 16 | 31–24 | 8 | `EDV` | `0xFF` | 项目私有扩展标记。 |
| 4 / 16 | 23–16 | 8 | `PROFILE_VERSION` | `2` | 项目私有扩展中的 Beam 格式编号。 |
| 4 / 16 | 15–8 | 8 | `SAMPLE_ENCODING` | `2` | IEEE 754 单精度浮点分量，小端。 |
| 4 / 16 | 7–0 | 8 | `PRODUCT_CODE` | `2` | 1 为电压，2 为逐极化功率，3 为四个相干产品。 |
| 5 / 20 | 31–16 | 16 | `FIRST_CHANNEL_ID` | `4` | 本包首个全局通道编号，范围 0–65535。包内通道编号依次加 1。 |
| 5 / 20 | 15–0 | 16 | `NCHAN` | `4` | 本包连续通道数，取 1–65535，还须满足包长限制。 |
| 6 / 24 | 31–24 | 8 | `NPOL` | `1` | 输入极化数，取 1 或 2。四个相干产品时取 2。 |
| 6 / 24 | 23–0 | 24 | `VALID_NSAMP` | `208` | 本包属于观测时间轴的时间点数。取 1 至 `NSAMP_PER_PACKET`，仅末包可小于标称值，包长保持不变。 |
| 7 / 28 | 31–0 | 32 | `TRANSFER_ID` | `1001` | 本次传输的无符号编号，所有源共用。接收端据此拒绝其他传输的迟到包。 |

全局通道编号从 0 起，要求 `FIRST_CHANNEL_ID + NCHAN ≤ 65536`。加法和全频带通道数至少使用 32 bit 无符号整数。完整频带可有 65536 个通道，最后一个通道编号为 65535。

### 2.2 二进制示例

按 Word 0 至 Word 7 排列，以下每组为小端解码后的 32 bit 数值。

```text
0049D400 35000000 1F0001A4 7C0C0001 FF020202 00040004 010000D0 000003E9
```

实际 UDP 载荷的前 32 B 按地址递增排列如下。

```text
00 D4 49 00  00 00 00 35  A4 01 00 1F  01 00 0C 7C
02 02 02 FF  04 00 04 00  D0 00 00 01  E9 03 00 00
```

接收端核对 UDP 载荷长度、VDIF 长度和计划包长三者相等。标称时间点数可由 `(FRAME_BYTES − 32) / (NCHAN × L × NBIT / 8)` 精确还原，本例为 `3328 / (4 × 1 × 4) = 208`。最后一个包仍按标称长度校验。

### 2.3 时间定位与跨秒

以整秒起始的 `UTC_START` 为第 0 个时间点。每个包标记首个 Output 时间点的采样时间，发送时刻和到达顺序不参与定位。用整数皮秒计算，令 `k` 为从 0 开始的时间窗序号，`P = PACKET_PERIOD_PS`，`U = 10¹²` 为每秒皮秒数，`s0` 为起点距参考历元的秒数。

```text
首个时间点索引   = k × NSAMP_PER_PACKET
距起点整秒数 d   = floor(k × P / U)
SECONDS_FROM_REFERENCE_EPOCH = s0 + d
FRAME_NUMBER_WITHIN_SECOND   = floor(((k × P) mod U) / P)

接收端反算 k = ceil((SECONDS_FROM_REFERENCE_EPOCH − s0) × U / P)
             + FRAME_NUMBER_WITHIN_SECOND
```

配置阶段须确认起始历元、整次传输的秒数和秒内帧号分别在 6、30、24 bit 的范围内。接收端核对历元和时间范围，再将反算得到的 k 编回秒和帧号，确认与原包一致。计算使用足够宽的整数并检查溢出。`VALID_NSAMP` 不改变标称周期。

| k | 距起点时间 | `SECONDS_FROM_REFERENCE_EPOCH` | `FRAME_NUMBER_WITHIN_SECOND` | 首个时间点索引 |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 0 s | 4838400 | 0 | 0 |
| 1 | 0.026624 s | 4838400 | 1 | 208 |
| 37 | 0.985088 s | 4838400 | 37 | 7696 |
| 38 | 1.011712 s | 4838401 | 0 | 7904 |

第 37 号包跨过整秒，保持完整。第 38 号包是下一秒开始的第一包。不能用固定的每秒包数反推 k。

### 2.4 与观测计划的分工

- 各端启动时从 `resolved_observation.json` 读取本次传输编号，核对起点、`TSAMP`、总时间点数、产品、频率映射、发送源和 Beam 路由。接收端逐包核对 VDIF Word 7 的 `TRANSFER_ID`。旧包仍可能到达时不复用传输编号。同一观测多次传输时，运行记录按传输编号分别关联接收和丢包统计。
- `resolved_observation.json` 保存打包结果、各源频段、搜索服务器的完整频率轴、Beam 指向及上游权重、缩放和积分方式。按 `CONFIG_ID` 和全局 Beam ID 追溯指向。每包无需重复发送这些常量。
- 两个搜索 ring 各自在传输开始时写一次 4096 B ASCII header。每行使用 `字段名 空格 值 换行`，字段不可重复，末尾以零字节填满。两个 ring 共用本机观测计划生成的 `CONFIG_ID`。下方的散列值仅作示例，末尾零字节已省略。
- 两个搜索 ring 与[波束形成服务器](PSRDADA_HEADERS.md)统一用 `NSAMP` 表示每个 Block 的时间维度 T 的长度，用 `TSAMP` 表示相邻时间采样点的间隔。Header 按各自 ring 的满块填写，满块时长为 `NSAMP × TSAMP`，单位 µs。本例两个搜索 ring 均为 `208 × 128 µs = 26.624 ms`。
- `BYTES_PER_SECOND` 取当前 ring 的标称数据区字节率，按最近整数 B/s 写入。`TRANSFER_SIZE` 取计划总字节数，以无符号 64 bit 十进制写入，不含 4096 B ASCII header。实际读取以每块有效字节数和 EOD 为准。

<a id="search-raw"></a>

## 3. 解包前 SEARCH_RAW Ring

**写入者**为 UDP 接收程序，**读取者**为搜索端解包程序。`SEARCH_RAW` 的 T 轴是观测计划定义的逻辑时间轴。所有源、所有本机 Beam 的定长记录按接收顺序写入。一个满块可跨越多个时间窗，每条记录的 Beam、时间和频率位置由 VDIF 头确定。

本例为 Search 0，负责 Beam 0–34。每包有 4 个通道，实际首通道随发送源变化，因此 `FIRST_CHANNEL_ID` 从每条 VDIF 记录读取。完整频带的首通道中心频率由观测计划提供。

### 3.1 完整字段表（28 项）

| 字段 | 示例值 | 含义与取值 |
| --- | --- | --- |
| `HDR_VERSION` | `1.0` | PSRDADA ASCII header 的格式版本。 |
| `HDR_SIZE` | `4096` | ASCII header 总长度，单位 B，含末尾补零。 |
| `PIPELINE_VERSION` | `3` | 搜索端 ring 字段与布局的建议版本，独立于 VDIF 包头版本。 |
| `DATA_STAGE` | `SEARCH_RAW` | 搜索端解包前数据。每条记录包含一个 Beam 的 32 B VDIF 头和本源频段的科学数据。 |
| `PRODUCTS` | `POWER` | 数据产品。电压写 `VOLTAGE`，逐极化功率写 `POWER`，四个相干产品按顺序写 `AA,BB,AB_REAL,AB_IMAG`。 |
| `ORDER` | `TFP` | 单包内从慢到快的轴顺序。电压和功率用 `TFP`，相干产品用 `TFS`。Beam ID 由 VDIF 头提供。 |
| `SAMPLE_FORMAT` | `F32` | `F32` 为小端单精度实数，`CF32` 为小端单精度复数，先实部后虚部。 |
| `NBIT` | `32` | 每个完整元素的位数。`F32` 为 32，`CF32` 为 64。 |
| `NSAMP` | `208` | 满块的 T 轴长度，单位为采样点。 |
| `NCHAN` | `4` | 单个 UDP 包每个时间点携带的通道数。所有源相同，与每包 VDIF 的 `NCHAN` 一致。 |
| `NPOL` | `1` | 输入极化数，取 1 或 2。电压和功率用作 P 轴长度。四个相干产品时取 2，S 轴长度为 4。 |
| `POL_LABELS` | `UNKNOWN` | 按输入顺序给出极化标签。双极化示例为 `X,Y`，单极化未知时写 `UNKNOWN`。 |
| `NBEAM` | `35` | 本搜索服务器负责的 Beam 总数，等于 `BEAM_IDS` 展开后的项数。 |
| `BEAM_IDS` | `0-34` | 本机接收的全局 Beam ID 有序列表，规定解包后的 B 轴顺序。逗号分隔，连字符表示含两端的升序区间。 |
| `UTC_START` | `2026-08-26-00:00:00` | 观测第 0 个时间点的 UTC，格式为 `YYYY-MM-DD-hh:mm:ss`。 |
| `MJD_START` | `61278` | 与 `UTC_START` 对应的修正儒略日，单位为日，日内时间用小数表示。 |
| `TSAMP` | `128` | 同一 Beam 相邻时间采样点的间隔，单位 µs，取自 Output。 |
| `FOFF_HZ` | `1000000` | 通道编号每增加 1，中心频率的有符号变化量，单位 Hz，所有源相同。 |
| `OBSERVATION_ID` | `beam-search-20260826` | 整次观测的标识，用于关联配置、数据和运行记录。 |
| `TELESCOPE` | `CA` | 望远镜标识。 |
| `CONFIG_ID` | 见下方全文 | 本机搜索配置的 SHA-256 标识，覆盖发送源、频率映射、Beam 路由与指向、包形状、采样参数、轴顺序和两个 ring 的块尺寸。 |
| `PACKET_FORMAT_ID` | `project-vdif-beam-v1` | 指定 Beam VDIF 的 32 B 包头、时间编码和浮点产品解释规则。 |
| `BLOCK_BYTES` | `470400` | 本机标称满块字节数，等于每块记录容量乘 `RESOLUTION`，含各条记录的 VDIF 头。 |
| `RESOLUTION` | `3360` | 一条完整 VDIF 记录的字节数，等于 UDP 载荷长度。 |
| `BYTES_PER_SECOND` | `17668269` | 本机所有 Beam、所有来源的标称总字节率，单位 B/s。计入 VDIF 头，排除 IP、UDP 和链路层头。 |
| `TRANSFER_SIZE` | `1060281600` | 本机计划接收的完整记录总字节数，含 VDIF 头及最后一包的填充，按无丢包、无重复计算。 |
| `OBS_OFFSET` | `0` | 当前段在本次 RAW 记录流中的起始字节偏移，按整条记录对齐，首段为 0。 |
| `FILE_SIZE` | `0` | 每个文件计划保存的 RAW 数据字节数，0 表示未设置分卷大小。 |

### 3.2 完整 ASCII 示例

```text
HDR_VERSION 1.0
HDR_SIZE 4096
PIPELINE_VERSION 3
DATA_STAGE SEARCH_RAW
PRODUCTS POWER
ORDER TFP
SAMPLE_FORMAT F32
NBIT 32
NSAMP 208
NCHAN 4
NPOL 1
POL_LABELS UNKNOWN
NBEAM 35
BEAM_IDS 0-34
UTC_START 2026-08-26-00:00:00
MJD_START 61278
TSAMP 128
FOFF_HZ 1000000
OBSERVATION_ID beam-search-20260826
TELESCOPE CA
CONFIG_ID 7f894f84440ada62d69631aa8d52942a1c2fb4acf54c2c2be486d8e1595a39b5
PACKET_FORMAT_ID project-vdif-beam-v1
BLOCK_BYTES 470400
RESOLUTION 3360
BYTES_PER_SECOND 17668269
TRANSFER_SIZE 1060281600
OBS_OFFSET 0
FILE_SIZE 0
```

### 3.3 容量与字节率

每个时间窗本机预期接收的记录数为 `R = NBEAM × 发送源数`，本例为 `35 × 4 = 140`。示例选取 140 条记录作为 RAW 满块容量，接收端按到达顺序写入，无需等待同一时间窗的包到齐。

```text
RESOLUTION       = 32 + 208 × 4 × 1 × 4 = 3360 B
BLOCK_BYTES      = 140 × 3360 = 470400 B
每秒包数          = 140 × 10⁶ / (208 × 128) ≈ 5258.41 包/s
BYTES_PER_SECOND = round(BLOCK_BYTES × 10⁶ / (NSAMP × TSAMP))
                 = round(470400 × 10⁶ / (208 × 128)) = 17668269 B/s
TRANSFER_SIZE    = ceil(468720 / 208) × 140 × 3360 = 1060281600 B
```

<a id="search-input"></a>

## 4. 解包后 SEARCH_INPUT Ring

**写入者**为搜索端解包程序，**读取者**为下游搜索程序。每个满块给出所有本机 Beam 在同一时间段的完整频带。本例 `NSAMP 208`，每个 Beam 有 16 个通道，满块形状为 `[35,208,16,1]`。

### 4.1 完整字段表（29 项）

| 字段 | 示例值 | 含义与取值 |
| --- | --- | --- |
| `HDR_VERSION` | `1.0` | PSRDADA ASCII header 的格式版本。 |
| `HDR_SIZE` | `4096` | ASCII header 总长度，单位 B，含末尾补零。 |
| `PIPELINE_VERSION` | `3` | 搜索端 ring 字段与布局的建议版本，独立于 VDIF 包头版本。 |
| `DATA_STAGE` | `SEARCH_INPUT` | 搜索端已去头、按时间重排并完成频段拼接的数据，可交给下游搜索程序。 |
| `PRODUCTS` | `POWER` | 数据产品。电压写 `VOLTAGE`，逐极化功率写 `POWER`，四个相干产品按顺序写 `AA,BB,AB_REAL,AB_IMAG`。 |
| `ORDER` | `BTFP` | 每块内从慢到快的轴顺序。电压和功率用 `BTFP`，相干产品用 `BTFS`。每个 Beam 在块内占一个连续区间。 |
| `SAMPLE_FORMAT` | `F32` | `F32` 为小端单精度实数，`CF32` 为小端单精度复数，先实部后虚部。 |
| `NBIT` | `32` | 每个完整元素的位数。`F32` 为 32，`CF32` 为 64。 |
| `NSAMP` | `208` | 满块的 T 轴长度，单位为采样点。 |
| `NCHAN` | `16` | 每个 Beam 拼接后的完整频率通道数，取计划覆盖的通道总数，范围 1–65536。丢包时保持不变。 |
| `NPOL` | `1` | 输入极化数，取 1 或 2。电压和功率用作 P 轴长度。四个相干产品时取 2，S 轴长度为 4。 |
| `POL_LABELS` | `UNKNOWN` | 按输入顺序给出极化标签。双极化示例为 `X,Y`，单极化未知时写 `UNKNOWN`。 |
| `NBEAM` | `35` | 本搜索服务器负责的 Beam 总数，等于 `BEAM_IDS` 展开后的项数。 |
| `BEAM_IDS` | `0-34` | 按本地 B 轴顺序列出全局 Beam ID。逗号分隔，连字符表示含两端的升序区间。按列表索引追溯 Beam 指向。 |
| `UTC_START` | `2026-08-26-00:00:00` | 观测第 0 个时间点的 UTC，格式为 `YYYY-MM-DD-hh:mm:ss`。 |
| `MJD_START` | `61278` | 与 `UTC_START` 对应的修正儒略日，单位为日，日内时间用小数表示。 |
| `TSAMP` | `128` | 同一 Beam 相邻时间点间隔，单位 µs。去头、排序和频段拼接保持 Output 的采样间隔。 |
| `FIRST_CHANNEL_ID` | `0` | 完整频段第 0 列对应的全局通道编号，取自预先配置的频率范围。 |
| `FCH1_HZ` | `1248500000` | 完整频段第 0 列的通道中心频率，单位 Hz。 |
| `FOFF_HZ` | `1000000` | 相邻列中心频率的有符号间隔，单位 Hz。正数表示升频，负数表示降频。 |
| `OBSERVATION_ID` | `beam-search-20260826` | 整次观测的标识，用于关联配置、数据和运行记录。 |
| `TELESCOPE` | `CA` | 望远镜标识。 |
| `CONFIG_ID` | 见下方全文 | 本机搜索配置的 SHA-256 标识，覆盖发送源、频率映射、Beam 路由与指向、包形状、采样参数、轴顺序和两个 ring 的块尺寸。 |
| `BLOCK_BYTES` | `465920` | 本机标称满块字节数，等于 `NSAMP × RESOLUTION`，只计算科学数据。 |
| `RESOLUTION` | `2240` | 一个时间点上本机全部 Beam、完整频带和所有极化或相干产品的总字节数。 |
| `BYTES_PER_SECOND` | `17500000` | 本机全部 Beam 拼接后的科学数据字节率，单位 B/s，等于 `RESOLUTION × 10⁶ / TSAMP` 取整。 |
| `TRANSFER_SIZE` | `1049932800` | 计划有效时间点数乘 `RESOLUTION`，含零星缺包的补零位置，排除 VDIF 头和观测结束后的填充。 |
| `OBS_OFFSET` | `0` | 当前段在本次解包后数据流中的起始字节偏移，按本 ring 的数据布局计算，首段为 0。 |
| `FILE_SIZE` | `0` | 每个文件计划保存的解包后数据字节数，0 表示未设置分卷大小。 |

### 4.2 完整 ASCII 示例

```text
HDR_VERSION 1.0
HDR_SIZE 4096
PIPELINE_VERSION 3
DATA_STAGE SEARCH_INPUT
PRODUCTS POWER
ORDER BTFP
SAMPLE_FORMAT F32
NBIT 32
NSAMP 208
NCHAN 16
NPOL 1
POL_LABELS UNKNOWN
NBEAM 35
BEAM_IDS 0-34
UTC_START 2026-08-26-00:00:00
MJD_START 61278
TSAMP 128
FIRST_CHANNEL_ID 0
FCH1_HZ 1248500000
FOFF_HZ 1000000
OBSERVATION_ID beam-search-20260826
TELESCOPE CA
CONFIG_ID 7f894f84440ada62d69631aa8d52942a1c2fb4acf54c2c2be486d8e1595a39b5
BLOCK_BYTES 465920
RESOLUTION 2240
BYTES_PER_SECOND 17500000
TRANSFER_SIZE 1049932800
OBS_OFFSET 0
FILE_SIZE 0
```

### 4.3 块布局与频率轴

电压和功率的 `BTFP` 满块形状为 `[NBEAM, NSAMP, NCHAN, NPOL]`。相干产品的 `BTFS` 满块形状为 `[NBEAM, NSAMP, NCHAN, S]`，其中 `S` 为 `PRODUCTS` 列出的相干产品数。

```text
NCHAN            = 4 个发送源 × 每源 4 个通道 = 16
RESOLUTION       = NBEAM × NCHAN × L × (NBIT / 8)
                 = 35 × 16 × 1 × 4 = 2240 B
BLOCK_BYTES      = NSAMP × RESOLUTION = 208 × 2240 = 465920 B
BYTES_PER_SECOND = 2240 × 10⁶ / 128 = 17500000 B/s
TRANSFER_SIZE    = 468720 × 2240 = 1049932800 B
```

- `RESOLUTION` 是同一时间点的逻辑字节总数。`BTFP` 和 `BTFS` 中不同 Beam 的同一时间点分散在各自区间内。当前块时间点数等于 `有效字节数 / RESOLUTION`，尾块以实际时间点数计算每个 Beam 的起始位置。
- `BEAM_IDS` 可写为 `3,7,12,18,25`，此时 `NBEAM 5`，本地 `B = 2` 对应全局 Beam 12。展开后编号必须唯一、在 0–1023 范围内，且完整 ASCII header 必须装入 4096 B。
- 本设计使用连续编号、等间距频率轴。第 `i` 列的全局编号为 `FIRST_CHANNEL_ID + i`，中心频率为 `FCH1_HZ + i × FOFF_HZ`。本例第 0 列为 1248.5 MHz，第 15 列为 1263.5 MHz。非等间距频带需要显式频率表，不能套用该公式。

<a id="reassembly"></a>

## 5. 搜索端拼接、丢包与末包

### 5.1 Beam 12 的时频矩阵

取 `TRANSFER_ID 1001`、`THREAD_ID 12`、`k = 0`。Search 0 收到四条定长记录。无论到达顺序如何，按全局通道编号填入同一个时间窗。

| `STATION_ID` | VDIF `FIRST_CHANNEL_ID` | VDIF `NCHAN` | 包内形状 | 写入 Beam 12 的列 | 通道中心频率 |
| ---: | ---: | ---: | --- | --- | --- |
| 0 | 0 | 4 | `[208,4,1]` | 0–3 | 1248.5–1251.5 MHz |
| 1 | 4 | 4 | `[208,4,1]` | 4–7 | 1252.5–1255.5 MHz |
| 2 | 8 | 4 | `[208,4,1]` | 8–11 | 1256.5–1259.5 MHz |
| 3 | 12 | 4 | `[208,4,1]` | 12–15 | 1260.5–1263.5 MHz |

对单包的每个时间点 `t`、局部通道 `f` 和极化或产品索引 `c`，按以下关系定位。索引均从 0 开始。

```text
本地 Beam 索引 b  = THREAD_ID 在展开后的 BEAM_IDS 中的位置
全局时间点索引 n  = k × NSAMP_PER_PACKET + t             (0 ≤ t < VALID_NSAMP)
块内时间索引   j  = n − 当前搜索块的首个时间点索引
完整频带列号   i  = VDIF.FIRST_CHANNEL_ID − SEARCH_INPUT.FIRST_CHANNEL_ID + f
SEARCH_INPUT[b,j,i,c] = packet[t,f,c]
```

例如，发送源 1 的 `packet[0,0,0]` 写入 `SEARCH_INPUT[12,0,4,0]`，`packet[207,3,0]` 写入 `SEARCH_INPUT[12,207,7,0]`。四个源合成一个 `[208,16,1]` 数组。单极化 Power 的最后一维为 1，可直接按 `[208,16]` 二维时频矩阵读取。

### 5.2 校验与异常处理

1. 按观测计划确定每个时间窗的 Beam 和频率范围。先校验传输编号、包头格式、产品、形状、时间戳、`VALID_NSAMP`，再校验 Beam 归属和 `STATION_ID` 对应的通道区间。拒绝越界、来源不符、传输编号错误和无效的数据包，分类计数。
2. 用 `(TRANSFER_ID, THREAD_ID, k, FIRST_CHANNEL_ID)` 标识一个位置。允许在配置的时间窗内乱序到达。每个位置保留首个有效包，重复包计数，已发布窗口的迟到包计数并丢弃。
3. 按时间顺序发布。数据到齐或重排等待期限已到时，对零星缺包的位置补零，并在独立的有效性掩码中标记对应的 Beam、时间和通道范围。掩码不计入搜索数据的字节数。例如只丢失上表中源 1 的包，只有 Beam 12 的 208 行、列 4–7 补零。其余 Beam 和频段不受影响。
4. 必需发送源未启动、确认缺席或异常退出时，立即终止整次传输并停止接收链。零星缺包补零不能用于掩盖整源故障。

### 5.3 观测结束与总字节数核对

本例各发送源的 Output 计划均为 `TRANSFER_SIZE 2624832000`、`RESOLUTION 5600`，共 `468720` 个时间点，对应 `468720 × 128 µs = 59.99616 s`。接收端从计划取得总时间点数，不依赖最后一个包到达。

| 项目 | 计算与结果 |
| --- | --- |
| 每源每 Beam 的 Output 数据 | `468720 = 4506 × 104 + 96`，4506 个满块和 1 个 96 点尾块 |
| 每源每 Beam 的 UDP 包 | `468720 = 2253 × 208 + 96`，共 2254 包 |
| 最后一包 | `k = 2253`，`VALID_NSAMP = 96`。实际科学数据 1536 B，尾部补 `112 × 16 = 1792 B` 零，完整记录仍为 3360 B |
| SEARCH_RAW 计划 | `2254 × 35 × 4 = 315560` 条记录，共 1060281600 B |
| SEARCH_INPUT 尾块 | 实际 T 轴长度为 96，按 `[35,96,16,1]` 紧凑存放，`96 × 2240 = 215040 B`。Header 中的 `NSAMP` 保持 208 |
| SEARCH_INPUT 计划 | `2253 × 465920 + 215040 = 1049932800 B` |

对每个时间窗，计划有效点数为 `min(NSAMP_PER_PACKET, 总时间点数 − k × NSAMP_PER_PACKET)`。正好装满时最后一包全有效，不额外发送空包。结束时按计划和传输结束信号收尾，处理完重排窗口后发布尾块和 EOD。最后一包若丢失，也只在计划范围内补零。

本例两个 ring 的计划字节数相差 `10348800 B`，恰好等于 `315560 × 32 = 10097920 B` 的 VDIF 头，加上 `140 × 1792 = 250880 B` 的末包填充。两者都不会进入搜索数据。
