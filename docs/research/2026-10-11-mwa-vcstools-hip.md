# MWA-vcstools HIP 分支：实现、应用与借鉴边界

调研日期：2026-10-11。范围为公开一手源码和团队报告；未安装、构建或运行该项目，未修改本工程产品代码。

源码身份：`fxzjshm/MWA-vcstools` 的 `hip` 分支，固定 revision `9b1d61d94f8c9229e489b62da48790e819a46b31`。以下源码链接均固定该 revision，避免随分支更新改变依据。

## 1. 它是什么

MWA-vcstools 是处理 Murchison Widefield Array 的 Voltage Capture System（VCS）数据的工具集合。HIP fork 的重要部分是 `make_beam`：对已记录、重组后的阵列复电压应用校准和方向权重，产生 tied-array coherent beams、可选 incoherent beam，以及脉冲星处理使用的输出。它是观测数据处理软件，不是通用 GPU 兼容层，也不是本工程的实时 UDP/RDMA 接收器。[源码入口](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/make_beam.c)

应区分三个层次：原始 MWA tied-array 算法与科学验证、此 fork 的 HIP/DTK 移植、我们工程的实时 ring/流控和数值契约。三者相关，但不能互相替代验收。[原始算法论文](https://www.cambridge.org/core/journals/publications-of-the-astronomical-society-of-australia/article/mwa-tiedarray-processing-i-calibration-and-beamformation/E9A7A9981AE9A935C9E08500CA6A1C1E)

官方 MWA 文档现在介绍 VCSBeam 为后继工具；其支持 legacy 与 MWAX 的能力不能自动归给本 HIP fork。[MWA 官方处理文档](https://mwatelescope.atlassian.net/wiki/spaces/MP/pages/24973422/Data+Processing+Documentation)

## 2. 输入、处理和输出

### 输入

`make_beam` 接收观测 ID、GPS 起止秒、UTC 起点、RA/Dec pointing 列表、数据目录、metafits、粗频率通道以及校准文件。`create_filenames` 生成 `obsid_timestamp_ch<channel>.dat` 文件名；因此这里核实的是文件驱动的离线处理入口，不是 UDP socket 或 PSRDADA ring 入口。元数据/校准依赖具体 MWA 数据约定，不能直接喂入我们 compute ring 的字节布局。[入口与参数](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/make_beam.c)

该 revision 主程序默认 128 tiles、双线极化 X/Y、每粗通道 128 fine channels、每 fine channel 10 kHz 和 10,000 samples/s；GPU kernel 还含 `NSTATION=128`、`NPOL=2`、`NSTOKES=4` 编译常量。它们是此实现的默认/限定条件，不代表所有 MWA 世代或任意阵列都只能使用这些参数。虽然源码存在 `NPOINTING=4` 宏，主程序可解析更多 pointing；不可把该宏单独解读为已验证的最大 beam 数。[主程序](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/make_beam.c), [HIP kernel](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/form_beam.hip.cpp)

### 计算

核实源码可见的逻辑为：

1. 将每极化的 4-bit real + 4-bit imaginary packed complex 输入解包。
2. 每天线、频率应用 2×2 inverse Jones 校准矩阵，处理 X/Y 混合。
3. 每 pointing 乘复数方向权重，对天线轴求和，形成 `Bx`、`By`。
4. 生成 coherent Stokes，另可生成 incoherent Stokes I。
5. 执行 bandpass flattening；VDIF 路径还使用 inverse PFB 相关实现。

其中 Jones 和天线求和是 `invj_the_data`、`beamform_kernel` 等自定义 GPU kernels；天线 reduction 使用 shared memory 树形求和。已读的 `form_beam.hip.cpp` 没有用 hipBLAS 替代 GEMM。其 beamforming 算法并不是我们 `cublasGemmStridedBatchedEx` 后端的直接翻译。[完整 HIP 实现](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/form_beam.hip.cpp)

源码中的 coherent Stokes 在 beam products 上减去各天线自相关项（noise floor），再归一化：I 为 XX+YY、Q 为 XX−YY、U 为 2Re(XY*)、V 为 −2Im(XY*)。因此公式符号可参考，但不能直接把它与本工程未作这种自相关扣除的 AA/BB/AB_REAL/AB_IMAG 数值输出当成同一契约。[Stokes 计算](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/form_beam.hip.cpp)

源码布局也有其自身约定：校准 Jones `[A,F,P,P]`、权重 `[pointing,A,F,P]`、complex beam `[pointing,T,F,P]`、coherent products `[pointing,T,S,F]`。原始数据 indexing 是 MWA 特定排列；不能把源码注释的轴直接当成可与我们 ATFP/TFPB/TFBS buffer byte-for-byte 互换。[HIP 实现](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/form_beam.hip.cpp)

### 输出与应用

入口提供 coherent PSRFITS、incoherent PSRFITS、VDIF，以及仅 Stokes I 的选项。典型用途为脉冲星搜索、折叠、极化研究以及保留电压以做更高时间分辨率分析。原始2019论文展示 MWA tied-array 校准/beamforming 和 PSRFITS Stokes/VDIF 输出及脉冲星实例；这构成科学算法背景，不是 HIP 卡上的性能基准。[入口](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/make_beam.c), [原始论文](https://www.cambridge.org/core/journals/publications-of-the-astronomical-society-of-australia/article/mwa-tiedarray-processing-i-calibration-and-beamformation/E9A7A9981AE9A935C9E08500CA6A1C1E)

## 3. HIP/DTK 移植范围和构建

`make_beam/CMakeLists.txt` 查找 `hip`；`hip_FOUND` 时编译 `form_beam.hip.cpp` 和 `ipfb.hip.cpp`，定义 `HAVE_HIP`，链接 `hip::host`、`hip::device`。其后保留 `CUDA_FOUND` 分支，使用 `.cu` 实现；再后是 C/CPU fallback。由此可确认真实 HIP 源码和构建分支存在，而非仅 README 声称支持。[CMake](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/CMakeLists.txt)

HIP 文件使用 `hipMalloc/hipHostMalloc/hipMemcpy/hipStreamCreate/hipDeviceSynchronize` 等 API。它每 pointing 提供 stream，但核心函数仍同步复制输入，并有多处 device synchronization。这是多 pointing 并行和分 chunk 控制显存的设计，不能直接视为本工程 cross-block H2D lookahead/compute/D2H overlap 的参考验收。[HIP 实现](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/form_beam.hip.cpp)

`docker/Dockerfile_dtk_22.10.1` 使用 `sugonhub/dtk:22.10.1-ubuntu20.04-mpi4.0-py38` 基础镜像，指定 `/opt/dtk/llvm/bin/clang` 和 `clang++`，Release/O3、`CMAKE_BEAMFORMER=1`；安装 PSRFITS utilities、CFITSIO、FFTW、PAL/ERFA 和 MWA hyperbeam（Rust 构建，v0.5.1）及 beam model 数据。这是明确的历史 DTK 构建配方。镜像名称含 MPI 并不证明 `make_beam` 是 MPI 分布式 beamformer；已读 CMake 未显示 beamformer MPI 链接，也未显示 PSRDADA 库链接。[DTK Dockerfile](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/docker/Dockerfile_dtk_22.10.1), [根 CMake](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/CMakeLists.txt)

不能照抄旧配方就保证今天构建成功：根 CMake/recipe 还保留 CUDA 相关查找/编译器参数，Dockerfile 关闭 `CTESTS`，并有非固定 revision 的外部依赖获取。本文没有实际重建容器、测试当前 DTK/ROCm 版本或特定 DCU 型号。README 的 CUDA 说明也应视为继承文档，不作为 HIP 完整操作手册。[DTK Dockerfile](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/docker/Dockerfile_dtk_22.10.1), [README](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/README.md)

## 4. 实际国产 DCU 科学应用证据

2025 年 Mengyao Xue 团队报告《Effectively processing SKA-low precursor pulsar survey data in China》在 CNIC ORISE/东方超算部分明确列出 node CPU 32 cores、4 DCU、单卡 13.41 TFLOPS/16 GB，beamforming 使用 ROCm/HIP vcstools 并给出本 fork 链接。其后将 PSRFITS downsample factor 4，再接 GPU PRESTO/Scalebox/app-mwa 搜索；报告列出已处理5个观测、发现9颗新脉冲星（包括1颗MSP）和102颗已知脉冲星。[团队报告，第7–8页](https://psr.pku.edu.cn/conference/ska/ska2025/slide/xuemy.pdf)

所以可说：团队公开报告过该 HIP 波束形成路线在国产 DCU 超算中的科学应用，不只是纸面构建文件。仍不能说：该固定 commit 已有可复现每卡吞吐、型号/SDK完全配套证明，或具备我们30G/469-Station实时ring链路的正式warm-up+3验收。团队科学结果不能反推其端到端软件每阶段吞吐和数值误差。

## 5. 对本工程的用途和不能直接复用的部分

| 可借鉴 | 仍需独立实现/验收 |
|---|---|
| CUDA/HIP 并列源文件与构建分支 | 本工程 CF32 batched GEMM 的 hipBLAS/DTK库适配及误差/性能 |
| HIP runtime、kernel launch、host pinned allocation | PSRDADA SysV compute ring 注册、跨进程内存/lease生命周期 |
| Jones校准、复数权重、Stokes符号和数据流概念 | 我们的ATFP→TFPB→TFBS契约、AA/BB/AB_REAL/AB_IMAG与integration |
| 真实DCU天文处理应用经验 | 469 Station生产几何、350 beams、持续30G与slot顺序/EOD/Abort |

判断：这是海光/HIP移植方向很有价值的领域参考，尤其证明原生射电天文 GPU 计算可进入 DTK 环境；不是可以直接替换我们的 `pipeline_worker` 的库，也不是无需验证的 CUDA 二进制兼容方案。若未来移植，应保留当前 NVIDIA 已验收路径，另外建立 HIP/DTK backend 和匹配的数值/性能测试。

源码声明 Academic Free License 3.0；若复制源码而非仅借鉴思路，应另核查具体许可义务。[源码文件许可头](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/form_beam.hip.cpp)
