# 非 NVIDIA GPU 移植相关开源项目盘点

核查日期：2026-10-11。范围：本工程原生 C++/CUDA 波束形成、Power/coherency、积分及 PSRDADA ring 传输的迁移参考；不修改实现、不运行服务器测试。本记录区分已核查的源码/文档事实与对本工程适用性的判断，不能作为目标硬件验收。

## 结论

已有相关工程，最直接的天文参考是 **MWA-vcstools 的 HIP 分支**：有实际 HIP 波束形成源码和 DTK 容器构建配方。摩尔线程有 **CV-CUDA_musa** 等原生 C++ 迁移示例。它们证明存在可借鉴的迁移路径，**不证明本工程可以直接运行，也不证明 PSRDADA 共享内存注册或持续 30G 能力**。

厂商 SDK、源代码移植工具、硬件抽象库、CUDA 二进制兼容层是不同类别；不能以“框架支持某 GPU”替代本工程原生 C++ API 和数据流验证。

## 最相关的项目

| 项目 | 已核查事实 | 对本工程的作用和边界 |
| --- | --- | --- |
| [MWA-vcstools HIP fork](https://github.com/fxzjshm/MWA-vcstools/tree/hip) | 核查分支提交 `9b1d61d94f8c9229e489b62da48790e819a46b31`；[make_beam 构建](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/CMakeLists.txt) 使用 `find_package(hip)`、`form_beam.hip.cpp`、`ipfb.hip.cpp`，链接 `hip::host/hip::device`，另保留 CUDA 分支。[DTK Dockerfile](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/docker/Dockerfile_dtk_22.10.1) 指定 DTK 22.10.1 容器和 DTK clang。根目录和 make_beam 许可证为 [AFL-3.0](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/LICENSE)。 | 真正相关的天文 CUDA→HIP/DTK 源码案例，优先研究；不是本工程的即插即用替代，没有核查到当前 DCU 型号/SDK 上的运行验收或相同 ring/30G 证据。 |
| [CV-CUDA_musa](https://github.com/MooreThreads/CV-CUDA_musa) | 摩尔线程官方 fork；[MUSA 构建说明](https://github.com/MooreThreads/CV-CUDA_musa/blob/release/v0.16.0-musa-public/docs/musa/musa.md) 给出 `USE_MUSA=ON`、MUSA SDK 5.1、mcc、S4000/mp22 与 S5000/mp31；原生 C++ 验证仅覆盖文档指定子集。仓库声明 Apache-2.0。 | 参考编译、运行时和 kernel 的 MUSA 适配；计算机视觉算子不是复数 beamforming/PSRDADA 证明，不能说所有上游 CUDA 测试均已移植。 |
| [llama.cpp](https://github.com/ggml-org/llama.cpp) | [构建文档](https://github.com/ggml-org/llama.cpp/blob/master/docs/build.md) 包含 `GGML_HIP=ON` 与 `GGML_MUSA=ON` 原生后端。 | 可参考保留公共接口、按构建选择不同 GPU 后端的工程组织；LLM 算子支持不代表 CF32 strided batched GEMM 和 ring 注册支持。 |
| [HIPIFY](https://github.com/ROCm/HIPIFY) | ROCm 官方 CUDA 源码→HIP C++ 转换工具，提供 API 映射与支持表。 | 降低 kernel/runtime 初始改写量；不是运行已有 NVIDIA 二进制的兼容层，仍需人工处理库调用、构建及性能语义。 |
| [chipStar](https://github.com/CHIP-SPV/chipStar) | HIP/CUDA 源码经 SPIR-V，在 OpenCL/Level Zero 后端运行；[README](https://github.com/CHIP-SPV/chipStar/blob/main/README.md) 列出 Intel、ARM/PowerVR 示例及 HIP/ROCm 库支持边界，注明仍有未实现功能与性能工作；[主体许可证](https://github.com/CHIP-SPV/chipStar/blob/main/LICENSE) 为 MIT 条款并注明第三方代码。 | 较广的可移植编译/运行时方向，不是任意 GPU 保证；本次未确认 Hygon/MUSA 后端或本工程需要的全部 BLAS/host-register 语义。 |
| [Kokkos](https://github.com/kokkos/kokkos)、[alpaka](https://github.com/alpaka-group/alpaka) | 官方项目分别提供 CUDA/HIP/SYCL 等后端或 NVIDIA/AMD/Intel 加速器支持；alpaka 当前要求 C++20。 | 属于重构型可移植 kernel 框架，不是最小 CUDA API 替换；本次未确认海光/摩尔线程的明确受支持后端。 |
| [ZLUDA](https://github.com/vosen/ZLUDA) | 项目将自己定位为非 NVIDIA GPU 上运行未修改 CUDA 应用的兼容层，见[项目 README](https://github.com/vosen/ZLUDA/blob/master/README.md)。 | 与 HIPIFY 的源码移植不同；项目的兼容性宣称不能替代本工程 CUDA 12.8、cuBLAS、host registration、event/EOD 及性能的逐项验证，本次没有查证本工程或海光/MUSA 的兼容验收。 |
| [Bifrost](https://github.com/lwa-project/bifrost) | 官方仓库提供持续流处理、ring、UDP、beamforming、Stokes 等功能，但明确是 C++/CUDA 后端；许可证 BSD-3-Clause。 | 是天文流式架构参考，不是现成的非 NVIDIA GPU 后端；不要把算法相似误写成海光/摩尔线程适配完成。 |

补充：[llama-box](https://github.com/gpustack/llama-box) 曾明确记录 Hygon DTK 与 MUSA 设备支持，是两类国产后端的原生应用实例，但仓库已归档并建议使用上游 llama.cpp；这里只作为历史工程参考，不建议新增依赖。

## 海光与摩尔线程的判断

- **海光**：[DTK 官方入口](https://developer.sourcefind.cn/dtk) 是厂商工具链，不应将整个 DTK 称为已确认开源。MWA 的 DTK 构建配方比“PyTorch 能运行”更贴近本工程；仍须核对目标 DTK/设备支持和复数 batched BLAS。配方存在不等于已确认在特定 DCU 上运行成功。
- **摩尔线程**：官方原生 MUSA 移植案例已存在；MUSA SDK/MUSIFY 工具不能在未核实许可证时统称开源。muBLAS 的精确 CF32 batching/layout/计算精度，需要按拟采用 SDK 版本核对，不能用普通 GEMM 或 AI 算力代替。
- **其他设备**：可移植框架和编译器提供的是实现路线；本次没有发现经过核查、能够原样承接本工程完整 PSRDADA→GPU→output ring 的跨厂商项目。

## 本工程迁移前的最小核查项

1. 复数 beamforming：`cublasGemmStridedBatchedEx` 的目标库等价项，复数 FP32、batch stride、转置、布局和数值误差。
2. 共享内存：SysV compute ring 各 block 的 host registration、解除注册、异步 H2D 及页面/NUMA 行为；不能假设普通 pinned heap 测试等价。
3. 调度：stream/event、H2D lookahead、block lease、按 sequence 发布、Drain/Abort/EOD；转换 API 名称不保证生命周期语义等价。
4. 结果：先过现有数值门禁，再验证 GPU-only 与生产几何 Full 的实际速率、计数闭合和清理；已有 NVIDIA 30G 结果不能跨平台继承。

建议方向属于设计判断：若确定采用海光，先借鉴 MWA 的 HIP/DTK 路线；若确定采用摩尔线程，先借鉴官方 MUSA 原生工程的构建和 runtime 适配。保留当前已验收 CUDA 后端，在独立后端/分支验证；现阶段不为未知硬件全面重写为通用框架。

## 未证实与本次操作范围

未核查目标国产卡实机、SDK 动态库/API 全量兼容、PSRDADA ring 注册或生产速率；没有远程运行、产品代码修改、结果索引修改、commit 或 push。本次只新增本研究记录。源码引用含可变分支时，后续选型应冻结具体 revision 和 SDK 身份。
