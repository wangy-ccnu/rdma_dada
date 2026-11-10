# 本工程移植海光 DCU 的只读评估

日期：2026-10-11。范围：结合当前本地源码、MWA-vcstools HIP/DTK 实例与官方 API 文档，估计移植边界与工作量；不修改产品代码，不运行远程命令、构建或测试。本报告不是已通过的 DCU 兼容性/性能证明。

## 结论

移植可行，主要工作集中在 GPU backend、stream/event 调度、PSRDADA ring 注册和测试工具链，**无需重写 RDMA receive 或 parallel unpack**。建议在独立分支保留现有 NVIDIA 后端，增加构建时选择的 HIP/DTK 后端，而不是全工程替换 CUDA 名称或先改写为通用计算框架。

条件估算：一名熟悉本工程与 C++/GPU 的工程师，在已有可用 DCU 服务器、配套驱动/DTK、NIC 与测试权限的前提下，约 **5–10 人日**完成编译、模块数值与 compute-ring 流程原型；约 **20–35 人日（4–7 工作周）**完成双后端集成、生命周期/错误路径、生产几何 Power/coherency 全链正式验收与 NVIDIA 回归。前者包含在后者中，不是相加。若目标复数 GEMM 或共享内存路径需专门调优，再预留 **2–4 周**；硬件吞吐不足不保证通过软件调优解决。以上为工程判断，不是实测工时承诺。

## 1. 当前源码基线与 MWA 的可借鉴边界

本次当前 checkout 为 `codex/pipeline-architecture`，HEAD `dd475b162653f367c74a8649091420a937da00b4`，存在数值 suite 等未提交改动，均保留。评估以当前文件为准，不能将它误当成 HEAD 的纯净快照或把 GPU-only worktree 的历史阶段说明当成当前代码。

当前 `src/pipeline/gpu_block_pipeline.cpp` 已包含独立 H2D stream、per-slot compute stream、`pending_compute_slot` 与 `ONE_BLOCK_H2D_LOOKAHEAD`；移植必须保留现有前瞻、lease、按 sequence 发布及 EOD/Drain/Abort 语义，不应退回旧串行版本。

MWA 的固定 HIP revision `9b1d61d94f8c9229e489b62da48790e819a46b31` 有真实 HIP beamforming、HIP/CUDA 并列构建以及 DTK22.10.1 容器配方；但其 beamforming 是自定义 shared-memory 归约，不是我们使用的 batched BLAS。其文件驱动输入、同步复制/device synchronization 与本工程实时 ring/lookahead 不同，不能直接复制成我们的后端或沿用其科学结果当作30G验收。[MWA CMake](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/CMakeLists.txt)，[HIP kernel](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/make_beam/form_beam.hip.cpp)，[DTK 配方](https://github.com/fxzjshm/MWA-vcstools/blob/9b1d61d94f8c9229e489b62da48790e819a46b31/docker/Dockerfile_dtk_22.10.1)

## 2. 模块改动范围

| 部分 | 当前绑定与拟修改 | 难度 |
| --- | --- | --- |
| 构建/设备选择 | `CMakeLists.txt` 的 CUDA language、CUDAToolkit、SM86及库链接；增加互斥或明确选择的 CUDA/HIP build 配置，核实目标 DTK 的 clang、HIP CMake包、BLAS库及实际架构编译参数 | 中 |
| conversion/transpose | `modules/complex_convert/complex_convert_cuda_backend.cu`；迁移 runtime/launch 并核验 ATFP→TFPA/TFPB相关布局。当前 shared32×33、thread block32×8可先保留正确性，再依据目标 LDS/wave 调优 | 低–中 |
| beamforming | `modules/beamform/beamform_cuda_backend.cu`；cuBLAS handle/stream/CF32 GEMM变为对应目标 BLAS；保留权重、转置、leading dimension和batch stride，不替换为MWA归约算法 | 中–高 |
| Power、coherency、积分 | `modules/power`、`modules/stokes`、`modules/time_integrate` 的 GPU backend；简单线性算术及K积分循环，数值与尾块语义不变 | 低–中 |
| H2D/D2H 与 block pipeline | `modules/transfer`、`src/pipeline/gpu_block_pipeline.cpp`、`apps/pipeline_worker/main.cpp`；移植分配、pinned输出、stream/event、依赖/计时、异常传播与资源回收 | 高，主要验收工作 |
| ring 注册 | 当前 `dada_cuda_dbregister/dbunregister` 为CUDA专用；增加本工程内部的HIP ring adapter，保留SysV/PSRDADA锁定、逐块登记和失败回滚；不必fork整套PSRDADA | 中–高，首要阻塞探针 |
| 类型/配置/元数据 | `execution_context.h`、`block.h`、backend executor头、模块分派、worker/Observation/Resolved配置校验；增加真实HIP backend及device-memory身份，不能把HIP伪装为CUDA | 中 |
| metrics/controller/tests | NVIDIA设备检查、动态库身份、工具选项、Nsight/nvidia-smi路径需与DCU分开；数值证据/实际速率/计数闭合/cleanup保持同一契约 | 中–高 |

当前六个 `.cu` backend（beamform、complex_convert、power、stokes、time_integrate、transfer）合计约1,155行；`gpu_block_pipeline.cpp`约1,279行，worker入口约1,446行。这是核查规模，不意味着要全部改写。预计包含新增后端、分派、配置和测试约30–50个文件，不能只按CUDA函数替换次数估算。

### 基本不应改动

- `rdma2dada` 的接收/CQ/WR/NSGE2 direct placement与flow规则。
- `vdif_unpack_worker` 的Station ID→A映射、parallel parser和单一有序写出。
- PSRDADA ring的字节布局、4096B header、CPU raw/compute/output contract及EOD语义。
- 纯CPU reference、权重文件内容、AA/BB/AB_REAL/AB_IMAG与积分数值定义。

这里“不改”指算法与边界不因GPU厂商改变；换主机仍须确认CPU/NIC/NUMA、库/ABI与完整性能，不能继承NVIDIA主机的吞吐结果。

## 3. 两个决定性兼容性点

### 3.1 复数 strided-batched GEMM

当前使用 `cublasGemmStridedBatchedEx`，CF32输入/权重/输出，列主序解释，batch数为F×P，input/output leading dimension横跨所有F/P批次，stride分别为A/B。还按stream维护独立BLAS handle。

官方 hipBLAS 提供 `hipblasCgemmStridedBatched` 与 Ex接口，说明复数batched GEMM有可用迁移路线；但必须在目标DTK库上用**当前interleaved批次和实际leading dimension/stride**做小型数值测试，不能以普通连续GEMM成功替代。[hipBLAS API](https://rocm.docs.amd.com/projects/hipBLAS/en/latest/reference/hipblas-api-functions.html)

海光官方DTK25.04.2更新摘要也提到FP32/FP64复数GEMM通用性优化；这仅是厂商库能力线索，并未核实目标型号/当前安装版本的精确函数、布局或速度。[海光官方更新](https://developer.sourcefind.cn/category/dynamics/detail?post_id=bcb25a5f-bbb6-11f0-b077-0242ac150003)

首版HIP应使用FP32数值路径。现有NVIDIA `CUBLAS_COMPUTE_32F_FAST_TF32` / tensor-op选项不是厂商中立语义：HIP后端若不支持同一模式应明确拒绝，不能静默改精度或宣称等价。MWA的HIP自定义归约也不证明BLAS性能。

### 3.2 SysV compute ring 注册

当前worker调用PSRDADA的 `dada_cuda_dbregister`；本地PSRDADA源码先 `ipcbuf_lock`，再对每个host ring buffer执行 `cudaHostRegister`。不能继续链接CUDA helper去控制DCU。

HIP有 `hipHostRegister/hipHostUnregister`，但不同平台flag、mapped/pinned实现及异步行为需核实；API返回成功不等于SysV共享内存的H2D带宽和CUDA一样。[HIP memory API](https://rocm.docs.amd.com/projects/HIP/en/latest/reference/hip_runtime_api/modules/memory_management.html)，[具体注册API](https://rocm.docs.amd.com/projects/HIP/en/latest/doxygen/html/group___memory.html)

建议新增本工程内部adapter：保留ring锁定与逐block地址发现，登记已成功块，失败按已登记集合回滚；H2D完成前保持lease，不允许writer覆盖；Drain/Abort完成运行中操作后才unregister。注册生命周期是reader进程本地状态，不应由writer进程注册替代。该路径仍是host ring→device copy，不是GPU直读ring，也不是NIC→显存GPUDirect。

## 4. kernel与调度的移植风险

核查当前backend未发现依赖NVIDIA warp shuffle或PTX inline assembly的实现；Power/stokes是256线程的线性kernel，integration是标量K循环。其源码翻译难度低于高度NVIDIA专用的kernel。transpose中的32 tile是性能选择，不能简单把32理解成必须改为64的正确性约束。

HIP官方提醒不要固定假设warpSize；AMD/HIP体系的wavefront随架构而变，因此未知DCU型号不能直接套gfx架构或wave64。应从目标设备/SDK查询并保持block级同步正确性。[HIP language extensions](https://rocm.docs.amd.com/projects/HIP/en/latest/how-to/hip_cpp_language_extensions.html)

HIP有stream/event与异步API，但event重用、跨stream wait、默认stream影响、host API阻塞、BLAS内部同步及Abort/Drain仍须实测。CPU侧slot scheduler、公平轮转、sequence单一发布可复用；不能仅看到3个host slots就声称3条GPU流水线并发。[HIP stream management](https://rocm.docs.amd.com/projects/HIP/en/latest/reference/hip_runtime_api/modules/stream_management.html)

## 5. 最小实施/验收顺序（尚未启动）

1. **环境与三探针，2–3人日量级。** 先只读确定DCU型号、驱动/DTK、编译器/BLAS/动态库、PCIe/NUMA与NIC；测试普通pinned与SysV ring注册H2D、当前CF32 GEMM布局、跨stream event/overlap。失败即缩小环境/性能问题，不先移植全工程。
2. **GPU模块原型，约3–7人日。** 六backend与最小构建分派；沿用CPU reference验证conversion、beamform、Power、coherency、SUM/MEAN、partial/EOD，记录shape/bytes、tolerance、max abs/rel、NaN/Inf与版本身份。与步骤1合计约5–10人日POC。
3. **生产集成。** 真实HIP backend身份、ring adapter、lookahead/event/Drain/Abort、预算/metrics和runner目标支持；保留原CUDA后端，减少平行整套worker复制。
4. **验收。** 首先compute-ring单次低速，再生产几何GPU-only；随后469 Station Power与coherency full名义30G、60s、prep1s、warm-up1+measured3，按照已有boundary计数/损失/实际速率/资源清理契约验收。NVIDIA后端重新构建并执行受影响数值和生命周期回归；上游未修改部分无需机械重做所有历史实验。

步骤3/4连同前两步总量估计20–35人日；阶段工时会重叠，不能视为定额。此处只提出评估，正式实现必须经用户批准，在独立分支且遵守现有开发/服务器测试归属。

## 6. 仍未知，不能承诺

尚未给定实际DCU型号、显存、PCIe拓扑和DTK版本；未核实目标库的精确API/ABI、SysV注册、COPY/compute overlap或469×350复数GEMM速度。最新ROCm文档是API迁移依据，**不是海光DTK各release全量兼容证明**；DTK22.10.1的MWA容器也不是本工程推荐SDK版本。[DTK官方入口](https://developer.sourcefind.cn/dtk)

因此现在可以承诺的是保留现有CUDA实现/契约、将改动限制在GPU后端和适配边界；不能保证特定海光卡不调优即达到30G，更不能把此前NVIDIA约90G GPU-only结果套到DCU。

本次仅新增本评估文档，无产品/配置/manifest/Git修改，无远程访问或测试。
