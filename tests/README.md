# 构建与运行测试

优先用 CTest：配置路径、临时权重和测试参数以 `CMakeLists.txt` 的注册项为准，
不要把测试名猜成构建目标，也不要省略直接调用所需的参数。
当前完成范围见[项目状态](../docs/PROJECT_STATUS.md)，服务器规则见[验收要求](../docs/agents/testing.md)。

## 构建

便携 CPU 测试：

```bash
cmake -S . -B build -DBUILD_TESTING=ON -DBUILD_RDMA_PIPELINE=OFF -DUSE_CUDA=OFF
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

RTX3090 CUDA 数值测试，不连接 PSRDADA：

```bash
cmake -S . -B build-cuda -DBUILD_TESTING=ON -DBUILD_RDMA_PIPELINE=OFF \
  -DBUILD_SSD_BENCHMARK=OFF -DUSE_CUDA=ON -DCMAKE_CUDA_ARCHITECTURES=86
cmake --build build-cuda --parallel
ctest --test-dir build-cuda -L cuda --output-on-failure
```

Linux、PSRDADA、libibverbs 与 CUDA 齐全时，另启用 adapter/integration 测试：

```bash
cmake -S . -B build-linux -DBUILD_TESTING=ON -DBUILD_RDMA_PIPELINE=ON \
  -DUSE_CUDA=ON -DCMAKE_CUDA_ARCHITECTURES=86 \
  -DPSRDADA_RUNTIME_BIN_DIR=/home/user/psrdada/bin
cmake --build build-linux --parallel
```

CUDA 架构与 PSRDADA 路径按目标机确认；服务器使用已验证的 CMake/CTest 配套版本。
涉及实际进程、ring、GPU或网络的测试，执行前须满足资源与授权条件，不在文档整理时运行。

## 选择测试

```bash
ctest --test-dir build -N -V                         # 列出注册项及精确 argv，不执行
ctest --test-dir build -R 'vdif|unpack' --output-on-failure
ctest --test-dir build -R 'multiserver' --output-on-failure
ctest --test-dir build-cuda -R 'beamform|stokes' --output-on-failure
ctest --test-dir build-cuda -L cuda --output-on-failure
ctest --test-dir build -R '^TEST_NAME$' --repeat until-fail:3 \
  --stop-on-failure --output-on-failure
```

| 范围 | 主要覆盖 |
| --- | --- |
| Observation/config/header | 几何、身份、权重切片、header传播、溢出与非法配置拒绝 |
| RDMA policy | flow掩码、错误长度/CQ分类、WR重投递、drain与完整record发布 |
| VDIF/unpack | 包格式、Station→A、时间轴、重复/迟到/缺失补零、ATFP字节与partial/EOD |
| direct compute/NT | 有界reservation、单一发布、所有权失败、可变payload及cached边缘/fence |
| sender | schema/Station分片、pacing/batch、固定source与loopback字节一致性 |
| CPU/CUDA modules | 转换/转置、Beamform、Power、coherency与SUM/MEAN积分的独立oracle |
| GPU pipeline | slot生命周期、乱序完成/有序发布、block/byte计数、失败传播 |
| multi-server | 配置、bundle、持久状态、SSH/主机监管、归属清理与campaign契约 |

loopback 需要本地 socket 权限；CUDA/PSRDADA 测试缺环境可返回77并标为 skip。
skip、未注册、未构建和缺参数都不是 PASS。离线/mock 通过不等于真实数据流通过。

## 真实 IPC 与组合链

只读原生 ABI 检查使用 `psrdada_ipc_layout_probe` 和注册的
`multiserver_native_ipc_layout_test`。会创建实际资源的注册项包括：

- `vdif_unpack_worker_integration_test`：full/partial/missing、连续transfer、身份与容量拒绝。
- `vdif_unpack_direct_ipc_integration_test`：48块direct/reference、取消、stall及精确归属清理。
- `pipeline_worker_resolved_integration_test`：Observation编译、CUDA组合链、输出字节与EOD。

direct IPC 的版本化入口为 `scripts/vdif_unpack_direct_integration.py`，选择项见其
`--help`；CPU affinity由实际allowed cpuset验证，不能为凑通过悄悄减少覆盖。
`pipeline_lifecycle_hooks_test.py --deployment ABS` 是显式Linux资源测试，不混入普通离线自测。

`pipeline_worker_resolved_integration_test` 需要配置时记录的PSRDADA绝对目录。
设置 `PIPELINE_TEST_RESULT_ROOT` 可保留当次独立结果，否则使用并清理临时目录；
输入、ring、进程和清理必须绑定本次归属，不按固定key清理未知资源。

## 特殊参数与数值证据

- 直接运行带参数的二进制前，先用 `ctest -N -V` 查注册argv。
  `beamform_module_test`、`pipeline_worker_core_test`及部分组合测试会创建并删除临时NPY，
  不得传入生产权重。P=1/P=2 fixture不能互换。
- 固定P=1 CUDA权重为 `tests/data/beamform_cuda_weights_f2_p1_a2_b2_i8.npy`；
  可用 `scripts/generate_beamform_test_weights.py` 在明确的新位置生成。
- `stokes_module_test --result-json PATH` 与 `stokes_cuda_test --result-json PATH`
  输出shape/bytes、容差、max abs/rel及NaN/Inf；对应 numerical-evidence 测试核对结构。
  工程输出为AA、BB、AB_REAL、AB_IMAG；I/Q/U/V只在reference中推导。
- `gpu_pressure_fixture_test` 等Python测试是CTest注册项，不一定存在同名build target。
  完整CUDA链末尾同步及数值正确性不能单独证明多stream重叠或性能余量。

单实例网络与GPU压力入口是 `scripts/task8c_rate_point.py`；多实例入口是
`scripts/multiserver_acceptance.py`。它们不是彼此的替代，具体契约见
[控制指南](../docs/control/lifecycle.md)及各自 `--help`。
测试数据、展开日志和清理过程留在已忽略的结果目录，不作为工程文档提交。
