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

真实多实例运行前先构建probe，并用 `multiserver_native_ipc_layout_test`（显式
`--probe`绝对路径）核对已安装PSRDADA ABI；portable skip不能授权创建IPC。
无输入native lifecycle hook使用独立、已验证的pipeline deployment，不消耗冻结campaign资源；
没有版本化fixture时报告未覆盖，不手写临时编排。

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

## 多实例控制与验收

普通离线控制回归不创建ring或网络流；需compiler的路径显式提供：

```bash
python3 -B -m unittest discover -s tests -p 'multiserver_*_test.py'
python3 -B tests/multiserver_pipeline_runtime_test.py --compiler /absolute/observation_config_compile
```

SSH的显式 `multiserver_transport_test.py --remote-probe` 只证明命令往返，
不证明监管或数据流；参数按 `--help` 提供已验证的SSH/Python/peer/known-hosts路径。
服务器先完成Phase0、源码/二进制SHA及loader门禁，再生成短UTC窗口fixture；工具链、
CUDA/PSRDADA实际路径和RPATH按[服务器规则](../docs/agents/testing.md)及目标机事实确认。
capability receiver须记录 `readelf -d`、干净环境 `ldd` 及实际启动，验证传递依赖；
仅 `LD_LIBRARY_PATH` 不足以证明secure-exec可用；不改全局ldconfig或sudo绕过。

以下由服务器测试任务在HF执行；`OPERATOR_JSON`、`CAMPAIGN_ROOT`、`RESULT_ROOT`
须为已核对的绝对路径，后两者为新目录。

**换速率、频道数或 GPU 数的正常观测**使用同一个实验入口。复制
[4+4 回归输入](../config/testing/multiserver-qths1-4plus4-v1.json)，只编辑实验 JSON；
`OPERATOR_JSON` 单独提供现场主机、二进制身份和本次开始时间，不用它重复填写实验几何。
发送端与接收端配置均由工具生成，不要手改生成的 `sender-*.json`、bundle 或 `suite.json`。

- `assignments` 中每项对应一张 GPU；按顺序分配连续频道，当前观测协议要求各实例的频道数最多相差 1。至少两个站，两个发送端各模拟一部分站，所有实例均接收全部站。GPU、CPU/NUMA、端口和 ring key 必须与现场资源匹配；换到新机器时，还要确认 CUDA 的设备编号对应资源清单中的物理卡，不能只凭两者都叫 GPU0 判定。
- 实时观测不是给收发两端各填一个 Gb/s。速率来自 Station 数、各实例频道数和采样间隔。保留每频道 1 MHz 时，改站数或频道数；只增加 GPU、重新切分同一批频道，不会增加总信号数据率。若改采样间隔，现有数据头要求每秒采样数和每实例积分后的输出字节率均为整数。
- `receiver_wr_num` 是显式接收队列深度。原基线值为 1024；若用很少的站做低速实验，当前每 block 有 `32 × 站数` 条记录，WR 不能大于它，也不能小于 poll 批量 32。例如 4 站可在 JSON 中指定 WR=64，不会自动降档。
- 原 4+4：125 站、每路 4 频道，每路信号 **8 Gb/s**、含 VDIF 头的 UDP 数据 **8.0625 Gb/s**。改为 8+7 后，信号总量为 **30 Gb/s**，两路 UDP 目标分别为 **16.0625、14.0625 Gb/s**。这只是配置举例，不是该速率已通过。沿用原环大小时，8 和 7 频道均超过原每实例 1 GiB 主机内存预留，需要在 JSON 中按现场容量调整；不会自动放宽 MTU、内存或 CPU 隔离门禁。

先生成配置，按下述既有流程安装和预检，再把**同一份实验 JSON**交给验收端：

```bash
python3 -B tests/fixtures/multiserver_campaign_fixture.py --experiment "$EXPERIMENT_JSON" \
  --operator "$OPERATOR_JSON" --output "$CAMPAIGN_ROOT"
# 安装生成的目录，完成下述预检后：
python3 -B scripts/multiserver_acceptance.py --experiment "$EXPERIMENT_JSON" \
  --suite "$CAMPAIGN_ROOT/suite.json" --output "$RESULT_ROOT" --normal-only
```

生成时冻结输入；恢复时不能换实验。默认 3 轮，不加 warm-up 或 preparation。轮次间隔保持 120 秒，观测时长向上对齐到整包后不超过 90 秒，给清理和下一轮就绪留至少 30 秒。逐发送分片用实际 UDP 数据字节数和发送耗时验速，`rate_tolerance_ppm: 20000` 表示允许偏差 ±2%，可收紧；分片实测速率之和不是网卡线速。包数、GPU 输入输出、EOD 和清理仍须分别闭合。本入口覆盖 Power 正常观测，不代替故障场景或最大吞吐验收；历史 4+4 结果不需要重跑。

**原完整四实例六场景（18轮）**仍保留原入口，
路径/身份/时限契约见[控制指南](../docs/control/lifecycle.md)：

```bash
python3 -B tests/fixtures/multiserver_campaign_fixture.py --operator "$OPERATOR_JSON" --output "$CAMPAIGN_ROOT"
python3 -B scripts/multiserver_acceptance.py --suite "$CAMPAIGN_ROOT/suite.json" --output "$RESULT_ROOT"
```

安装fixture后，在各接收端逐GPU将 `precheck/HOST-gpuN.json` 作为stdin，按suite的
`endpoints[HOST]` 中 `python_path`、`host_entrypoint`、`deployment_path` 调用同一
`PYTHON -B ENTRYPOINT --deployment DEPLOYMENT`，不要另选入口。
保留每次独立调用的argv/退出码/stdout/stderr；要求exit0、NEW、UNKNOWN、generation null、
数据/EOD证据全false。检查所有接收/发送端state父目录0700；无daemon、ledger、native进程、
ring或observation journal，receiver runs/logs父目录为空且sender未arm。
允许并记录私有host root/agent.lock；失败不得手工补目录后继续或改写冻结UTC。

新四实例正常三轮只生成所选场景，fixture和runner均加 `--normal-only`：

```bash
python3 -B tests/fixtures/multiserver_campaign_fixture.py --operator "$OPERATOR_JSON" \
  --output "$CAMPAIGN_ROOT" --normal-only
python3 -B scripts/multiserver_acceptance.py --suite "$CAMPAIGN_ROOT/suite.json" \
  --output "$RESULT_ROOT" --normal-only
```

该专用suite只生成all_ready3，使用生产pipeline入口，无故障配置；默认生成仍为六场景。
已有完整suite也可仅给runner加 `--normal-only`；所有native/NT/计数/EOD/清理门禁不变。
结果的 `scope=NORMAL_ONLY`、`full_campaign_complete=false` 和其余场景NOT_RUN不代表完整验收。
恢复须保持原选择参数并加 `--resume`，不重发start/故障或更新UTC。

qths1 GPU0/1正常三轮使用以下入口，不生成qths2或故障任务：

```bash
python3 -B tests/fixtures/multiserver_campaign_fixture.py --operator "$OPERATOR_JSON" \
  --output "$CAMPAIGN_ROOT" --qths1-only
python3 -B scripts/multiserver_acceptance.py --suite "$CAMPAIGN_ROOT/suite.json" \
  --output "$RESULT_ROOT" --normal-only --continue-packet-loss
```

operator的campaign_root须与输出的安装路径一致，首轮UTC提前120s、轮次间隔120s。
此模式仅生成qths1两实例、四路sender和三轮all_ready，不生成qths2或故障任务；WR1024，
不发送preparation，无warm-up，每实例UDP目标仍为8.0625Gbps。名义60s按整包组
运行60.000256s并明示两种时长。只有完整native证据且清理PASS的缺包FAIL可继续；
清理失败、sender/worker及其他异常立即停止，原始FAIL保留。默认生成仍为四实例六场景；
历史16.777728s可用fixture的`--duration-seconds 16.777728`显式复现，不覆盖旧目录。
