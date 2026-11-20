# 测试与服务器验收

范围、已完成和待办只维护在[项目状态](../PROJECT_STATUS.md)；
调用见[tests](../../tests/README.md)，配置/生命周期见现有控制指南。
只测变更影响的边界，不因为新增功能或文档变动重跑不变的历史性能基线。

## 身份与环境

- 远程工作由既有GPU服务器测试任务执行；开发本地/mock/编译预算不是服务器验收。
- 运行前只读确认程序绝对路径、版本/选项、动态库、用户/权限、NIC/link/MTU/NUMA、
  CPU/GPU/内存、时钟和必要容量。缺失事实只阻塞依赖该事实的阶段，不猜路径或静默装库。
- qths1使用 `/home/user/wy/tools/cmake-3.31.12/bin/cmake` 及配套`ctest`，
  CUDA/PSRDADA位置按实际检查记录；不混用系统工具或旧默认build。
- 临时CAP_NET_RAW必须绑定精确receiver二进制并在结束移除。带capability的加载器行为
  不能用普通`LD_LIBRARY_PATH`下的ldd代替；qths2已登记系统CUDA/PSRDADA库路径，仍须复查。
- 本地功能worktree是源码来源；增量同步保留build、数据和结果。阶段收口/测试交接才刷新
  `config/testing/multiserver-source-manifest.sha256`并完整校验，不在日常文档编辑后反复冻结。
  历史manifest保持原样，它描述历史快照，不拿来验证当前文档树。远端不执行Git。
- 多服务器源码、build、运行目录和结果与论文隔离；硬件共享还须核对实际任务占用，
  不把某台机器的CPU/NUMA/端口写成产品默认值。

## 重复与覆盖

| 范围 | 默认验收要求 |
| --- | --- |
| 配置/CPU/控制/transport | 受影响版本化测试连续三次通过 |
| CUDA数值 | 同输入/seed/tolerance三次，记录shape/bytes、误差及NaN/Inf |
| 进程/ring/网络 | 三次独立、干净生命周期，计数和EOD闭合 |
| 性能点 | warm-up1＋measured3，逐轮满足约定速率、时长和闭合 |
| 故障注入 | 明确输入与期望状态，验证故障、恢复查询和定向清理 |

用户明确指定的campaign参数优先，例如NT unpack采用prep1s、无warm-up、3×60s。
普通多实例campaign默认不发送preparation数据；预启动、READY和共同UTC开始时间仍保留。
后续新数据流测试默认名义时长60s，历史结果不改写。当前1MHz、512samples/packet
要求整包组，因此60s向上对齐为117188组、60.000256s；输入期望与逐轮证据同时保留
requested/effective时长及256samples补齐，不能报告为精确60s。
历史paper-profile的prep1s/无warm-up/3×60s只属于该实验，不反向修改默认或旧结果。
统计全部重复，不挑最好一轮；direct和CTest调用不是两种独立覆盖。
未注册、未构建、缺参数、skip及未执行均不能报告PASS。

## 实际数据流

- 明确测试boundary、产品模式、Station/频道/偏振、block bytes/时间跨度、速率定义与时长。
  配置合法、预算通过、SSH往返、最终字节闭合各自有用，但不能代替持续速率验收。
- 多实例验证频道覆盖/资源冲突、公共时间网格/权重切片、全部READY后启动、准备失败撤销、
  运行故障只隔离故障实例、人工停止整次观测、重启/断连后reconcile且不重复启动。
- 缺失Station不能变成较小阵列；missing/invalid/duplicate/late/zero-fill按原契约单独记录。
  partial/EOD覆盖、实际receiver/unpack/GPU/output计数和处理时长必须核对。
- data rate由实测字节增量和明确时间窗口计算，计划block-aligned rate不是实测值。
  GPU-only用compute-ring payload rate；output以成功ring commit为边界，不以CUDA提交代替。
- 服务P50/P95、arrival间隔、HWM/背压和质量计数共同解释余量；配置多个stream不证明重叠，
  需要事件或时间线证据。扩大ring只缓冲抖动，不解决持续服务不足。

## 运行安全与结果

- 现有拓扑由HF分别连接目标，使用argv或版本化脚本，避免嵌套shell展开和反向自SSH。
- 创建资源前核对输入、二进制、endpoint、就绪条件和归属；wrapper转发信号，
  记录真实子进程PID/PGID、argv及退出结果，后台进程不占用SSH输出管道。
- 只清理本次证明归属的进程/IPC；不广泛pkill、不凭未知key删除。`dada_db -p`会创建资源，
  不是只读探针。未确认退出/归属时保留UNKNOWN及恢复状态，不宣称清理通过。
- 性能测试不引入落盘瓶颈；必要的materialized字节核对另限定范围。
- `TEST_RESULT`、`CLEANUP_RESULT`、通知结果分别记录。环境/同步/harness错误不是产品吞吐失败；
  正确性失败与持续速率不足也分开。超时保留首错和必要进程/资源证据。
- 原始结果与冻结manifest不回写；更正通过可追溯裁决，不能改summary冒充重测。
  清理结果不能覆盖测试结果。通过后也不自动commit/push。
- 工件默认留在已忽略结果目录；保留权威机器结果、实际配置/版本身份、关键原证据和清理证明。
  公共配置一份、每轮仅记录差异；必要原证据可无损归并，先验证独立读取及SHA。
- Git保存可复用runner、回归测试、最小fixture、schema和少量基线profile；不按机器、日期、
  速率点复制脚本。按所选场景生成输入，不生成未执行场景的bundle和故障配置。
  运行期配置、日志、逐轮SHA及清理记录放`.staging/`或`test-results/`，不笼统忽略JSON。
  profile只记录复用配置，具体运行身份与结果留在suite；相同参数不在多个文件重复维护。
- 删除重复展开、临时fixture、已解决诊断、通知回执和过期计划，核对引用不失效。
  已封存suite不追删个别文件或改manifest；删除既有结果按用户批准范围执行。
- 不把测试目录管理、移动清单、文件数量、回收记录或过程日志写进Git/Markdown。
  只维护一个必要的结果入口，论文明确需要时才提交精简机器摘要，不另写同义验收报告。
  已忽略的本地路径不是共享归档；需要跨机器查询的结果入口同时记录可访问的服务器或归档位置。

## Unpack诊断

`vdif_unpack_worker --diagnostics timing` 或controller的`--unpack-timing-diagnostics`
为可选计时，可与`missing-per-second`合用；保持Release和原拓扑。关闭/不可用是明确状态，
不是测得零。workers的parse/copy合计可能重叠，不是stage墙钟或DRAM带宽；
`parse_workers/copy_workers`包含dispatch/barrier，`prepare_missing`包含扫描及补零，
`writer_copy`不包含Acquire/Commit。direct没有异步writer，不制造旧writer指标。

`scripts/unpack_copy_benchmark.py --help` 是A/B/C内存诊断入口：A为raw→window，
B为window→compute，C为实际engine＋异步writer；不是PSRDADA/NIC/backpressure验收。
真实CPU/NUMA、有效字节、计时与检查阶段需记录，初始化/prefault/后检查不并入copy计时。
CPU百分比的一核为一个逻辑CPU；缺失采样不补零。有效GB/s不是DRAM读写流量之和。

可选`--perf-stat`先验证固定sudo/perf/FIFO权限；不提升native进程，不改sysctl或网卡。
core事件是指定CPU的system-wide而非TID独占；IMC按socket统计并含背景，
不作payload独占归因或未经约定的idle扣除，已按MiB缩放的CAS只换算一次。
保留原始count/unit/runtime/running百分比，必需事件至少90%coverage；不可用不是零。
计时用enable/disable请求与ACK包络，IMC速率用包络中点，保留半宽不确定度；
两端与native测量时长差不超过5%，不能以sampler总寿命或counter runtime代替。
未确认sampler退出时不删FIFO、不称raw hash已固定或清理PASS。
这些诊断只支持对应内存路径结论，不能单独确定真实数据流的唯一瓶颈。

接收端`--diagnostics timing`记录调用耗时及每1024次poll的采样区间，不等同于纯阻塞时间。
