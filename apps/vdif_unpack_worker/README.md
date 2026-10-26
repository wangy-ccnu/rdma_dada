# vdif_unpack_worker

`--copy-mode memcpy|non-temporal` defaults to `memcpy`. Explicit
`non-temporal` requires `--payload-storage direct-compute-ring` and x86-64
SSE2; invalid scope or unsupported CPU is rejected before HDU connections.
Packet payload size remains adjustable through the Observation geometry.
Ready and final schema1 JSON add `payload_copy` with `requested_mode`,
`effective_mode`, unsigned `nt_bytes`, `cached_bytes`, `store_fence_count`.
The mode names select a hybrid policy: cached edge bytes are intentional.
These counters do not depend on `--diagnostics timing`.

The task8c controller exposes `--unpack-copy-mode` with the same enum/default,
requiring unpack/dbnull/direct-compute-ring for NT. It preserves the selector
in the request/plan and worker argv, checks ready/final mode and byte/fence
closure, and retains original ready/argv/result JSON during compaction.
Historical default results without this object remain replayable with
unavailable telemetry, not invented zero counters. Explicit NT cannot PASS
without matching evidence. The current 4096-byte aligned real-ring test
requires all copied bytes NT and positive fences; variable sizes may use
cached edges. Observation/resolved-plan/header schemas and identities do not
change.

For a bounded server-owned IPC check without network traffic, retain all
existing explicit executable/path arguments to
`scripts/vdif_unpack_direct_integration.py` and add, for example,
`--copy-modes memcpy non-temporal --payload-bytes 8 72 4096 4104
--cases full partial reordered missing --repetitions 1`.
The default original matrix is still available with no selectors. Only the
direct store runs NT; the window-copy control stays memcpy. Linux/PSRDADA and
four allowed CPUs are required. The runner keeps creator-bound ring cleanup
and original per-case artifacts. Local arm64 tests cannot establish native NT
execution or throughput; those checks belong to the x86 server owner.

`vdif_unpack_worker` 是独立的 CPU/PSRDADA 进程，连接 raw ring 和 compute ring：

```text
raw ring (Project VDIF records, TFP)
  -> coordinator + parser worker pool + sole writer
  -> compute ring (payload-only, block-scoped ATFP)
```

启动前用 `observation_config_compile` 生成统一产物，并按 `ring_plan.json` 的精确 block
size 创建两个 ring。进程只读取同一份 `resolved_observation.json`；每个 transfer 开始时
校验 `CONFIG_ID`、`GEOMETRY_ID`、header 数据几何和 ring capacity，一致后才发布 compute
header。

```bash
vdif_unpack_worker \
  --plan artifacts/resolved_observation.json \
  --thread-cpus 14,15,16,17,18,19
```

CPU 列表顺序固定为 `COORDINATOR,WORKER...,WRITER`，至少包含三个互不相同的 CPU；
worker 数量由中间 CPU 数量确定。CPU 14–19 是当前 qths1 NUMA1 测试 profile，不是产品
默认值。应用会设置并核对每个 pthread 的实际 affinity。

## 并行处理模型

1. coordinator 持有一个 raw block，把 records 划分为连续区间；
2. parser workers 并行解码为预分配的 16-byte、无指针 descriptor；
3. coordinator 按原始 record 顺序更新 Station watermark、解决 duplicate 并预留 window slot；
4. workers 并行把已接受的完整 TFP payload 复制到互不重叠的天线平面；
5. coordinator 将完成的 window range 作为 immutable lease 放入有界 ready queue；
6. sole writer 是唯一调用 compute-ring Acquire/Commit 的线程，并按 ordinal 顺序发布；
7. writer 返回 ACK 后，coordinator 才能复用对应 window range。

因此 raw ring 始终只有一个 reader，compute ring 始终只有一个 writer，不引入额外
PSRDADA ring。所有 descriptor、queue 和 lease storage 在 transfer 准备阶段分配； measured
per-record path 不做 heap allocation，也不打印逐包日志。

## 数据和失败语义

raw record 是 `32-byte Project VDIF header + TFP payload`；packet header 不进入私有 window
或 compute ring。输出 block 是 payload-only、block-scoped `[A,T,F,P]`。同一天线的一整个
TFP payload 只复制一次；partial EOD block 只提交有效字节。

未知 Station、重复包、invalid-data、迟到包和 observation 边界外包计数后丢弃；缺失
Station 和完全缺失 group 在 missing-wait watermark 或 EOD 时补零。任一 parser、
coordinator、writer、ring 或 affinity 错误都会终止完整 transfer；EOD 时先结束 parse/copy，
finalize partial range，等待所有 writer ACK，再发布 compute EOD 并 join threads。

`processing.run_once=false` 在一个 transfer EOD 后重新锁定两个 HDU，等待下一份 header；
`true` 用于有限功能或验收测试。当前第一版 worker 接受 `PKT_NBIT=16` 对应的 CI8
（8-bit 实部 + 8-bit 虚部）；CI16 codec 已存在，但尚未开放为 worker 输入模式。

实例内架构见[数据面架构](../../doc/PIPELINE_ARCHITECTURE.md)；
多服务器接入和验收边界见[项目状态](../../docs/PROJECT_STATUS.md)。

## 实验性 direct compute 模式

默认 `--payload-storage window-copy` 保留上面的 private window 和异步 writer。
可显式选择 `--payload-storage direct-compute-ring`：workers 将 accepted payload
写入尚未发布的 compute block，coordinator 独占 reserve/FIFO publish；不创建旧的
writer thread，也不分配完整 private payload window。CPU 列表仍按原格式解析，末项
writer CPU 在 direct 模式不启动线程，中间项仍是 parse/copy workers。

Observation 的 `blocks.compute_ring_blocks` 和实际 compute ring 都必须是 48；
这没有改变 Observation/header schema。logical `window_blocks=33`、26 groups/block
对应 858 groups，显式 `--reorder-horizon-groups 416` 及 Station 最小 watermark 规则
保持不变。physical48 不扩大 logical33，也不能用于强制提前判缺包。先完成 accepted
copy barrier，才可补零、发布或复用。尾块按实际有效 group 数形成紧凑 ATFP 天线平面。

生产候选 A469/F4/P1 的 compute48 + raw16 bulk memory 共 3,202,827,264 B
（约 2.983 GiB），另加 metadata/output/GPU 资源。全部 compute block 的 CUDA host
registration 增大锁页占用，不改变每个 GPU slot 的 device buffer 大小。

成功 EOD 可开始下一个 transfer。direct 失败会记录 `ok=false`、已知 reservation
计数、`direct_ownership_uncertain` 和 owner-cleanup-required 状态后直接退出，避免
generic stop/close/unlock 将未完成 reservation 当作 full block 发布。SIGINT/SIGTERM
采用 async-signal-safe fail-stop，可能没有 result JSON；owner 必须将缺少 snapshot
视为 UNKNOWN，按现有 deadline 停止精确 owned processes 并执行 fingerprinted ring
cleanup，再启动新观测。零字节/short close 是 EOD，不能当作取消接口。

ready/result JSON 和日志记录 selector、真实 private payload bytes、packet/block
计数、已知/未知 ownership；启用 timing 后记录实际 worker 和 reserve/publish 时间。
direct 不输出虚构的 writer-copy 时间。

小规模 CPU/PSRDADA 检查入口为 CTest `vdif_unpack_direct_ipc_integration_test`，
版本化 runner 是 `scripts/vdif_unpack_direct_integration.py`。它使用实际 allowed cpuset，
预检完整 IPC key family、一次性 exclusive create、记录 creator-bound object ID，
清理仅使用匹配 fingerprint 的 IDs；不调用 `dada_db -d` 或 persistence `-w`。
正常 full/partial/missing/连续双 transfer 与 direct 的容量拒绝、取消、非法 raw tail、
consumer stall 分别检查，默认每项三轮。结果保留在指定 output directory 的 suite/run
JSON 和原始日志。macOS 的 portable/fake 测试及语法检查不代表真实 IPC PASS。
2026-10-25 已完成 qths1/qths2 小规模真实 IPC 验收：核心每机39例（三轮），最终诊断
补验每机13例（单轮），全部用例与独立清理断言通过。`missing-per-second` 在两模式中
均已验证；direct 的其他分类遥测不承诺与旧日志逐字段等价。生产尺寸分配、GPU注册和
30G性能未测试。身份、重复次数和权威工件见[功能验收记录](../../docs/control/unpack-direct-compute-window-20261025.md)。
