# Multi-server development task ledger

Coordinator: 多服务器同步开发 (`01a090fd-55d8-7b83-9ea1-1a53eaa1b952`).
Branch: `codex/multi-server-observation`. Updated: 2026-10-15.
Procedure: [delegated development](../agents/delegated-development.md).

## Direct compute window (2026-10-25)

New isolated branch `codex/unpack-direct-compute-window`, worktree
`/Users/ywang/.codex/worktrees/unpack-direct-compute-window/rdma_dada`.
Coordinator for this section: 模块开发 (`019fbaf1-006f-7970-8566-5d3d51086698`).
The header and older entries above/below describe the inherited feature history;
their retained `.staging` evidence stays in the original multi-server worktree.

Performance follow-up authorized on 2026-10-25: qths2, direct-compute-ring/48,
A469/F4/P1, nominal30G (30.2505Gbps UDP target), preparation1s,
**warmup0/measured3,60s each**, unpack/dbnull only. Task4 minimally integrates
the formal runner and original lifecycle-result evidence without changing data
algorithms. The new direct test path reuses creator-bound SysV-token/object-ID
cleanup; an inherited allocator ownership defect in the old default test path
remains separately documented, not repaired by retries. Current follow-up state:
`RUNNER_SERVER_VERIFIED / QTHS2_30G_PRODUCT_FAIL / CLEANUP_PASS`. Two scoped review
rounds addressed post-stop evidence retention and authoritative child termination;
coordinator independently passed18 direct/ownership/stop-gate tests. Server
controller186 tests x3 and preflight passed; measured01 failed formal packet
closure by3,975,190 packets, measured02/03 not started, no retry. Native direct
allocation/child-stop/object-ID cleanup were exercised and confirmed; no stable
30G throughput acceptance. See [authoritative functional/performance record](unpack-direct-compute-window-20261025.md#qths2-a46930g-unpack-only-attempt-2026-10-26).
No GPU/output,
extra baseline campaign or result promotion was part of that test. The later
user-authorized scoped Git integration below is separate from runtime acceptance.

Minimum copy-mechanism follow-up (2026-10-26): isolated qths2 libc4096B memcpy
versus SSE2 NT, raw16/compute48, four workers and NUMA1; no product/RDMA/ring/GPU
flow changes. After retaining one rejected2s PMU window, the unchanged diagnostic
passed3x5s per mode, byte closure,100% counter coverage/window gates and cleanup.
Coordinator independently checked12 PMU hashes/reparses and6 native hashes.
Copy rate5.9344→7.8114GB/s; normalized DRAM traffic-29.79%, RFO-99.90%.
State at diagnostic completion:`COPY_MECHANISM_CONFIRMED / PRODUCT_NT_NOT_IMPLEMENTED`.
This does not overturn the live30G failure or prove its sole root cause.
See the [diagnostic record](unpack-direct-compute-window-20261025.md#qths2-non-temporal-copy-mechanism-diagnostic-2026-10-26)
and this worktree's`.staging/nt-copy-confirmation-20261026/adjudication.json`.

Variable-payload NT integration authorized2026-10-26: implemented opt-in
`--copy-mode non-temporal` for direct-compute-ring and controller
`--unpack-copy-mode`, retaining default`memcpy` and all reorder/missing/single
publisher rules. Runtime payload length is not fixed4096: full aligned64B
destination lines use NT, cached prefixes/tails stay inside that payload;
worker-local fences precede completion. Additive mode/byte/fence evidence is
retained through ready, final result and compact artifacts. Portable focused
7/7 and controller192 tests pass; qths2 six registered native gates each x3
and24 real-IPC cases also pass, including4096/4104B and actual native NT.
Independent complete-increment review found0Critical/0Important; a bounded
3-file closing wave added actual NT pressure-prefix publication coverage and
typed malformed-JSON compaction retention. Scoped re-review addressed both
findings, SPEC/QUALITY PASS, no new findings. Source implementation is reviewed.
Plan:[variable-payload NT](../superpowers/plans/2026-10-26-unpack-non-temporal-copy.md).
State:`NT_VARIABLE_PAYLOAD_ACCEPTED / QTHS2_30G_3X_PASS / CLEANUP_PASS`.
Frozen tested manifest df7c8760... verified305/305 on four hosts; fresh build
/home/user/wy/build-unpack-nt-copy-20261026. Formal suite
unpack-30.2505Gbps-60s-20261026T103504Z, prep1s/60s/warmup0/measured3,
three PASS/cleanupPASS. Each receiver55873377/formalunpack54957420, all469
complete, missing/late/duplicate0, physical NIC discards0, NT225105592320B,
cached0; P95 service10.96/10.97/10.97ms versus13.312ms arrival interval.
Coordinator independently checked10 manifest files,75 embedded raw/SHA
artifacts, native gate logs and24 IPC mode/byte contracts. Raw kernel sysfs
rx_dropped106/run is separately retained, not conflated with physical discard
or the closed verbs flow. Original failed memcpy suite is unchanged; no
additional network/GPU campaign, result promotion, commit/push/merge occurred.
See the [final follow-up record](unpack-direct-compute-window-20261025.md#variable-payload-nt-integration-follow-up-2026-10-26).

Git integration authorized2026-10-26: target`codex/multi-server-observation`.
Scoped code commits are`b1de355`(required diagnostics/cleanup),`9766d89`
(direct48),`8bdcb01`(variable-payload NT); the clean code snapshot passed
all67 portable CTests including UDP loopback. Independent review matched21
direct/NT source/test identities to the server freeze. Versioned test summary
and byte-identical tested manifest are respectively
`docs/control/evidence/unpack-nt-acceptance-20261026.json` and
`docs/control/manifests/unpack-nt-tested-source-20261026.sha256`.
Unrelated multi-server campaign/processed-output WIP and historic deletions
are preserved uncommitted, not silently folded into this integration.
No`pipeline-architecture`change or automatic push is authorized.

Implementation task **Unpack 48-block direct compute window**
(`01a171de-3485-7dc0-935d-019acd94e70d`), gpt-6.1-sol/high, has been created
successfully and has reported read-only preparation complete. State:
`FUNCTIONAL_ACCEPTED / AWAITING_USER_GIT_DECISION`; user explicitly confirmed
the written plan on 2026-10-25. Task1 portable storage and Task2 opt-in PSRDADA
worker integration are implemented and independently reviewed. Fix rounds
addressed uncertain external ownership, bounded test termination and an IPC
helper's undeclared include dependency. The test runner now selects4 observed
allowed CPUs for2 parser workers, with early ENV_BLOCKED if unavailable.
Affected native tests, sanitizer checks and10 fixture/policy tests pass locally;
the inherited whole-suite missing-evidence failure remains recorded, not silently
repaired. Linux linking, actual CLI and real IPC/FIFO/EOD/cancel/stall/cleanup
passed on qths1 and qths2 for frozen source c971af53…:4 registered gates x3 and
39/39 tiny IPC cases perhost, each with confirmed cleanup. Final source review
found no Critical/Important; a single closing wave replaced two native CPU maps
with observed affinity and restored direct missing-per-second output. Its local
native/policy checks pass; frozen source0297d2bb… then passed the2 changed gates
x3 and13 diagnostic IPC cases perhost, each cleanup confirmed. Source review and
its single scoped fix re-review both approve; both Minor findings are addressed.
No30G, GPU or production-size allocation acceptance is claimed. Full identities,
case boundaries and preserved artifacts are in the
[functional acceptance record](unpack-direct-compute-window-20261025.md).
Progress/review evidence is tracked in this plan's ignored
`.superpowers/sdd/2026-10-25-unpack-direct-compute-window/` workspace.
Read-only builder review found two lifecycle ambiguities; the plan now explicitly
reuses existing fail-stop/owner-cleanup and supervisor deadlines. Re-review found
no important unanswered design questions. Implementation has also read the plan
and confirmed the storage/barrier/tail constraints while remaining read-only.
One bounded deliverable owns engine storage, worker multi-block sink/CLI,
minimal build wiring, unit/integration tests and module documentation. Parent
coordinator owns this plan/ledger, independent review and the later handoff to
GPU服务器代码测试. No other implementation writer is assigned.

Source dependency: feature HEAD `9b75c342828c5a8e89011422354186af3646da23`
plus the complete inherited working source. A no-change rsync dry run and
matching inherited tracked diff SHA confirmed the transfer. Frozen base and
patch are retained in `.staging/direct-compute-development/`; identities and
full constraints are in the [implementation plan](../superpowers/plans/2026-10-25-unpack-direct-compute-window.md).

Approved scope: 48 physical compute blocks, single unpack process/multiple
workers, old window-copy path retained, logical window33/horizon416 and Station
watermark unchanged. Reuse the coordinator's accepted/duplicate state and
parallel parse/copy completion barrier. No receiver/GPU algorithm, published
data format, paper, old results or accepted baseline modification.
No source sync, remote execution, commit, push or merge has been performed.


## Current acceptance: MS-07b/c and I1

**ACCEPTED_BUILD_AND_NO_DATAFLOW_GATES**, confirmed by the user on 2026-10-15.
Base `2b746a4`; implementation is integrated in this feature checkpoint.
Independent specification, standards and simplicity reviews are
closed. Coordinator portable CTest: 61 selected tests passed, plus one separately
executed local loopback test. These local results are development evidence.

[Server acceptance](evidence/ms07bc-build-gates-20261015.json) records the tested
source manifest, build/binary identities and the accepted three-repeat gates.
The [tested manifest](manifests/ms07bc-tested-source-20261015.sha256) preserves
that source identity; subsequent documentation changes belong to the current
checkpoint manifest and do not change the tested code.
HF/qths1 source verification passed 309/309 entries. Fresh CUDA/RDMA build:
`/home/user/wy/build-multiserver/ms07bc-20261015`. Compiler, receiver, unpack,
GPU worker and read-only PSRDADA ABI probe built successfully; 13 selected
registered tests met the three-consecutive-pass requirement. Host-test acceptance
uses the isolated three-pass sequence. Remote logs were not changed.

This accepts compilation, controller/host/process tests, compiler integration and
read-only ABI checks. It does **not** accept real packet reception, GPU data flow,
multi-instance data closure, runtime fault isolation or throughput. No task
dataflow resources or temporary capabilities were created. Functional acceptance
remains pending; temporary CAP_NET_RAW, if needed, still requires authorization.
Future tests send no preparation traffic; see [testing policy](../agents/testing.md).

### Retained implementation tasks

All five use gpt-6.1-sol/high from base `2b746a4`. Paths below are relative to
`/Users/ywang/.codex/worktrees/`; all checkouts remain retained. Shared integration,
CMake and maintained guides belong to the coordinator, not to child carry-in files.

| Task title | Task ID | Checkout | Owned implementation |
|---|---|---|---|
| MS-07b B1 主机资源归属与持久记录 | `01a13e05-f037-7fb2-8b7d-6969b0bdb370` | `5eaa/rdma_dada` | `ownership.py`, ownership tests |
| MS-07b B2 进程身份与后台监管 | `01a13e1d-cfa8-7cb0-96f3-64ad8acb2726` | `b910/rdma_dada` | `processes.py`, process tests |
| MS-07b B3 主机命令与常驻监管入口 | `01a13e2a-02f6-7582-8a36-187e03fcef87` | `dca7/rdma_dada` | `host_agent.py`, host CLI/tests |
| MS-07c C1 实际流水线生命周期接入 | `01a13eab-ef59-7992-82ce-e813c3872c50` | `5cf9/rdma_dada` | runtime/compiler integration, optional app hooks, shared lifecycle publisher and tests |
| MS-07 I1 统一功能验收入口 | `01a13edf-bd5e-7691-8e0b-642805af5477` | `04ed/rdma_dada` | acceptance runner/tests and fixed peer fixture |

Implementation deliveries and the accepted no-dataflow stage are closed;
all five conversations are ARCHIVED on 2026-10-15, independently confirmed in
the app's archived-thread listing. Remaining real functional acceptance is
explicitly transferred to the coordinator and existing server-test task, not
marked complete. No implementation correction is currently assigned to these
children. Archive conversations only; retain all source checkouts and evidence.
Some child callbacks were denied; the coordinator retrieved their original frozen
deliveries through thread read/wait before review and integration.

### Evidence still needed for the next stage

- Use the existing versioned acceptance runner and immutable suite/deployments:
  single instance, two GPUs with equal/+1 channels, all-ready gating, rollback,
  finite EOD, graceful/forced stop, local failure with healthy peer continuing,
  and disconnect/reconnect; three clean repetitions per functional case.
- The [Phase0 refresh](evidence/ms07b-phase0-20261015.json) supplies observed tools,
  topology and permissions. The [disconnect probe](evidence/ms07b-disconnect-probe-20261015.json)
  proves ordinary SSH-request exit survival and natural child exit only, not
  reboot recovery, all-session logout survival or full pipeline operation.
- Dataflow permissions, exact fixture inputs and available receiving hosts must
  be resolved before launch. One receiver host with two GPUs is not cross-host
  receiver acceptance. No new saturation campaign is included.
- Product contracts, failure/cleanup rules and runner invocation are maintained
  only in [lifecycle](lifecycle.md); remaining work and isolation are in the
  [roadmap](../superpowers/plans/2026-09-12-multi-server-control-roadmap.md).
  Live business telemetry and UI remain later work.

## Accepted earlier stages

| Scope | Evidence / tested identity |
|---|---|
| MS-01/02 configuration validation | [acceptance](ms01-ms02-acceptance.md); `manifests/ms01-source.sha256`, `ms02-source.sha256` |
| MS-03–05 weights/bundles/compiler | [acceptance](ms03-ms05-acceptance.md); `manifests/ms03-ms05-tested-source.sha256` |
| MS-06 offline lifecycle | [acceptance](ms06-acceptance.md); `manifests/ms06-tested-source.sha256`; committed `d1580f6` |
| MS-07a transport only | [server result](evidence/ms07a-acceptance-20261011.json), [audit](evidence/ms07a-acceptance-audit-20261011.json); `manifests/ms07a-source-20261011.sha256` |
| Observation-only interface cleanup | [server result](evidence/ms08-observation-cleanup-acceptance-20261011.json); `manifests/ms08-source-20261011.sha256` |

Observation cleanup task **Observation旧配置接口清理**
(`01a12abc-4498-7883-8d45-0b7966a70533`, gpt-6.1-sol/high),
checkout `20b8/rdma_dada`, base `78b909e` plus reviewed MS-07a carry-in:
ACCEPTED / ARCHIVED 2026-10-11. It removed legacy standalone configuration
interfaces without changing algorithms/geometry. Its 17 Linux/CUDA registered
tests passed three times; original command evidence was retrieved after callback
failure. The result records the notification-only metadata difference.

| Task title | Task ID | Model / effort | Base | Native checkout suffix under /Users/ywang/.codex/worktrees/ | Status |
|---|---|---|---|---|---|
| MS-01 全局观测配置校验 | `01a099b5-6f39-7400-8dba-deb0f8ad1ef7` | gpt-5.6-luna / high | 920ccbb | `60bd/rdma_dada` | ACCEPTED / ARCHIVED 2026-09-30 |
| MS-02 部署配置与资源冲突校验 | `01a09ad1-e803-7bd1-bbb2-891073f5bd0a` | gpt-5.6-luna / high | 920ccbb | `ae1b/rdma_dada` | ACCEPTED / ARCHIVED 2026-09-30 |
| MS-03 权重按频道无损切分 | `01a0f2c3-08ab-79b2-897a-091bece9198f` | gpt-5.6-luna / high | 5851eaed | `e338/rdma_dada` | ACCEPTED / ARCHIVED 2026-10-09 |
| MS-04 实例配置包生成 | `01a11b57-b539-7d80-86e4-0c72b4892a29` | gpt-5.6-luna / high | 5851eaed | `1209/rdma_dada` | ACCEPTED / ARCHIVED 2026-10-09 |
| MS-05 现有编译器兼容性验收 | `01a11b7e-d6d1-7942-b378-5e520e48d2c3` | gpt-6.1-sol / high | 5851eaed | `179b/rdma_dada` | ACCEPTED / ARCHIVED 2026-10-09 |
| MS-06 观测控制生命周期 | `01a128d3-928e-75d0-9a64-22ff35d0cad7` | gpt-6.1-sol / high | 82ac66f | `bec6/rdma_dada` | ACCEPTED_OFFLINE_CONTROL / ARCHIVED 2026-10-11 |
| MS-07a SSH命令传输 | `01a129ce-5383-79a3-abe1-1f6712304f9a` | gpt-6.1-sol / high | 78b909e | `14f7/rdma_dada` | ACCEPTED_TRANSPORT_ONLY / ARCHIVED 2026-10-11; integrated locally |


Archived means conversation visibility only; source and evidence remain retained.
MS-04a/04b were checkpoints in one task. Historical model settings are not rewritten.

## Document and JSON retention

Keep material only when a user needs to read it or later development/testing needs
to use it. Usage/contracts belong in configuration/lifecycle guides, next actions
in the roadmap, status/task identity here and in PROJECT_STATUS, machine-readable
results in evidence JSON. Do not copy per-round delivery/review transcripts into
these documents or create another archive/status report.

Keep executable schemas/examples/fixtures and authoritative evidence with their
frozen identities. A result JSON and its concise guide link are complementary,
not duplicate reports. Historical manifests describe tested snapshots, not today's
edited documentation. Refresh current identity only at the next stage freeze.
Paper/ablation branches, remote artifacts and retained child checkouts are outside
this cleanup. Commit/push/merge remain user decisions.
