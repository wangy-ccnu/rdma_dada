# Unpack direct compute window: approved design and implementation plan

> For agentic workers: implement task-by-task using the repository's delegated-development procedure and test-driven development. This is one bounded implementation with coordinator review, not permission for autonomous commits or remote runs.

**Goal:** Remove the normal window-to-compute payload copy while retaining the existing reordering and missing-data semantics.

**Approved design:** User approval in 模块开发 on 2026-10-25: new branch, 48 compute blocks, one unpack process with multiple workers, preserve the old path for comparison, do not change the logical reorder window or missing-data rules, reuse existing code. The user explicitly confirmed this written plan before implementation. Parallel parsing rejects malformed/unknown/out-of-range records; retain the existing coordinator-owned duplicate bitmap and accepted-work assignment so concurrent copies never target the same accepted location.

**Architecture:** Keep raw ring and receiver independent. The coordinator reserves final compute blocks, maps packet ordinal/antenna directly to unpublished ATFP destinations, and owns publication. Workers share that process and write only disjoint accepted payload regions. Completed/finalized blocks publish in sequence; the GPU reads only published blocks. No complete private payload window exists in direct mode. Old window-copy mode remains available and remains the default.

**Tech stack:** Existing C++11 engine, thread barriers, PSRDADA ipcio, CPU reference/fake stores, existing CMake/CTest. No new third-party dependency or PSRDADA fork.

## Provenance and ownership

- Coordinator: `019fbaf1-006f-7970-8566-5d3d51086698` (模块开发).
- Implementation: `01a171de-3485-7dc0-935d-019acd94e70d` (Unpack 48-block direct compute window), gpt-6.1-sol/high.
- Procedure: `/Users/ywang/WorkFile/code/rdma_dada/.worktrees/multi-server-observation/docs/agents/delegated-development.md`.
- Destination: `/Users/ywang/.codex/worktrees/unpack-direct-compute-window/rdma_dada`, `codex/unpack-direct-compute-window`.
- Base: feature HEAD `9b75c342828c5a8e89011422354186af3646da23` plus its complete inherited working source. `rsync -ani` was empty and inherited tracked diffs matched before adding this plan.
- Frozen local base: `.staging/direct-compute-development/approved-base.tar.gz`, SHA256 `3502a1c9407ddbe249e64be0884bbbc51d099ebdf744436f683a8504d06370ba`. Inherited tracked patch SHA256 `dfd3f788e9f310f99c4908ed4aea7610559297b38d19720082881d28b1c8693d`.
- Preserve the original feature worktree, pipeline-architecture, paper/results/catalog and inherited unrelated edits. No commit, push, merge, source sync, server access or test-host changes by implementation.

## Invariants and review focus

- Production candidate: A469/F4/P1, 512 samples/packet, 26 groups/block, 49,946,624-byte compute block; compute ring 48. Raw ring remains 16 x 50,336,832 B.
- Logical window stays 33 blocks/858 groups; explicit reorder horizon stays 416 groups and StationWatermark remains the minimum station highest ordinal. No wall-clock replacement or changed missing/invalid/late/duplicate policy.
- All station/ordinal uniqueness decisions remain coordinator-owned. An accepted bit alone does not prove the worker copy completed: no publication/zero-fill/reuse may race a worker copy, including publication triggered by window pressure within one raw batch.
- Identity includes logical block sequence, physical lease token and generation. Reuse must reject stale work. No raw pointer into a slot merely obtained by modulo indexing.
- PSRDADA has one writer process. A single control owner serializes all reserve/close/abort calls; worker threads never close blocks. Published/GPU-held blocks are immutable until a fresh writer lease is granted.
- End-of-transfer tail keeps compact ATFP antenna planes: valid groups can be derived from expected_groups. Test every tail size, including less than a full block. Do not publish fixed-stride garbage or padded samples as valid data.
- Full missing Station, window pressure, duplicate packets across batches and cancellation with several reservations are required negative tests. Never shrink the window, force-finalize a non-final range or publish unfinished blocks to free capacity.
- Local PSRDADA ipcio supports FIFO multiple open blocks, bounded by nbufs-1. The current unpack sink permits one block; the receiver's separate two-outstanding/MR adapter is not the compute sink and must not be reused blindly.
- Abort is not synonymous with repeatedly committing zero bytes: ipcio zero-byte close and stop have EOD/implicit-close effects. Preserve failure status and prevent publication of unfinished payload or restart with stale reservations. If safe cancellation requires a broader lifecycle/PSRDADA contract change, stop and report that decision instead of masking it.
- Failure policy reuses the existing supervisor contract, not a new recovery protocol: normal successful EOD may support another transfer, but a failed direct transfer is fail-stop. Do not resume on its ring or publish its remaining reservations; the existing owner stops exact owned consumers/processes and performs fingerprinted ring cleanup before any new observation. The current worker already exits on a failed transfer, and `scripts/multiserver/pipeline_runtime.py::_drain` owns bounded drain/force-stop/cleanup. Do not extend automatic recovery or alter these ownership/deadline policies.
- A blocked downstream is backpressure, not loss permission and not by itself a newly invented timeout. Stop/cancellation uses the existing owner's explicit `drain_timeout_seconds` / `stop(timeout_seconds)` contract; standalone integration uses its recorded scoped watchdog. No new packet, reorder or worker timeout is introduced. A direct-mode error must bypass any generic stop/unlock path that would implicitly publish unfinished reservations; resource cleanup belongs to the owner, and lack of cleanup proof remains UNKNOWN/FAIL.
- Host bulk budget direct48+raw16: 3,202,827,264 B (~2.983 GiB), before metadata/output/GPU resources. Private payload window allocation must be absent in direct mode. Registering all 48 compute blocks changes pinned host footprint, not GPU per-slot device capacity.

## Task 1: Portable storage/ownership path with byte-for-byte reference tests

Files: `modules/vdif_unpack/vdif_atfp_engine.cpp`, its existing header and closely related ATFP view/writer files; a small direct-store interface in this module only if required; `tests/vdif_atfp_engine_test.cpp`, `tests/atfp_block_writer_test.cpp` and a focused fake-store test if necessary; CMake registration only as needed.

- [x] Configure a fresh portable build with `BUILD_RDMA_PIPELINE=OFF`, `USE_CUDA=OFF`, `BUILD_TESTING=ON`; run existing engine/writer/config tests and record baseline results before editing product code.
- [x] Write failing tests for direct final-block destinations using a bounded fake store, comparing every output byte and semantic counter to window-copy mode for ordered, reordered, duplicate, invalid, late, missing and partial-tail inputs.
- [x] Add failure tests: N+1/N+2 complete before N, recycled generations, repeated calls/multiple transfers, full window/lagging Station, blocked downstream, reserve/commit failure, abort with many reservations, and copying still in progress when a coordinator would otherwise finalize a range.
- [x] Implement the smallest storage selection seam needed. Reuse current parsing, serial uniqueness decisions, parallel copy barrier, finality/zero-fill logic and ordered publication. Resolve destinations with bounded arithmetic/indexing, not a tree lookup/allocation/lock per packet. Keep the old path intact and default.
- [x] Record selected storage mode, privately allocated payload bytes, payload copy bytes and reservation/publication ownership counters. Do not fabricate zero times or reuse old counter meanings for the new path.
- [x] Rerun affected native tests; verify direct mode has no whole normal output-block memcpy and output matches the reference. A deliberately exceptional fallback must be explicit and byte-accounted, never silently labeled copy-free.

## Task 2: Single-writer PSRDADA adapter and opt-in worker integration

Files: `apps/vdif_unpack_worker/main.cpp`; a focused `src/io/psrdada` adapter/header if needed to avoid embedding untestable lifecycle code; targeted CMake/native integration tests and existing app/module README. Preserve receiver and GPU algorithms.

- [x] Add an explicit worker selector `--payload-storage window-copy|direct-compute-ring` (default window-copy). Record it in runtime statistics and argv. No Observation/header schema churn just to rename the implementation.
- [x] Implement tokenized multi-reserve/FIFO-publish using supported ipcio operations; require an actual 48-block compute ring in direct mode. Keep logical window33 independent of downstream capacity and reject incompatible geometry before normal flow.
- [x] Connect workers to coordinator-owned reservations. Preserve one process/one HDU writer and completion barriers. Address tail planes using the valid per-block group count, not full-block plane stride.
- [x] Extend the real PSRDADA integration checks only after the server owner supplies the required Phase0 facts. Local non-Linux checks can use the fake-store path and CLI/parser tests; do not claim real IPC acceptance from them.
- [x] Ensure normal EOD, interrupted/failed transfer, consumer stall and multiple-open cancellation cannot publish unfinished payload or hang indefinitely. Preserve old mode failure and lifecycle behavior. Tiny real-IPC cases passed on both receivers; see the functional acceptance record for exact limits.
- [x] Document experimental selection and exact memory/ownership constraints. Do not modify accepted baselines, accepted-results, paper or old result artifacts.

## Task 3: Coordinator review and server handoff (not automatic acceptance)

- [x] Deliver incremental changed-file list/diff relative to the frozen inherited base, exact local commands and results, and unresolved risks to the coordinator. Freeze edits for review. Do not mix inherited 54-file changes into the new feature's claims.
- [x] Coordinator reviews byte equivalence, tail stride, duplicate/write exclusion, pressure/finality, old-mode compatibility and abort/EOD. Return corrections to the same implementation task.
- [x] Server owner `GPU服务器代码测试` receives affected modules/paths, frozen identity and commands. Phase0 and tiny live checks verify the scoped PSRDADA behavior; production allocation remains untested. No guessed paths or manual orchestration.
- [x] First server gate: both receivers passed4 gates x3 and39 tiny IPC cases each on c971 source. Final diagnostic/CPU-test update passed2 gates x3 and13 IPC cases each on0297 source; do not conflate the repetition counts. Production baseline remains unchanged.
- [x] Explicit server PASS and final source review recorded. No automatic commit/push/merge or remote performance campaign was performed.

Future policy, not an execution task in this plan: separately agree a matched
unpack performance comparison with both modes at physical compute48 and identical
window/horizon/CPU/NUMA/preparation. Retain actual rates, packet/block/zero-fill/
duplicate counts, copy bytes, waits, service distributions, CPU and cleanup.
Removing one copy alone is not proof of30G capability or doubled throughput.
Final evidence and limits: [functional acceptance](../../control/unpack-direct-compute-window-20261025.md).

## Approved performance follow-up — qths2, no warm-up

User approval on 2026-10-25 supersedes the earlier no-performance-run boundary
for this follow-up only: adapt the formal test runner, then run qths2 unpack-only
at the nominal30G point, preparation1s, duration60s, **warmup0/measured3**.
Use A469/F4/P1, UDP datagram target30.2505Gbps, receiver13, parser CPUs15–18
with coordinator14 and the historical writer-placeholder19, sink20, NUMA1,
WR1024/poll32, source ports45871/55871. Preserve the33-block logical window,
416-group horizon, fixed-rate timeline and180s scheduling lead. Raw16 and
compute48 use the existing production byte geometry. No GPU/output ring,
old-path performance run, low-rate campaign, Git action or historical deletion.

The smallest viable route is extending the existing versioned task8c runner;
do not replace its ownership/cleanup with manual orchestration. Product C++,
Observation schemas and packet/finality algorithms remain unchanged. Explicit
direct selection changes compiled compute capacity to48 before artifact/ID
generation, not by patching resolved JSON afterwards. Keep window-copy as the
unchanged default. Direct readiness expects private payload0, not logical
window0. The final worker result is the authoritative direct closure evidence;
absence of a legacy log line must never trigger an automatic mode fallback.

Direct acceptance requires matching config/geometry/keys/Station IDs/groups,
ok/input-EOD/output-EOD, exact per-Station accepted/highest ordinals, packet/
payload/block/byte closure, zero missing/duplicate/late, no active reservations
or uncertain ownership, and dbnull clean EOD/exit. Retain receiver, sender,
worker result, timing and cleanup evidence in each compact run, including on
failure. Missing old-path-only classification or async-writer queue fields stay
explicitly unavailable/not-applicable; never invent zero observations or claim
full old telemetry parity. A deficit is performance evidence, not a parser error.
Actual data rate comes from measured sender summaries, never a configured rate.

### Task 4: Minimal direct-mode formal runner integration

**Files:** modify `scripts/task8c_rate_point.py` and
`tests/task8c_rate_point_test.py`; coordinator owns this plan, ledger, manifest
and server handoff. Existing dirty changes in these files are inherited and
must be preserved; review the incremental diff against the pre-task snapshot.

**Interfaces:** add an explicit `unpack_payload_storage` request/plan/CLI
selector (`--unpack-payload-storage`, window-copy default, direct-compute-ring
opt-in limited to unpack/dbnull). Consume the existing worker `--payload-storage`
and `--result-json` interface and its schema1 lifecycle result. Preserve old
parser/validator behavior. The same selected argv must appear in execution and
process ledger. Direct collection/validation/compaction is mode-specific.

- [x] Write failing tests for selector/default/scope, compiler48 with unchanged
  logical geometry, ready0/mode validation, executed argv/ledger parity, direct
  result success and missing/invalid result, byte/Station deficit, EOD/ownership
  failure, failure retention and compact evidence. Run them and retain RED.
- [x] Implement only the above test-layer seams. Direct fields are checked from
  existing real worker evidence, not manufactured legacy metrics. Cleanup uses
  the existing exact-owned supervisor/ring path and preserves first failure.
- [x] Run the affected controller suite, profile/catalog compatibility tests
  and whitespace/syntax checks. Deliver GREEN evidence and an incremental diff;
  do not refresh the manifest or perform remote/Git actions as implementer.
- [x] Coordinator independently reviews contracts, negative tests and evidence;
  freeze the test-source identity only after review passes.
- [x] Existing server-testing owner performs canonical no-delete overlay,
  manifest checks and affected controller gates, then a resource-free preflight.
  Verify qths2 endpoint, actual memory/mlock/CPU/NIC/tool/binary prerequisites;
  explicitly build required receiver/compiler/worker/sender targets if absent.
- [x] Execute exactly one authorized suite warmup0/measured3 at60s per run.
  Stop on first failure, retain its evidence, perform scoped cleanup, and report
  all attempted/not-started runs. Preserve all prior suites and unknown resources.

Execution outcome: qths2 measured01 PRODUCT_FAIL/CLEANUP PASS; measured02/03
not started under the specified first-failure rule. No retry or extra rate.
The [acceptance record](../../control/unpack-direct-compute-window-20261025.md#qths2-a46930g-unpack-only-attempt-2026-10-26)
links the immutable compact suite and counter evidence. Completing this execution
task does not mean30G performance acceptance passed.

Review focus: silent old-path fallback; compiled48 versus actual48 mismatch;
private0 versus logical33 confusion; missing/failed worker-result after cleanup;
false PASS from filled-in legacy fields or configured rather than measured rate.

Task4 safety ruling after deterministic investigation: the inherited formal
prepare marks an alive allocator as created after sleep1 without success proof;
the pre-task snapshot reproduces the same foreign-key ownership gap. Direct-only
prepare/cleanup must therefore reuse existing LinuxPlatform/ring_footprint
creator-bound object-ID lifecycle from the accepted small-IPC harness. Use
one-shot exclusive dada_db with paging/SHM_LOCK retained, observed ABI and exit0
before capture; omit persistence(-w), not locking(-l). Failed/partial allocation
stays UNKNOWN and cannot authorize key-based destruction. Retain captured token
and cleanup proof. Do not generalize or silently change the legacy default;
its unrelated deterministic failure stays documented, not fixed by retries.
