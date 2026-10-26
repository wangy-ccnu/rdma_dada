# Variable-payload unpack non-temporal copy implementation plan

> **For agentic workers:** Use superpowers:subagent-driven-development (or executing-plans when implementing inline). Preserve inherited dirty work; no autonomous Git or remote operations by implementation.

**Goal:** Integrate an explicitly selected, variable-payload NT copy backend while keeping memcpy as the unchanged default/reference, then test unpack-only30G on qths2.

**Architecture:** Replace only accepted raw-to-compute payload copying. NT writes cover complete64-byte destination cache lines; non-aligned prefixes/tails use cached memcpy. Every copy worker fences its own NT writes before the existing completion barrier; coordinator reservation/finality/zero-fill/publication is unchanged.

**Tech stack:** C++11, x86-64 SSE2 intrinsics behind platform guards, current CMake/CTest, existing versioned task8c controller and exact-owned ring lifecycle. No new dependency or global ISA/compiler/libc tunable.

**Spec:** The approved design below records the user's explicit2026-10-26 request to integrate the discussed variable-payload approach and test30G. Existing ownership/finality specification: [direct compute window](2026-10-25-unpack-direct-compute-window.md).

**Execution status (2026-10-26): COMPLETE.** Task1 implemented and independently
reviewed; the single closing wave's R1/R2 findings are both addressed. Task2
native six gates x3,24 variable-payload real-IPC cases and the authorized qths2
30G/60s/warmup0/measured3 suite all passed, cleanup confirmed. Detailed result,
tested source identity and immutable compact paths are in the
[existing acceptance record](../../control/unpack-direct-compute-window-20261025.md#variable-payload-nt-integration-follow-up-2026-10-26).
The checklist below preserves the original execution specification; its tasks
are closed by that record. No Git or accepted-results promotion was performed.

## Approved design and choices

- User requires adjustable payload, retained memcpy control, unchanged reorder/missing/single-publisher mechanisms. Runtime payload length comes from existing compiled packet geometry;4096B is not a product requirement or new Observation field.
- Chosen approach: per-module opt-in generic NT with cached edges and an efficient full-line loop. Reject a fixed4096-only product kernel; reject process-global libc threshold changes because those affect unrelated copies. The isolated4096B probe remains diagnostic evidence, not product code to copy wholesale.
- New worker CLI: `--copy-mode memcpy|non-temporal`, default`memcpy`. First NT integration is limited to explicit`--payload-storage direct-compute-ring`; default window-copy stays unchanged.
- New task8c CLI/request/plan property: `--unpack-copy-mode` / `unpack_copy_mode`, same values/default. Non-temporal requires unpack/dbnull plus direct-compute-ring. Do not add this implementation selector to Observation/resolved-plan/header schemas or IDs.
- On non-x86-64, memcpy still builds/works; explicit NT selection fails clearly before worker startup/resource use. Small/unaligned payloads are supported by the documented cached-edge algorithm, not silently reported as wholly streamed. Only complete aligned cache lines inside that payload span may be NT-written; never NT-write a neighbouring payload's partial cache line.
- Existing schema1 worker lifecycle result and ready JSON gain additive `payload_copy`: `requested_mode`, `effective_mode` (selected memcpy/non-temporal policy), unsigned `nt_bytes`, `cached_bytes`, `store_fence_count`. NT is a hybrid policy; small spans can legitimately have zero NT bytes. These counters are available even when timing diagnostics are disabled. `nt_bytes+cached_bytes == storage.payload_copy_bytes`; current aligned4096B experiment must have`nt_bytes==payload_copy_bytes`, `cached_bytes==0`, positive fences.
- Per-worker counts aggregate only behind the existing completion barrier; no shared atomic counter per packet. A worker fences once per copy phase when it issued any NT writes, before signalling completed and before stopping its copy timer. Fence counts are NOT assumed to equal4x emitted blocks: preparation, partial batches and window-pressure barriers differ.
- Keep `memset` missing-zero handling unchanged. No worker partition/locality/huge-page/NUMA change is part of this optimization.
- Historical worker results without `payload_copy` remain replayable as legacy/unavailable telemetry for memcpy, never manufactured counts. New explicit NT execution requires complete matching ready/result/ledger evidence; missing/mismatched counters cannot yield PASS.

## Global constraints

- Branch/worktree: `codex/unpack-direct-compute-window`, `/Users/ywang/.codex/worktrees/unpack-direct-compute-window/rdma_dada`; HEAD`9b75c342828c5a8e89011422354186af3646da23` plus inherited dirty source. One implementation writer; coordinator owns plan/ledger/manifest and server handoff.
- Preserve window-copy default, direct physical48, logical33/858 groups, horizon416 and Station watermark/minimum/finality, dedup, invalid/late/missing rules, tail plane stride, FIFO single coordinator publication and fail-stop/owner cleanup.
- No receiver/sender/GPU algorithms, PSRDADA adapter/lifecycle, Observation schemas, system configuration, old results, catalog or accepted-results changes. No commit/push/merge.
- Never use generic IPC close/stop as a new NT error cleanup or publish unfinished data. Preserve existing source identity snapshots and old failed30G suite.
- Correctness tests must include variable sizes and arbitrary destination alignment; NT stores touch only full64B lines, source may be unaligned, no out-of-bounds loads/stores. Unsupported platform tests are explicit, not a claimed native NT PASS.
- Server owner remains `GPU服务器代码测试` (`019fbb68-ae6f-77f0-bfdd-30bc30bd6c45`); use canonical no-delete incremental mirror and exact source manifest only after local review freeze. Fixed server CMake/CTest3.31.12; no whole GPU campaign.

## Review focus

1. Cached prefix/tail sharing a cache line with an NT range or another packet: NT body must be line-contained; canaries and many alignments/lengths catch overwrites.
2. Missing worker-local fence or fence outside copy timing/barrier; exceptions/drain/abort must not expose pending writes or hang.
3. BeginTransfer reset reverting requested NT to memcpy, or disabled timing losing counters: retain mode/config and reset per-transfer counts correctly.
4. Payload small/not a64B multiple, or tail compute planes: exact bytes and missing/duplicate/late counters must match memcpy, without assuming every byte is NT.
5. Controller treating absent/stale mode evidence as successful NT: explicit new runs require matching ready/final/counter evidence; historical data is not rewritten.

## Task 1: One bounded product + controller integration

**Files:** create`include/rdma_dada/modules/vdif_unpack/payload_copy.h`, `modules/vdif_unpack/payload_copy.cpp`, `tests/unpack_payload_copy_test.cpp`; modify existing engine header/cpp, worker main, CMake, `tests/vdif_atfp_engine_test.cpp`, direct integration script/tests if needed, `scripts/task8c_rate_point.py` and its tests, module/app README. Do not edit coordinator-owned plan/ledger/source manifest.

**Interfaces:** engine exposes a pre-Prepare copy-mode configuration seam and copy statistics; internal helper can use a scoped copy batch with idempotent Finish/destructor fence. Names may follow existing C++ style, but worker/controller CLI and JSON keys above are the fixed external contract. Reuse existing parsed descriptors and original payload address calculation with runtime size, not a second buffer or new writer.

- [ ] Capture the pre-task dirty-file baseline and run the existing focused portable engine/controller tests.
- [ ] Add failing helper/backend tests first: lengths0/1/8/24/63/64/65/72/127/128/4095/4096/4097/8192, source/destination offsets0..63, guard bytes/page boundaries, byte equality, zero-length, explicit unsupported NT, cached+NT byte accounting and idempotent fencing.
- [ ] Implement generic aligned full-line NT body with cached edges and one worker-local finish fence; keep default memcpy semantics. No whole-engine ISA flags, undefined over-read or masked neighbouring writes.
- [ ] Add engine differential tests with variable legal packet payloads, non-aligned fake-store leases, multiple copy workers, full/partial tails, reordering/duplicates/late/missing/window pressure/repeated transfers, and timing on/off. Compare output and semantic counters to memcpy; do not weaken existing tests.
- [ ] Integrate pre-resource CLI validation and additive copy evidence. Verify unsupported mode/scope and stale transfer mode fail clearly; keep existing ownership/failure pathways unchanged.
- [ ] Add controller RED tests for defaults/scope/argv/ready/final/compaction, variable-payload cached edges, byte/fence inconsistencies, old-result compatibility and explicit NT missing/wrong-mode evidence; implement the smallest matching request/collection/validation change.
- [ ] Extend tiny real-IPC test selection so the server can exercise both backends on a few variable-payload/copy-order/EOD cases without a network flow. Keep the default integration matrix available.
- [ ] Run focused portable tests, full portable CTest (report inherited failures by name), controller tests and source checks. Deliver a no-Git incremental diff, RED/GREEN output and platform limitations; freeze for independent spec/quality review.

## Task 2: Coordinator/server acceptance and qths2 network test

- [ ] Independently review the Task1 increment against the captured dirty baseline, especially all five review-focus cases. Resolve important findings before source freeze; do not treat ARM skip as native NT evidence.
- [ ] Freeze the approved source manifest once; retain a pre-task baseline and the diagnostic3-file identities. Verify canonical mirrored identity on HF/qths2/qtp1/qtp2; preserve runtime directories and original results, no broad deletes or extra source-version directories.
- [ ] Server builds fresh qths2 Release affected helper/engine/worker/compiler/receiver targets, reuses/builds validated sender if needed, runs affected registered native/helper/engine/controller gates x3 plus selected tiny real-IPC cases. Confirm new binary modes and copied-byte contracts; no unrelated CUDA tests or independent receive/unpack baseline rerun.
- [ ] Resource-free preflight with the exact production parameters below. Stop on incorrect placement, mode, identity, ring geometry or unsafe cleanup; fix controller issues locally with new frozen identity rather than manual orchestration.
- [ ] Run exactly one NT unpack-only30G suite: qths2, A469/F4/P1, per-F1MHz, UDP target30.2505Gbps, duration60s, preparation1s, warmup0/measured3; receiver13/coordinator14/workers15–18/placeholder19/sink20, NUMA1, poll32/WR1024, ports45871/55871, raw16x50,336,832B, compute48x49,946,624B, logical33/horizon416, start lead180s, missing-per-second and timing enabled. Reuse existing bootstrap duration59.99616s integer-group fixture; do not hand-patch headers. No GPU/output ring, low-rate network stage or old-path campaign.
- [ ] Stop at the first formal failure and retain counters/debug/mode evidence; do not retry or alter a failed result to PASS. Success requires sender/receiver/per-Station/unpack count closure, zero formal missing/duplicate/late, exact copied bytes, current aligned4096B NT accounting, ordered blocks/EOD and exact-owned cleanup. Summarize actual measured sender rate, not planned rate.
- [ ] Preserve local/HF authoritative compact artifacts and update the existing feature acceptance record/ledger with actual status and remaining limits. No result promotion or Git operation without user approval.
