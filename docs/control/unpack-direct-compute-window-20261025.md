# Unpack direct-compute window: functional acceptance

Functional baseline:2026-10-25. Branch:`codex/unpack-direct-compute-window`.
Status:two-host CPU/PSRDADA functional gate and affected diagnostic closeout PASS.
Subsequent qths2 A46930G attempt failed packet closure (2026-10-26); see below.
This is an experimental opt-in path, not a30G/GPU performance acceptance.
No commit/push/merge was performed automatically.

## Implemented boundary

`--payload-storage window-copy|direct-compute-ring` keeps `window-copy` as the
default and two-copy reference. Direct mode requires both configured and actual
compute-ring count48. One unpack process owns the writer; workers parse and copy
accepted packets into disjoint regions of unpublished final compute blocks.
Only the coordinator reserves and publishes FIFO, checking logical sequence,
physical token and generation. Copy completion precedes zero-fill/publication/
reuse. Compact tails use valid-group antenna-plane strides.

Logical window33/858groups, horizon416, minimum Station watermark and existing
duplicate/late/invalid/missing decisions are unchanged. Direct mode has no private
payload window or normal window-to-compute block copy. The raw-to-compute payload
copy still exists and is accounted; this is not a claim of zero copies overall.
Failed ownership remains uncertain and fail-stop; the existing owner removes only
proven process/IPC resources. Generic stop/close is not a discard operation.

The approved production budget is raw16 x50,336,832B plus compute48 x49,946,624B
=3,202,827,264B before metadata/output/GPU resources. This budget was calculated,
not allocated/locked or CUDA-registered by these tests.

## Evidence stages (do not conflate repetitions)

| Stage | Source manifest SHA256 | Per receiver | Result |
|---|---|---|---|
| Core functional | `c971af5317348a560626ac97e392a9e8120a0724f61d0a8a24a92719471921f8` |4 registered gates x3;13 IPC cases x3=39|PASS;39 cleanups CONFIRMED|
| Final affected closeout | `0297d2bb6deb65ac2b16e2bfcfef04359f84c390acbe1073b4a33fdd0dcb202c` |2 changed gates x3;13 IPC cases x1|PASS;13 cleanups CONFIRMED|

Both stages ran on qths1 and qths2 using fixed CMake/CTest3.31.12, GCC9.4,
Python3.8 and installed PSRDADA1.3.0. Project CUDA was OFF; installed PSRDADA's
own runtime dependencies are not evidence that a GPU workload ran. Initial fresh
build and subsequent affected rebuild use
`/home/user/wy/build-unpack-direct-compute-window-20261025`.

Final tested worker SHA256:
`94e6482ea68a8f076a440b4308668c6871cceab001662bb5dc5b75a215d7d6d8`.
Its tested source `apps/vdif_unpack_worker/main.cpp` SHA256:
`0f1401a853f8e3c129cff97e6a18206e19fecf11508c8860b968dedb55a20ae3`.
Status-document updates after the closeout do not imply another code test; the
tested code identity remains the frozen0297 source above.

### Actual workload and assertions

Tiny geometry:A2/F2/P1,40B Project VDIF record,26groups/block; raw16 x2080B,
compute48 x416B; logical window858groups and horizon416. Both modes used the
same observed CPUs0,1,2,3 and two parser/copy workers. Native multiworker tests
also observed CPUs0..4 to retain three workers; no silent single-worker fallback.

The reference has full/partial/missing/two-transfer cases; direct adds separate
configured/actual-count rejection, pending cancellation, malformed raw tail and
consumer stall. Each core case repeats3 times. Full/partial/missing outputs are
byte-compared against independent ATFP expectations. Full has104 accepted
records/52groups/832B output; partial54/27groups/432B. The deliberate missing-group
fixture has52 accepted records, missing2 Station packets and16 zero-filled bytes;
it is not a normal loss-free performance run. Direct private payload allocation
is0, while accepted-payload copy bytes remain nonzero.

Cancellation keeps published0; malformed tail retains two pending/uncertain
reservations with published0; a stalled consumer keeps published48 after stop.
Repeated transfer validates two separate outputs before stopping the persistent
worker. Expected rejection/cancellation/stop exits are nonzero: case PASS does
not mean every process exited0. All case cleanups are independently CONFIRMED;
postchecks retain only the original unrelated gdm segments and no semaphores or
task processes.

The final closeout verifies real `missing-per-second` lines in both modes:
VDIF second1000, missing0 for full/partial, missing2 for the intentional gap,
and one row per completed continuous transfer. It is13 cases perhost, **not**
another39-case/3-repeat campaign.

## Authoritative artifacts

Local machine-readable core report:
`/Users/ywang/WorkFile/code/rdma_dada/.staging/direct-compute-task3-acceptance-20261025.json`,
SHA256 `b58e7996b1ff454fc6c9c2f405c598f27c6334d628577d2222d9a7b2e81df499`.
Final closeout report:
`/Users/ywang/WorkFile/code/rdma_dada/.staging/direct-compute-final-closeout-20261025.json`,
SHA256 `bb91c68f90d38363fb259f37f76e663d390b80a489dc205be67e90b176e951c8`.

Remote suite JSONs, all retained:

- qths1 core:`/home/user/wy/task5-unpack-direct-compute-window-results-20261025/qths1/direct-ipc-9150a01cecb7e859/suite.json` (SHA256 `6049f16a0a4006218b9876113617c351d827c10179d00b499dfb99605c801be9`).
- qths2 core:`/home/user/wy/task5-unpack-direct-compute-window-results-20261025/qths2/direct-ipc-25b9cda4f8260854/suite.json` (SHA256 `e5930b07c1e33c8a758748edd60cab5d5b0366cd32227e8d9d2af26c5f9d8fbf`).
- qths1 closeout:`/home/user/wy/task5-unpack-direct-compute-window-results-20261025/qths1/final-diagnostic-closeout/direct-ipc-fe103cc800f9cee4/suite.json` (SHA256 `1d6763d42d09d4e0d62ca0115ef87ef971a11b51c856c20c7b9acc6ba50d2b0e`).
- qths2 closeout:`/home/user/wy/task5-unpack-direct-compute-window-results-20261025/qths2/final-diagnostic-closeout/direct-ipc-b4f000ffdfd8d618/suite.json` (SHA256 `2d61e40ec0f66fb8fbe7791c4c199f015551bd5b1ae7f0c0890787e8044d3080`).

These are functional suites, not catalog/accepted-results promotions. Coordinator
verified report hashes, source anchors, repetitions, counts, exact diagnostic rows
and cleanup consistency; it did not independently replay all remote materialized
bytes. Raw evidence/log hashes remain available in the reports/suites.

## Boundaries and recorded decisions

- The shared pressure-copy completion barrier was corrected in both modes after
  a failing byte regression. The reference still has two copies; pressure-path
  scheduling/timing is not asserted identical to old code.
- The inherited full-project64/65 missing-history failure and parallel-only
  READY_TIMEOUT fixture history were retained, not repaired or called global PASS.
- Functional IPC requires4 allowed CPUs; native three-worker cases require5.
  Resource insufficiency is explicit ENV_BLOCKED, not reduced coverage. Older
  inherited native CPU maps were not generalized.
- Server synchronization uses a non-destructive overlay after a deletion-enabled
  mirror was rejected. Historical remote-only files remain; only current explicit
  build/test inputs are identity-verified, not whole-directory equality.
- The final diagnostic-only change received targeted gates and one existing IPC
  matrix perhost, supplementing the core's three-repeat proof rather than repeating
  an unrelated receiver/GPU/30G baseline.

The tiny functional stages did not test production allocation or RDMA throughput.
The subsequent experiment below exercised actual production allocation and
ingress, but did not pass performance acceptance. Still untested: independently
sampled NUMA page residency,48-block CUDA registration/GPU-held-buffer behavior,
and a stable A46930G direct-path result. Live tiny IPC covers tail1; portable byte
goldens cover tails1..26. Actual
library fault injection beyond authored lifecycle cases is not claimed. Direct
classification telemetry remains a subset of the old log surface; per-second
diagnostics now work, but complete telemetry parity is not claimed. Formal matched
comparison still requires a matched experiment, not inference from one run.

## qths2 A46930G unpack-only attempt (2026-10-26)

User requested preparation1s, **warmup0/measured3 of60s**, direct-compute-ring48,
raw16, logical33/horizon416; CPU13 receiver,14 coordinator,15–18 parsers,
19 unused old-writer placeholder,20 dbnull, NUMA1,WR1024/poll32,
source ports45871/55871. No GPU/output ring or old-path campaign was run.
The minimal formal-runner integration and safe direct-only IPC ownership path
passed independent review and local18-case validation. Registered controller
CTest passed186 tests x3 on qths2. Resource-free preflight passed.

Source manifest:`ae4c44500c4ffeea44c0142f3592b0bc10b1573e67539b561e03226813699a58`
(301/301 on HF,qths2,qtpulsar1,qtpulsar2). Native worker remains94e648…;
only the missing receiver target was built. Direct allocation uses the existing
creator-bound token/object-ID lifecycle: one-shot-p/-l, no-w, native ABI proof,
actual child EXITED evidence before removal. Legacy default cleanup was not
silently changed; its diagnosed ownership defect remains outside this acceptance.

Outcome: **measured-01 PRODUCT_FAIL / CLEANUP PASS** at COLLECTING,
`validate pipeline-statistics`. Measured02/03 were not started; no retry.

| Observed field | measured-01 |
|---|---:|
| Sender measured aggregate data rate |30.248563939Gbps|
| Sender records including preparation |55,873,377|
| Receiver accepted=published |51,898,187|
| Formal unpack expected/accepted |54,957,420 /50,982,230|
| Missing Station packets |3,975,190 (7.2332% of formal expected)|
| Duplicate / late |0 /0|
| Raw-block service P50 /P95 |13.420 /14.300ms|
| Planned block interval |13.312ms|
| Private payload bytes |0|
| Accepted payload-copy bytes |208,823,214,080|
| Emitted blocks /bytes |4,507 /225,105,592,320|
| Reservation HWM /final active |20 /0|

Both senders had scheduled=sent and zero failures. The same3,975,190-record
deficit is visible before receiver publication; NIC rx_discards_phy and
rx_prio0_discards deltas are3,975,193. These are receive-side loss observations,
not proof that unpack, DIMM population or any single component caused the loss.
The steady-state root cause remains UNKNOWN. Receiver wrong-length/CQ/repost
errors were zero. Secondary CQ/PD teardown diagnostics are retained, not erased
or identified as the loss cause.

All469 Stations were observed. Worker exited0 with input/output EOD and
ok=true; missing positions were zero-filled (16,282,378,240B). Consequently,
full emitted bytes do **not** establish loss-free throughput. Reservation and
adapter active counts end at0; ownership_uncertain=false. dbnull exited0.
Creator tokens, child stop proof and object-ID removal are CONFIRMED;
00d4/00d2 and capability were cleaned, with no task residue. This establishes
the exercised ownership/lifecycle boundary, not a passing30G performance point.
Unavailable legacy classification/async-writer metrics are not fabricated.

Authoritative suite on **HF** (receiver qths2):
`/home/user/wy/task5-unpack-direct-compute-window-results-20261025/qths2/performance/unpack-30.2505Gbps-60s-20261026T003720Z`.
MANIFEST.sha256 file SHA:
`76a253e21e86cfa947a714b96da4fbf137f30ecd366f0477e531819776f47c20`.
Local byte-identical compact suite:
`/Users/ywang/WorkFile/code/rdma_dada/.staging/unpack-30.2505Gbps-60s-20261026T003720Z`.
Derived machine report:
`/Users/ywang/WorkFile/code/rdma_dada/.staging/direct-compute-task4-performance-20261026.json`,
SHA`1bb5d66b4a98cc2383cb9c5e42b048db77bab309211db5fc2ce113b14b8caae3`.
Coordinator independently verified9 manifest entries,19 embedded original
result/ownership artifact hashes, summary repetitions, counters, EOD and cleanup
proofs. Original failed summary retains actual_aggregate_gbps=null; the measured
rate above is the independently summed sender result, not a repaired summary.
No accepted-results promotion or modification of previous suites was performed.

## qths2 non-temporal copy mechanism diagnostic (2026-10-26)

This is a short isolated memory-kernel comparison, **not** a new unpack/RDMA/Full
acceptance or a product-path change. It models the existing4096B accepted-payload
copy with raw16/compute48, A469/26 groups, coordinator14/workers15–18 and NUMA1.
The same prefaulted anonymous mappings and four-worker completion barrier are
used for both libc memcpy and explicit SSE2 non-temporal stores; each NT worker
executes sfence before reporting completion. Parse, dedup/missing rules, real
ring ownership and consumers are not exercised. Product sources and the frozen
source manifest above remain unchanged.

An initial2s memcpy run passed byte correctness but failed the existing PMU
window-validity check: initial enable request-to-ACK uncertainty was about0.18s.
Its FAIL result is retained. The same code then ran a separate5s comparison;
no thresholds or original results were changed. Three repetitions per mode
passed byte/worker/fence closure, PMU coverage/window checks and cleanup.
The coordinator independently rehashed/reparsed12 raw PMU artifacts and6 native
JSONL files; counter running coverage was100%. Initialization and full output
byte verification are outside both measurement windows.

| Three-run arithmetic mean | libc memcpy | Non-temporal |
|---|---:|---:|
| Effective payload copy rate (decimal GB/s) |5.9344|7.8114|
| Complete copy-kernel block time (ms) |8.4164|6.3941|
| Socket1 DRAM read bytes /payload byte |2.0007|1.0708|
| Socket1 DRAM write bytes /payload byte |1.0012|1.0369|
| Worker L2 RFO requests /payload byte |0.0116738|0.0000117232|

NT reduced normalized socket1 DRAM read+write by29.79% and worker RFO requests
by99.90%, while effective copy rate increased31.63%. This confirms avoidable
store-related traffic in the controlled4096B kernel. It does **not** establish
that this traffic alone caused the earlier live packet loss, or predict the
same speedup for complete unpack service. IMC is socket-wide including
background; RFO is a request count, not a DRAM-byte counter. Source is synthetic,
group-major and all accepted; its cache/arrival behavior is not a captured raw
ring replay. No product NT mode or fresh30G test has been implemented/run.

Native probe source SHA`ccd1b8d…63b609`, binary SHA`90e04396…f91e4`;
driver SHA`70784c93…10e1d`; libc2.31 SHA`53b90955…e902`, resolved GLIBC_2.14
implementation offset`0x18b910`. Bounded disassembly plus the runtime
NT threshold1,023,936B show that4096B takes the ordinary AVX vector-store
path, not REP MOVSB or NT. Raw evidence and final HF/qths2 no-process/no-FIFO
cleanup proof are retained under the local diagnostic's`server-results/evidence`.
Authoritative remote diagnostic root:
`/home/user/wy/task5-unpack-nt-copy-confirmation-20261026` (HF and qths2);
valid results are in`results-5s`, initial rejected window in`results`.
Local valid results:
`/Users/ywang/.codex/worktrees/unpack-direct-compute-window/rdma_dada/.staging/nt-copy-confirmation-20261026/server-results/qths2-5s`.
Derived identities, arithmetic means, validation and limitations:
`.staging/nt-copy-confirmation-20261026/adjudication.json` in this worktree.
The valid summary SHA is
`20ff9bb3651b2cddecbf50fea77c352702e503a6016d295e45a3c793e3f14e29`.
No catalog/accepted-results promotion or Git operation was performed.

## Variable-payload NT integration follow-up (2026-10-26)

User authorized integration and an unpack-only nominal30G test on qths2.
Product copying now has an explicit`memcpy`/`non-temporal` selector, with
`memcpy` retained as default/reference. The NT policy uses the runtime payload
size: complete64-byte destination-aligned lines use streaming stores; cached
prefixes/tails never extend into a neighbouring payload. Each worker fences
its NT writes before the existing completion barrier. Reorder horizon,
dedup/missing rules, logical33/physical48 ownership, zero-fill, compact tails
and coordinator-only ordered publication are unchanged. No GPU, sender,
receiver or header contract changes are included.

Ready/final/compact artifacts carry requested/effective mode and actual
NT/cached-byte/fence counts. Historical results remain immutable and absent
old telemetry is not manufactured. Current aligned4096B performance geometry
must prove all accepted copy bytes used NT, no cached bytes, positive fences;
variable-payload correctness tests also exercise cached edges.

Portable focused7/7 and controller192 tests pass. ARM64 cannot execute the
x86 NT backend; explicit NT is rejected and native NT acceptance is pending.
The whole portable run still has the separately reported inherited missing
campaign-evidence and local loopback-permission failures (66/68); no unrelated
repair or whole-suite PASS is claimed. Independent review found no Critical
or Important defects; scoped closing-wave review addressed both notes with
SPEC/QUALITY PASS and no new findings.

Server acceptance completed: CMake/CTest3.31.12, GCC9.4/PSRDADA on qths2;
fresh Release build`/home/user/wy/build-unpack-nt-copy-20261026`, CUDA OFF.
Six exact registered native tests each repeated3 passed (controller192x3).
Actual x86 NT and pressure-prefix fence-before-publish coverage ran without
the unsupported-platform skip. Tiny IPC24/24 passed, all cleanup CONFIRMED:
window-copy/memcpy and direct-compute-ring/memcpy/non-temporal, payload4096/4104,
full/partial/reordered/missing. Original mode/byte/fence contracts were checked;
4104B had positive cached edges, not a hardcoded4096-only kernel.

Resource-free preflight passed, followed by one nominal30G qths2 unpack/dbnull
suite: UDP target30.2505Gbps, prep1s, duration60s, **warmup0/measured3**.
All original CPU/NUMA/ring/WR/poll/ports and180s common-start lead were retained;
physical48/logical33/horizon416 and all finality rules were unchanged. No GPU,
output ring, lower-rate network gate, extra baseline or retry was run.

| Measured result | 01 | 02 | 03 |
|---|---:|---:|---:|
| Test / cleanup |PASS /PASS|PASS /PASS|PASS /PASS|
| Actual sender aggregate data rate (Gbps) |30.248563933|30.248563933|30.248563939|
| Receiver accepted=published, including preparation |55,873,377|55,873,377|55,873,377|
| Formal unpack accepted=expected |54,957,420|54,957,420|54,957,420|
| Missing /late /duplicate |0 /0 /0|0 /0 /0|0 /0 /0|
| Raw-block service P50 /P95 (ms) |10.65 /10.96|10.71 /10.97|10.70 /10.97|
| Parallel copy-phase mean (ms) |8.6801|8.6676|8.6516|
| Reservation HWM |3|3|4|
| Worker-local store fences |18,034|18,035|18,035|

Every Station accepted117,180 formal records. NT bytes were225,105,592,320 per
run, equal to accepted payload bytes; cached bytes0, private payload0. Emitted
4,507 blocks/225,105,592,320B, EOD and dbnull closure passed; all child processes
exited0, active reservations ended0 and ownership_uncertain=false. Exact-owned
00d2/00d4 cleanup passed. Receiver wrong-length/CQ/repost errors and physical
rx_discards_phy/rx_prio0_discards/CRC errors were0. Kernel sysfs rx_dropped
delta106/run is retained separately: it is not the same measurement as the
closed raw-verbs test-flow counters, and its unique origin is not established.
Do not summarize this as every interface drop counter being zero.

P95 service10.96–10.97ms is below the13.312ms planned block interval. The
previous same-host memcpy attempt above remains a failed comparison point
(P50/P9513.42/14.30ms, formal deficit3,975,190); it was not rerun or edited.
This establishes the requested NT30G configuration for three60s runs, not a
maximum-rate boundary, GPU acceptance or live PMU traffic-reduction measurement.

Frozen tested source manifest selfSHA:
`df7c87603a0adc244a886fc8dc2af252f1efeccc814e75579f362d5a49d4ee7f`
(305/305 on HF/qths2/qtpulsar1/qtpulsar2). Its immutable local copy is
`.staging/nt-product-development-20261026/tested-source-manifest.sha256`;
this post-test documentation update does not change the tested source identity.
Authoritative HF suite:
`/home/user/wy/task5-unpack-nt-copy-results-20261026/qths2/performance/unpack-30.2505Gbps-60s-20261026T103504Z`.
Local compact suite, in this feature worktree:
`.staging/nt-product-development-20261026/server-results/unpack-30.2505Gbps-60s-20261026T103504Z`.
Suite MANIFEST file SHA:
`53062da3929e725f6534c78e91ba24afce04bee1b862d9c3bfbe6a85dfa3db5b`;
summary SHA`6237e9323f7d85def493904c71940a1cad09c7e6f2a6e3bf44656a3f285fbcfe`.
Coordinator verification`coordinator-verification.json` and reproducible
`verify_compact.py` sit under`.staging/nt-product-development-20261026/`.
It independently passed10 manifest entries,75 embedded original SHA/content
checks, three-run sender/receiver/per-Station/NT/EOD/cleanup closure, native
gate-log hashes and24 IPC mode/byte/fence contracts. Original data-output
bytes were verified on the server; the coordinator did not replay the real
IPC output locally. No catalog/accepted-results promotion or Git operation
was performed during server acceptance.

Server total machine report:
`.staging/nt-product-development-20261026/server-results/acceptance.json`, SHA
`a5063d868b2c638f2c8fac5c01215122ba16162564cde45aee75e60c5b8b8cb4`.
Worker binary SHA`bdbbf9879b93a834401bd986ef8eb6f8d37adfc79045e0f7178ffce73b7e4fd1`;
receiver SHA`3f335a3c7406ea4b71c487ee3ad5b460414ea8b20a13eb0a6c1e4c4ab0f9f40f`
is unchanged from the prior comparison. Final four-host read-only checks found
no task processes; qths2 retains only original gdm IPC and no temporary
capability. Existing unrelated IPC was not touched. Receiver CQ/PD teardown
warnings and nine optional/legacy artifact-SCP diagnostics per run remain in
the original evidence; children exited0, primary cleanup.errors=[] and owned
resource removal was confirmed. They were not erased or counted as new loss.

## User-authorized Git integration (2026-10-26)

Integration target is`codex/multi-server-observation`, not
`codex/pipeline-architecture`. The four layers are required unpack timing/
cleanup prerequisites, direct48 storage/IPC, opt-in variable-payload NT, then
acceptance documentation and identities. Independent processed-output/campaign
work and historical-cleanup changes remain uncommitted and preserved; the
missing-history campaign is not part of these scoped commits. The feature
worktree and ignored original evidence are retained; no automatic push.

Versioned concise machine record:
`docs/control/evidence/unpack-nt-acceptance-20261026.json`.
Byte-identical tested manifest:
`docs/control/manifests/unpack-nt-tested-source-20261026.sha256`.
These preserve the tested df7c8760 identity separately from the active manifest
of the clean commit snapshot. The machine record links code commits, actual
remote suite, original hashes, parameters, counters and limitations; it does
not rewrite the original suite or claim that unrelated WIP was retested.
