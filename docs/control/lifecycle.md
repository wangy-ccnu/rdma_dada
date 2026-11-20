# Observation control lifecycle

The controller coordinates durable observation intent through an injected host
adapter. The SSH adapter and detached host supervisor connect it to the pipeline.
Current acceptance boundaries are in [project status](../PROJECT_STATUS.md);
commands and server gates are in [tests](../../tests/README.md). These interfaces
do not yet provide periodic data-rate or sample-progress telemetry.

## Public interface

```python
ObservationController(db_path, host_adapter, *, utc_now, monotonic_ns,
                      heartbeat_timeout_ns, drain_timeout_ns)
controller.register_run(run_id, bundle, global_document)
controller.execute(request)
controller.status(run_id)
controller.reconcile(run_id)
controller.close()
```

`utc_now()` returns a timezone-aware UTC `datetime`; `monotonic_ns()` returns a
nonnegative built-in integer that cannot move backwards within the process.
Both timeouts are explicit positive integers, excluding booleans. UTC admits
start at or before the configured UTC, never after it; it is not progress or
completion evidence. One serialized controller owns dispatch on SQLite's owning
thread. Stop may arrive at adapter/clock boundaries through this API; durable
intent is reloaded before the next dispatch. Concurrent command workers,
multi-controller HA and distributed exactly-once execution are not supported.

`register_run` validates the bundle/global document, canonical SHA256 identities,
participant assignments and local observation hashes. Identical registration is
idempotent; changed bindings, duplicate instance keys and boolean GPU IDs fail.
Initial registration is NEW, not runtime READY. Registration neither reads bundle
paths nor runs the compiler: installed bytes and fresh host readiness are checked
by the host adapter.

`execute` accepts `config/multiserver-command-v1.schema.json`, for example:

```json
{"schema_version":1,"request_id":"prepare-1","run_id":"run-a","operation":"prepare"}
```

Operations are `prepare`, `start`, `stop`; stop requires `mode: graceful|force`.
Extra fields, caller-selected commands/targets, empty or surrogate-containing
identifiers and boolean schema versions fail. Request IDs are run-scoped:
identical retries return the same operation ID/current outcome without dispatch;
different content under that ID fails. A new ID cannot replay prepare/start.
The response contains `operation_id`, `request_id`, `outcome` and `status`.
APPLIED acknowledges recorded effect, not normal completion; other outcomes are
UNKNOWN, REJECTED and CANCELLED. Stop on a confirmed finished run is a no-op that
preserves its result; stop before preparation suppresses later launch and records
interruption without a host call.

`status` only reads the snapshot and recomputes local freshness: no dispatch,
database write, report-age refresh or deadline advance. `reconcile` queries every
participant and can advance authorized stop, startup rollback or failed-instance
cleanup, never prepare/start. Repeatable `close` closes SQLite only; healthy
pipelines survive the controller's lifetime.

`ControllerError` is a `ValueError` with stable `code` and context. Store errors
retain their typed exceptions. Transport `TimeoutError`/`ConnectionError`/`OSError`
leaves action outcome UNKNOWN. Other adapter errors propagate with durable
uncertainty intact: reconcile instead of retrying launch.

## Persistence and host contract

```python
store = RunStore(path)
store.create(run_id, snapshot)
store.load(run_id)
store.save(run_id, expected_revision, snapshot)
store.close()
host_adapter.send((server_id, gpu_id), command) -> dict
```

Store operations return independent `{run_id, revision, snapshot}` data, starting
at revision 1 and incrementing on save. Snapshots are finite JSON objects with
Unicode scalar strings: duplicate decoded keys, cycles, coerced keys and unsupported
types fail. Revisions are positive integers, not booleans; transactions preserve
prior state on failure. Empty/corrupt/unknown-version existing databases are never
reset. Typed errors are `StoreValidationError`, `RunExistsError`, `RunNotFoundError`,
`RevisionConflictError`, `StoreClosedError`, `StoreDatabaseError`,
`UnsupportedStoreVersionError` and `StoreCorruptionError`. Revisions reject stale
writes; they do not provide HA locking.

Commands bind `run_id`, `bundle_id`, `server_id`, integer `gpu_id`,
`observation_sha256`, `expected_generation`, `action_id` and `operation`.
Start carries the original `utc_start`/`duration_seconds`; stop adds `mode`.
Status/stop include participant-scoped `pending_action_ids`; status query IDs are
fresh and have no process side effects. Before mutation the controller persists
request/action intent, UNKNOWN outcome and possible resource ownership. It reloads
stop intent, readiness and UTC before start, and merges responses into a newly
loaded record so a concurrent boundary stop is not lost.

Hosts must deduplicate mutating action IDs and bind cleanup to the exact run,
bundle, observation and generation. Before generation is known, recorded action/run
ownership is required; unrelated resources must never be adopted or stopped.
Every report has exactly these fields:

| Fields | Contract |
| --- | --- |
| `run_id`, `bundle_id`, `server_id`, `gpu_id`, `observation_sha256`, `action_id` | Match the command binding; GPU ID is an integer, not bool |
| `outcome` | APPLIED, REJECTED, UNKNOWN or authoritative NOT_APPLIED |
| `state` | NEW, PREPARING, READY, STARTING, RUNNING, DRAINING, COMPLETED, INTERRUPTED or FAILED |
| `generation` | Nonempty Unicode scalar string; null only for NEW/FAILED/INTERRUPTED with no established generation |
| `sequence` | Positive built-in integer, increasing for fresh observations |
| `cleanup` | PENDING, CONFIRMED or UNKNOWN, independently of lifecycle |
| `evidence` | Exactly boolean `target_data_complete`, `output_published`, `eod_complete` |
| `error` | Null or nonempty Unicode scalar string |
| `action_outcomes` | Outcomes only for requested pending IDs of this participant |

The first matching prepare report can establish generation without resolving an
UNKNOWN action. An authoritative pending APPLIED prepare may also establish it;
later generation changes require explicit resolution, never automatic adoption.
Older sequences supply no facts. Same-sequence identical observations do not
renew freshness; contradictory ones fail. Action/query envelopes are excluded
from that comparison, allowing pending-action resolution without fresh lifecycle
evidence. Terminal states cannot regress. STARTING/RUNNING/COMPLETED require an
authorized dispatched start. Active/completed state combined with rejected or
NOT_APPLIED start is a protocol conflict, not permission to roll back healthy peers.
NOT_APPLIED prepare/start causes startup rollback unless human stop cancelled it.
UNKNOWN/NOT_APPLIED cleanup may retry the same action ID; prepare/start never does.

Only snapshots/revisions persist. Reopening makes liveness stale until increasing,
matching reports arrive; cached reports do not become fresh. Monotonic timestamps
are never persisted/subtracted across processes. Interrupted graceful drain gets a
new bounded window at first cleanup reconciliation; repeated crashes can extend
it. Explicit force stays force, and no prepare/start is replayed after restart.

## State and failure policy

All participants need fresh READY before first start. Remaining unarmed peers must
stay fresh READY; acknowledged peers may be STARTING/RUNNING. STARTING proves
arming, not simultaneous processing. Partial arming stays STARTING. Lost replies
suppress unsent starts; inspect/reconcile and human stop are the recovery path,
not automatic resume-start.

Prepare/start rejection rolls back every possibly-owned resource; unreachable
cleanup stays unknown and unfinished. Once running is observed, a runtime-local
failure cleans only that participant while healthy peers continue. Its assignment
and error remain visible. An unexpected INTERRUPTED report is a local failure,
even if already clean. Communication loss alone neither stops healthy processing
nor fabricates failure; failed and unknown lists stay separate.

Human stop first persists observation-wide intent and blocks later starts.
Graceful stop drains all possibly-active participants; after the explicit drain
timeout only still-owned unclean participants receive force. Later graceful
requests cannot downgrade force. Clean terminal participants receive no further
stop; elapsed time never proves cleanup.

Normal PASS requires COMPLETED, target-data processing, ordered output publication,
EOD and confirmed cleanup. Wall time/acknowledgement are insufficient. Manual stop
ends INTERRUPTED even after clean drain, retaining earlier failures; missing normal
target-data proof does not block a confirmed clean interruption. Startup rollback
ends FAILED. Failed shards with healthy completed peers yield PARTIAL_FAILED;
all failed/unexpectedly interrupted participants yield FAILED. Undispatched NEW
participants need no cleanup and remain visibly NEW.

Run phases are NEW, PREPARING, READY, STARTING, RUNNING, DRAINING, FINISHED; health
is OK, DEGRADED or UNKNOWN. Result stays null until terminal/cleanup facts resolve
it to PASS, PARTIAL_FAILED, FAILED or INTERRUPTED. Historical result is separate
from present freshness. Status includes revision/bindings, per-instance generation,
state, report age, errors/ownership/cleanup, failed/unknown participants and missing
frequency assignments. Unknown sample-gap endpoints remain null.

## SSH command transport

```python
SSHHostAdapter(endpoints, *, ssh_path, timeout_seconds)
adapter.send((server_id, gpu_id), command) -> dict
```

Trusted endpoints require `ssh_host`, absolute `python_path`, `host_entrypoint`,
`known_hosts_file`, optionally `deployment_path`. Host syntax is hostname/SSH alias
with optional `user@`, not arbitrary options or colon-containing IP literals.
Paths reject controls; known-hosts paths additionally reject quotes, backslashes,
percent and dollar expansion. `ssh_path` is an absolute local executable;
timeout is explicit finite numeric `(0,3600]`, not bool. Construction copies
endpoints; requests cannot override them. Target tuple/command identity and strict
finite JSON are checked before launch; wire requests are compact sorted UTF-8 JSON
plus newline, at most 1 MiB.

One direct control-host SSH uses local argv/`shell=False`, quoted fixed remote
Python/entrypoint/deployment argv, and payload only on stdin. It enforces BatchMode,
StrictHostKeyChecking, explicit known-hosts, one connection attempt and bounded
ConnectTimeout. Run it on HF for HF→peer topology; no nested SSH or key enrollment.
One monotonic deadline covers encoding through response decoding, with boundary
checks around non-preemptible work. Separate stdout/stderr limits are 1 MiB each;
stderr is discarded. Responses must be one strict UTF-8 JSON object, without
duplicate keys, nonfinite values, surrogates, banners or trailing data. The
controller validates report identity/state/generation.

Timeout raises `TimeoutError`; launch/connection/early stdin close/nonzero exit
raises `OSError`; overflow/protocol failure raises `ValueError`. No implicit retry
occurs. Pipes close and the local child is reaped/killed as needed; this does not
prove remote cancellation or cleanup. Errors omit payload/paths/stderr. Transport
alone proves neither host deduplication nor disconnect survival.

## Host supervision and pipeline adapter

```text
python3 -B scripts/multiserver_host.py --deployment /absolute/private/host.json
```

The CLI reads one bounded strict JSON command and returns one report. Trusted,
private canonical deployment files bind installed bundle/run/server/GPU/observation
identity, physical GPU UUID, CPU/core allocation, IPC family, flow and run directory.
The fixed `runtime.kind="pipeline"` requires SHA-bound absolute compiler, numactl,
dada_db, dada_dbnull, receiver, unpack, GPU worker/probe binaries, explicit environment
and deadlines, and observed PSRDADA exclusive-create/max-readers/header-buffer
facts. No arbitrary plugin or CUDA ordinal remapping is supported. `leaf` asserts
an independently reviewed no-fork executable; new binary identities need review.

A durable mailbox and detached supervisor retain child handles across SSH exits.
The host-local SQLite journal records claims/action intent before effects.
PID/start ticks/boot ID/UID plus retained child ownership gate signalling: no
name-based, process-group or recovered-nonchild kills. Unknown actions are reconciled,
not replayed. A dead supervisor remains UNKNOWN, never auto-replaced. Deployment
binding is immutable; a batch shares one journal with all run bindings. Reuse of
resources requires exact claim release, not independent roots per repetition.

After the batch, the same CLI's `--retire` (no stdin) refuses active/unclean/unknown
claims or queued commands. Successful `RETIRED`/`cleanup=CONFIRMED` closes the
supervisor/daemon lock without signalling workers; REFUSED/UNKNOWN is not success.
Subsequent deployment/recovery requires explicit operator action.

Prepare verifies identities/resources/full IPC family before exclusive creation,
then launches sink → GPU → unpack → receiver. READY means interfaces/processes
prepared, not data-dependent GPU work completed. Compiler subprocesses are also
owned, deadline-bounded and retained until reaped. Start preserves original UTC
and exact duration; per-instance schedulers independently initiate end-of-window
drain. Stop ingress first, drain consumers, then bounded exact-owned termination.
Forced/manual termination cannot become normal PASS.

IPC removal checks recorded object IDs, ownership/size/creation facts, no attachments,
and immediate recheck before exact-ID deletion. Only SHM_LOCKED `02000` may vary
in SHM status comparisons; access bits/other fields must match. SHM_DEST `01000`,
unknown status bits, replacement objects or semaphore high bits refuse cleanup.
Partial deletion/allocation or unknown process liveness retains UNKNOWN and claims;
pre-run absence alone never authorizes deletion. Release requires matching
process/descendant/IPC cleanup plus final absence. Run/failure records are retained.

### First processed-output proof (opt-in)

Trusted `processed_output_proof: true` enables paired GPU-worker options
`--first-output-file <private run_dir>/gpu.first-output` and
`--lifecycle-generation <owner.generation>` for pipeline/pipeline-fixture.
Omission/false leaves normal processing unchanged. Only the first successful
positive-byte output-ring commit publishes the private atomic no-overwrite marker;
zero bytes, READY, elapsed time or CUDA completion do not. Publication failure is
a processing failure. Schema 1 records PID/config/geometry/generation/input/output
keys, positive `output_bytes`, `published_blocks:1`; later blocks do no marker work.

Schema-2 manual-stop health checks set `context.require_processed_output:true`.
Receiver `processed_outputs` bind owner, proof/artifact and current GPU `/proc`
fingerprint including start ticks/boot ID. Records must be private regular singly
linked bounded JSON matching the owner, PID, compiler geometry and ring keys;
missing proof is null, malformed/stale/substituted proof is an error. The runner
waits at most `case_timeout_seconds` for every live instance before stop, retaining
`processed_output_before_stop`. Cleanup/cached reuse cannot replace missing proof.
This one-shot marker is neither normal-completion nor periodic/rate telemetry.

## Functional acceptance contract

The versioned runner and fixture commands live in [tests](../../tests/README.md).
Full schema-2 `p3-four-instance-functional-v1` requires three unique runs each of
`all_ready`, `prepare_rollback`, `manual_graceful`, `manual_force`, `runtime_failure`,
`disconnect_reconnect` (18 total). Legacy schema 1 retains ten cases/30 runs.
Missing/skipped/duplicate evidence never PASS. `--normal-only` selects all_ready,
reports `scope=NORMAL_ONLY`, `full_campaign_complete=false` and other cases NOT_RUN;
it never certifies full acceptance. Selection/mode bindings must remain unchanged
on `--resume`. A qths1-only generated suite requires normal-only execution.
For normal observations with a changed rate, channel allocation or GPU count, use
the [experiment JSON entry in the testing guide](../../tests/README.md#多实例控制与验收).
Its participant list is the test expectation; the historic deployments below are
regression profiles, not restrictions on normal observations.
For the frozen four-instance geometry, fixture `--normal-only` emits the distinct
`p3-four-instance-30g-a125-direct-nt-normal-v1` suite with only all_ready3,
production pipeline endpoints and no fault configuration. Runner `--normal-only`
is mandatory for that subset; default generation still emits all six cases.

Generate only after verified Phase0/build/loader/permission gates. Operator fields
are explicit facts, not guessed defaults:

| Field | Required value |
| --- | --- |
| `schema_version` | Integer 1 |
| `campaign_root`, `source_root` | Absolute installed campaign/source paths, identical on participating peers |
| `first_utc_start`, `slot_seconds` | UTC `YYYY-MM-DD-HH:MM:SS`, planned generation +120s (119–125s tolerance); interval 120 |
| `phase0_path`, `phase0_sha256` | Current absolute Phase0 JSON and verified SHA256, `TEST_RESULT=PHASE0_COMPLETE` |
| `identity` | `source_revision`, lowercase SHA256 `source_manifest_sha256`, `build_id` |
| `ssh_path`, `endpoints` | Explicit HF SSH; qths1/qths2/qtpulsar1/qtpulsar2 with validated host, Python, scoped known-hosts paths (qths1-only omits qths2) |
| `receivers` | Each receiver's `binaries`, `ipc`, complete observed `cpus` and `online_cpus` |
| `senders` | Both sender `fpga_sender_sim` binary pins |

Receiver pins are compiler/numactl/dada_db/dada_dbnull/gpu/unpack/receiver/gpu_probe,
each exactly `{path,sha256,leaf:true}`. IPC is
`{max_readers,header_buffers,exclusive_create:true}` with observed constants 1–64.
CPU logical-ID keys map to `{socket_id,core_id,numa_node,smt_siblings}` and must
match Phase0 `operator_cpu_maps`/endpoint/host capacity/GPU-affinity facts. No offline
CPUs, shared physical cores or invented SMT/NUMA maps. Both receivers' GPUs are
physically NUMA0; GPU1's explicit CPU/memory placement is NUMA1, not verified GPU
locality. Live sysfs/UUID validation is still required; generation proves no remote
binary, CUDA-registration or loader behavior.

Current full fixture is `p3-four-instance-30g-a125-direct-nt-v1`: F4/4/4/3, P1,
B2, A125 (Stations 1000–1124), CI8, 1 MHz/channel, 512 samples/packet, 16384/block,
Power/MEAN-128 and dbnull. It targets 30 Gbps signal/30.25 Gbps UDP. The qths1-only
variant is F4/4 with four sender jobs and 8.0625 Gbps UDP per instance. Both use
nominal 60 s → 60.000256 s/117188 groups (256 padding samples), no preparation traffic
or warm-up; legacy 16.777728 s is an explicit four-instance reproduction option.
Exact counts/tails/UTC ends come from `expectations.json`, not old fixed counts.

The NT fixture fixes raw8/compute48/output48, direct-compute-ring/non-temporal,
unpack window27/horizon416, workers2, staged CUDA/slots2, WR1024/poll32/queue64.
Window/horizon span 442.368 ms/212.992 ms; native lookahead cap is 832 groups.
CPU roles use independent primary cores 0–7/12–19; source ports 41000–41003 and destination
10000/10001 are explicit fixture choices, not product defaults. Default
window-copy/memcpy and other profiles are unchanged. Per instance reservation is
1 GiB host/2 GiB GPU. Runtime rechecks actual compiler/shared-memory/pinned-output
budgets and live capacity before rings. Compute registration pins existing pages
once (F4: 786432000 bytes, F3: 589824000 bytes), not another RAM copy; actual registration48
metrics/bytes are required from completed runs.

Install the complete no-replace generated tree, preserving private mode0700 state
parents/empty run/log parents and frozen identities. Keep lexical remote POSIX
paths, not generator-host resolved paths. Generation creates no SSH configuration
or credentials. Complete exact transport/precheck/native/loader gates before
resources; missing parents/prechecks require a new installed campaign, not manual
repair. All required READY and sender arming/start dispatch must precede original
UTC; 120 s is a planned slot, not a proven startup bound. Late readiness/start is
HARNESS_FAIL: retain first failure, clean owned resources, never shift UTC/send late.
All slots freeze together; full final start is generation +2160 s within the sender's
3600 s lifetime.

Rollback uses the last qths2/GPU1 negative bundle only after earlier peers READY:
one declared weight-byte deviation, independent non-hardlinked copy/original
manifest. Runtime faults target qths1/GPU0, qths2/GPU0, qths2/GPU1 by repetition
after 1 s, matched to installed process identity/exit. Healthy peers continue after
local GPU failure; sender participation failure aborts the complete transfer.
Reconnect reopens/queries records; it does not replay launches.

Acceptance retains SHA-bound native READY/result/argv, ring/compiler plans,
capacity/registration metrics, Station counts/highest ordinals, output bytes/EOD
and exact process/IPC cleanup. NT requires requested/effective direct/NT agreement,
zero READY copy counters/no private payload window, payload conservation and fence
closure for 4096/3072-byte payloads including actual partial tails. Missing-packet
zero-fill is separate. `source_sample_range` is inferred from observed highest
ordinals on the immutable sample grid (`basis: inferred_from_observed_highest`),
not measured output timestamp/frontier.
Faulted/manual owners retain available evidence, never fabricated complete proof.

Results bind suite/source/build, run/repetition paths, immutable inputs/Phase0 and
expectations SHA. Resume revalidates cached proof and reconciles/stops unfinished
runs; it never renews UTC, restarts preparation/starts/injections or upgrades
interrupted verification. Full campaigns require normal three PASS before fault
cases; schema-2 first failure stops later cases after cleanup. Only explicit
normal-only `--continue-packet-loss` may continue verified packet-loss FAIL after
complete native evidence and clean cleanup; FAIL remains. Sender/worker/other
failures or failed cleanup stop immediately. Test, cleanup and notification results
are independent. These functional gates are not throughput/headroom acceptance;
see [server rules](../agents/testing.md).

## Pending monitoring and UI contracts

Future monitoring must bind run/server/GPU/config/generation/sequence and report
age. Counters are accepted VDIF records/bytes and committed output blocks/bytes;
rates use deltas within one local monotonic window and reset on generation/reset.
Receive/output compare against their own expected boundaries. Absent/stale facts
are null/unknown, never zero or complete; debug logs are not live truth.

Input frontier may cross missing data. Output frontier is ordered published
exclusive end on the original sample axis including integration/partial coverage,
not CUDA completion, planned rate or wall time. Common progress is the minimum
fresh confirmed output end across all required instances; any stale/missing peer
makes it unconfirmed. Never subtract monotonic clocks across hosts or present
asynchronous max-minus-min as an exact synchronization guarantee. Detect offset,
jitter, sustained lag/stall, common input decline and growing zero-fill separately.

Snapshot access must be thread-safe, bounded, opt-in and free of per-packet I/O.
Test gaps/partial/EOD, failed commits, generation/reordering and monitoring overhead.
CLI/Web reuse this controller and show identity/frequency, first error,
actual/expected rates, original sample progress, quality and status age. Preserve
integer-safe counters/time in JavaScript. Default loopback with authentication/
authorization, bounded uploads/paths and rejection of traversal/arbitrary programs/
shell/cross-origin mutations; credentials stay outside Observation/logs.
Output-ring publication is not downstream network receipt or multi-instance merge.
Polling suffices initially; HA, online schema editing and automatic restart,
migration or configuration changes remain outside scope.
