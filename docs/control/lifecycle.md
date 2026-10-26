# Observation control lifecycle

MS-06 implements observation-wide decisions with an injected host adapter and
clocks. MS-07a supplies SSH transport; the MS-07b/c implementation below adds a
host supervisor and actual pipeline adapter. The latter is integrated but still
awaits batch review and server acceptance. None of these lifecycle interfaces
supplies live data-rate or sample-time telemetry (P4).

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

`utc_now()` returns a timezone-aware `datetime.datetime` with UTC offset zero.
`monotonic_ns()` returns a nonnegative built-in integer and cannot move backwards
within one controller process. Both timeout arguments are explicit positive
integers, excluding booleans. No wall-clock sleeps or implicit timeout defaults
are used. UTC admits the configured start; it never supplies data progress or
normal-completion evidence. Start at the exact configured UTC is permitted;
start after it is refused.

One serialized controller owns dispatch, on SQLite's owning thread. A stop may
be received at an adapter/clock dispatch boundary through the same public API;
the next dispatch reloads durable intent. This is not an API for concurrent
command workers, multi-controller HA or distributed exactly-once execution.

`register_run` accepts the MS-04 bundle object and its canonical global document.
It reuses `validate_global`, checks the bundle's SHA256 identity excluding
`bundle_id`, and checks `inputs['global-observation.json']` against the validated
document's sorted, ASCII-escaped, compact JSON plus trailing newline. It binds
the observation ID, time grid, monitoring policy, participant assignments and
local observation hashes. Duplicate instance keys, mismatched assignments,
changed bindings and boolean GPU IDs are rejected. Identical registration is
idempotent and returns current status. Initial registration always returns NEW;
a bundle's static status never supplies runtime READY.

Registration does not read bundle paths or execute the compiler. Actual artifact
byte verification and installed-host readiness belong to the later host adapter.
This controller relies on matching, fresh host reports for runtime readiness.

`execute` accepts the shape in `config/multiserver-command-v1.schema.json`:

```json
{"schema_version":1,"request_id":"prepare-1","run_id":"run-a","operation":"prepare"}
```

`operation` is `prepare`, `start`, or `stop`. Stop alone requires `mode` equal
to `graceful` or `force`. Extra fields, caller-provided targets/commands, empty
identifiers, boolean schema versions, and surrogate-containing identifiers are
rejected. Request IDs are scoped to their run. An identical retry returns the
same operation ID and current outcome with no further dispatch. Reusing that
ID with different content fails. A different request ID cannot replay an
already-requested prepare/start; resolve uncertainty or explicitly stop instead.

The result contains `operation_id`, `request_id`, `outcome` and current `status`.
Outcome is APPLIED, UNKNOWN, REJECTED or CANCELLED. APPLIED acknowledges the
command's recorded effect; it is not normal-completion proof. A stop on an
already confirmed finished run is a recorded no-op and preserves its historical
result. A stop on an unprepared run needs no host call but suppresses later
prepare/start and records interruption.

`status` reads the stored snapshot and recomputes freshness locally. It never
sends a command, writes the database, refreshes report age or advances a deadline.
`reconcile` queries every registered participant, validates identity and action
outcomes, and may advance already-authorized human stop, startup rollback or
failed-instance cleanup. It never resubmits prepare/start. `close` closes SQLite
only, and can be repeated; healthy pipelines are not tied to its lifetime.

Input/protocol/state errors raise `ControllerError`, a `ValueError` with a stable
`code` and contextual detail. Missing runs, closed stores, revision conflicts and
SQLite failures retain the reviewed RunStore typed exceptions. Transport
`TimeoutError`/`ConnectionError`/`OSError` leaves action outcome UNKNOWN. Other
adapter exceptions propagate with durable uncertainty still recorded, so the
caller must reconcile rather than retry a launch.

## Store API

`scripts/multiserver/store.py` exposes:

```python
store = RunStore(path)
store.create(run_id, snapshot)
store.load(run_id)
store.save(run_id, expected_revision, snapshot)
store.close()
```

Create/load/save return `{run_id, revision, snapshot}` with independent snapshot
data; create begins at revision1 and each successful save increments it.
Snapshots must be finite JSON objects with Unicode scalar strings, no duplicate
keys on decode, cycles, coerced keys or unsupported types. Expected revision is
a positive integer, not bool. Atomic transactions preserve prior state on failure.
Existing empty, corrupt or unknown-version databases are refused, not reset.

Typed errors distinguish validation, duplicate/missing run, revision conflict,
closed store, database failure, unsupported version and corruption
(`StoreValidationError`, `RunExistsError`, `RunNotFoundError`,
`RevisionConflictError`, `StoreClosedError`, `StoreDatabaseError`,
`UnsupportedStoreVersionError`, `StoreCorruptionError`). Revisions prevent
stale writes; they do not establish distributed locking or multi-controller HA.

## Durable actions and host contract

The injected adapter implements:

```python
host_adapter.send(instance_key: Tuple[str, int], command: dict) -> dict
```

The key is `(server_id, gpu_id)`. Commands contain `run_id`, `bundle_id`,
`server_id`, `gpu_id`, `observation_sha256`, `expected_generation`, `action_id`
and `operation`. Start carries the original `utc_start` and `duration_seconds`;
it arms that schedule, not a replacement start time. Stop adds `mode`.
Status/stop also carry `pending_action_ids` for the same participant so the host
can report authoritative outcomes of uncertain actions, including an in-flight
prepare stopped before its response arrived. Status queries have fresh query
IDs and no process side effects. All prepare/start/stop action IDs are durable.

Before a mutating adapter call, the controller saves its request, action intent,
UNKNOWN dispatch outcome and possible resource ownership. It reloads stop
intent, fresh readiness and UTC after persistence, before start dispatch.
It saves the returned outcome against a newly loaded record, preserving a stop
that arrived during the call. A process failure on either side of the adapter
call leaves explicit uncertainty rather than pretending no action happened.

The host must deduplicate mutating action IDs and bind cleanup to this run,
bundle, observation hash and expected generation. When generation is initially
unknown, it must verify the recorded run/action ownership; it must not stop an
unrelated process or resource. These are requirements on the future real-host
adapter, not properties proved by the fake.

Every response has exactly these fields:

| Field | Meaning |
| --- | --- |
| `run_id`, `bundle_id`, `server_id`, `gpu_id`, `observation_sha256`, `action_id` | Must match the queried command binding; GPU ID is an integer, not bool |
| `outcome` | APPLIED, REJECTED, UNKNOWN or authoritative NOT_APPLIED |
| `state` | NEW, PREPARING, READY, STARTING, RUNNING, DRAINING, COMPLETED, INTERRUPTED or FAILED |
| `generation` | Nonempty Unicode scalar string for an active generation; null only for NEW/FAILED/INTERRUPTED with no established generation |
| `sequence` | Positive built-in integer, increasing for fresh observations |
| `cleanup` | PENDING, CONFIRMED or UNKNOWN; separate from lifecycle |
| `evidence` | Exactly `target_data_complete`, `output_published`, `eod_complete`, each a boolean |
| `error` | Null or nonempty Unicode scalar string |
| `action_outcomes` | Outcomes for requested pending IDs only, for this participant |

The first matching prepare result establishes generation, including a result
with an explicitly uncertain action outcome; it does not turn UNKNOWN into
APPLIED. Reconciliation/stop can establish it from an authoritative APPLIED
pending prepare outcome. Later generation changes require explicit resolution;
there is no automatic adoption or restart.

Older sequences supply no state, action, progress or cleanup facts. An identical
observation at the same sequence does not renew freshness. A contradictory
observation at that sequence is rejected. The observation comparison excludes
query/action envelopes, so a query may resolve a pending action without claiming
a fresh lifecycle observation. Terminal lifecycle states cannot regress.
STARTING/RUNNING/COMPLETED reports require a dispatched, authorized start intent;
they cannot upgrade a merely prepared run into a running one.

An authoritative NOT_APPLIED is distinct from a timeout. For prepare/start it
causes startup rollback, unless a human stop already cancelled the action; that
cancellation is not a fabricated instance failure. UNKNOWN or NOT_APPLIED cleanup
may be retried with the same action ID. Prepare/start is never retried that way.
A report that simultaneously claims an active/completed state and a rejected or
unapplied start is a protocol conflict; it cannot trigger rollback of healthy peers.
This check also applies when an identical lifecycle sequence resolves pending
action outcomes. Valid APPLIED resolution at that sequence does not renew
freshness; older sequences supply no action facts at all.

## State and failure policy

All participants need fresh READY reports before the first start. Before each
remaining dispatch, still-unarmed participants must remain fresh READY, and
already-acknowledged peers may be STARTING or RUNNING. A STARTING acknowledgement
is valid arming evidence; it is not proof that processing began atomically.
A partially armed run remains STARTING while another required participant is
READY/STARTING. If a reply is lost, unsent starts are suppressed and reconciliation
does not launch the remaining peers automatically. The explicit recovery path is
inspect/reconcile and human stop; v1 has no resume-start API.

Preparation/start rejection causes rollback of all possibly-owned resources.
Unreachable rollback targets remain unknown and keep the run unfinished.
After running is observed, a runtime-local failure cleans only that participant;
healthy peers continue. Its original frequency assignment and error history are
retained. Communication loss alone sends no stop and does not mark processing
failed. Failed and unknown participant lists remain separate even when health
is DEGRADED, so one summary flag cannot hide both conditions.
An INTERRUPTED report without human-stop or startup-rollback intent is likewise
a local failure, even if cleanup is already confirmed. Its host error is retained
(or an explicit unexpected-interruption error is recorded), along with the missing
frequency assignment. Only its pending cleanup is stopped; healthy peers continue.
With completed peers the final result is PARTIAL_FAILED; all unexpectedly
interrupted participants finish FAILED. Cleanup alone cannot make interruption PASS.

Human stop records observation-wide intent first and prevents later starts.
Graceful stop asks every possibly-active participant to drain. After the explicit
drain timeout, only still-owned, unclean participants receive force stop.
Explicit force persists as force and a later graceful request cannot downgrade
it. Confirmed clean terminal participants receive no further stop. Unknown
ownership/cleanup stays explicit; there is no elapsed-time cleanup-PASS inference.

Normal completion requires terminal COMPLETED plus target-data processing,
ordered output publication, EOD and confirmed cleanup. Acknowledgement or the
scheduled wall-clock end is insufficient. Active manual stop finishes as
INTERRUPTED even after a clean drain, retaining earlier failures. Missing
normal target-data evidence does not block a confirmed clean manual interruption.
Prepare/start rollback finishes FAILED. A failed shard with healthy completed
peers finishes PARTIAL_FAILED; all-failed runs finish FAILED. A not-yet-dispatched
NEW participant needs no cleanup under stop/rollback, and remains visibly NEW
instead of claiming a host ran or exited it.

Run phases are NEW, PREPARING, READY, STARTING, RUNNING, DRAINING and FINISHED.
Health is OK, DEGRADED or UNKNOWN. Result is null until terminal/cleanup facts
resolve the run, then PASS, PARTIAL_FAILED, FAILED or INTERRUPTED. A historical
terminal result is distinct from current communication freshness.

For example, a running run with one failed shard exposes:

```json
{
  "run_id": "run-a",
  "phase": "RUNNING",
  "health": "DEGRADED",
  "result": null,
  "failed_instances": [{"server_id": "node-a", "gpu_id": 0}],
  "unknown_instances": [],
  "missing_frequency": [{
    "server_id": "node-a", "gpu_id": 0,
    "assignment": {"server_id": "node-a", "gpu_id": 0, "first_channel_id": 100,
                   "nchan": 4, "deployment_profile": "example-node-a-gpu0"},
    "data_gap_start_sample": null,
    "data_gap_end_sample": null
  }]
}
```

This is an excerpt; full status also supplies revision, bundle/observation IDs,
per-instance state, generation, last report, errors, ownership/cleanup, `fresh`
and local `age_ns`. Unknown gap endpoints remain null. No live data rates or
sample progress are fabricated by this stage.

## Restart policy and tests

Only JSON snapshots/revisions are durable. Local monotonic timestamps are never
persisted or subtracted across controller processes. Reopening makes prior
liveness stale until increasing, matching reports arrive. A duplicate cached
report cannot become fresh merely because a new controller read it.

A graceful drain interrupted by restart receives a new bounded reconciliation
window, starting with the new process's first cleanup reconciliation. It does
not inherit an old monotonic deadline or infer success. Repeated crashes can
extend this conservative window; v1 deliberately has no external deadline/HA
service. Explicit force remains force. Stop/rollback/failed-instance cleanup can
advance after identity queries, but no prepare/start is automatically replayed.

Direct tests from the repository root:

```bash
python3 -B -m unittest discover -s tests -p multiserver_store_test.py -v
python3 -B -m unittest discover -s tests -p multiserver_controller_test.py -v
```

Local portable CTest configuration uses the observed matching tool pair:

```bash
/opt/homebrew/bin/cmake -S . -B build-ms06-offline \
  -DBUILD_TESTING=ON -DBUILD_RDMA_PIPELINE=OFF -DUSE_CUDA=OFF \
  -DBUILD_SSD_BENCHMARK=OFF
/opt/homebrew/bin/ctest --test-dir build-ms06-offline \
  -R '^multiserver_(store|controller)_test$' --no-tests=error --output-on-failure
```

These two registered tests are pure Python and require no compiled target.
This filter does not imply unrelated C++ targets were built or tested. Existing
pure model/deployment/weights/bundle suites remain regression gates. The
controller fixture generates a real small two-shard MS-04 bundle, then uses
stateful fake hosts and clocks for positive, failure, crash and restart paths.
No actual transport, resource creation or old performance runner is exercised.

After independent review, the coordinator freezes source identity and hands the
stage to the GPU-server testing task. Linux offline acceptance checks the target
Python/sqlite/CMake environment and runs the new registered tests three clean
consecutive times; it creates no rings, uses no GPU/RDMA and generates no network
traffic. Real supervision/transport and live metrics remain later stages.

## SSH command transport (MS-07a)

`scripts/multiserver/transport.py` provides the existing adapter interface:

```python
SSHHostAdapter(endpoints, *, ssh_path, timeout_seconds)
adapter.send((server_id, gpu_id), command) -> dict
```

`endpoints` is a nonempty trusted deployment dictionary keyed by server ID.
Each entry requires `ssh_host`, `python_path`, `host_entrypoint` and
`known_hosts_file`, with optional `deployment_path` for the production host CLI.
The first is a hostname/SSH alias, optionally `user@host`;
IP literals with colons and arbitrary SSH options are not accepted. The paths
are absolute Unicode scalar strings without control characters. The explicit
known-hosts path is on the control host and additionally excludes quotes,
backslashes, percent and dollar characters to prevent SSH token/environment
expansion. `ssh_path` is an explicit absolute local executable path;
`timeout_seconds` is an explicit int/float in `(0, 3600]` seconds (one hour
maximum), excluding bool. Out-of-range values, including finite extremes such
as `1e308`, raise `ValueError` before any child is launched. This bounds both
the remaining selector wait and SSH's integer connection timeout to values
representable on the supported POSIX hosts.
Validation checks syntax, not remote file availability. Endpoint values are
copied at construction and cannot be selected or overridden by command fields.

The instance key must be a tuple of server ID and nonnegative built-in integer
GPU ID. The command must be a dict with exactly matching `server_id` and integer
`gpu_id`; unknown targets and mismatches fail before any child is launched.
Other command fields remain JSON data. Requests accept only finite JSON values,
string keys and Unicode scalar strings; cycles, coerced keys, tuples and bytes
are rejected. The wire form is sorted, compact UTF-8 JSON plus one newline,
with Unicode preserved and `allow_nan=False`. The complete request including
newline must fit 1 MiB and is validated before launch.

Each call makes one direct SSH dispatch from the control host to the configured
host. Local execution uses an argv list with `shell=False`. SSH still uses a
remote shell: only the trusted fixed `[python_path, '-B', host_entrypoint]`, plus
`['--deployment', deployment_path]` when configured, is quoted with `shlex.quote`
into its command string. Runtime payload is written
only to stdin. The adapter uses `-T`, `BatchMode=yes`,
`StrictHostKeyChecking=yes`, an explicit quoted `UserKnownHostsFile`,
`ConnectionAttempts=1` and an integer `ConnectTimeout` in `[1, 3600]`, rounded
up from the request timeout. It enrolls no keys and edits no SSH settings. Run the
adapter on HF for the observed HF→qths1 topology; it contains no nested SSH.

A monotonic deadline covers request encoding, child launch, stdin writes,
stdout/stderr reads, child exit and response decoding. Nonblocking POSIX pipes
and a selector prevent blocked stdin or a noisy stream from starving the other
streams. Each output stream is limited separately to 1 MiB during reading;
stderr is counted and discarded, and stdout is buffered only within its limit.
Synchronous validation/JSON work and OS child creation check the deadline at
boundaries; they are not themselves preemptible. Timeout raises `TimeoutError`.
Launch, early stdin close, connection and nonzero exit (including SSH exit255)
raise `OSError`. Output overflow and invalid protocol raise `ValueError`.
Responses must be one strict UTF-8 JSON object: duplicate keys at any depth,
nonfinite numbers (including overflowing exponents), lone surrogates, banners,
truncated JSON and trailing non-whitespace data are refused. Response identity,
state and generation validation remain with MS-06.

There is no implicit retry. On every outcome the adapter closes its pipes and
reaps its local child, killing that child on timeout/overflow if still running.
This neither confirms remote cancellation nor issues a remote cleanup command.
A remote action may already have applied. Errors omit payload, endpoint paths
and stderr text; the adapter writes no logs. MS-06 retains its recorded action
uncertainty for transport and protocol failures and reconciles by identity,
without replaying prepare/start or stopping healthy processing for connection
loss. This transport does not supply host deduplication or a production
supervisor; those are MS-07b dependencies. It makes no observation/ring/GPU
operations itself and does not establish disconnect survival.

Offline regressions are registered as `multiserver_transport_test`,
`multiserver_controller_test` and `multiserver_store_test`; invocation is in
[tests](../../tests/README.md). They exercise process/JSON failure and reconciliation,
not real observation resources. The opt-in
`tests/multiserver_transport_test.py --remote-probe` accepts explicit trusted SSH,
Python, peer and known-hosts paths. Its Unicode echo and deterministic exit7
check establish command transport only, not host supervision or dataflow.
Current acceptance boundaries are in [project status](../PROJECT_STATUS.md).

## Host supervision and pipeline adapter (MS-07b/c)

Build and no-dataflow gates are accepted; actual multi-instance dataflow and
native lifecycle functional acceptance remain pending. See
[project status](../PROJECT_STATUS.md) for the current boundary.

The trusted host entrypoint is:

```text
python3 -B scripts/multiserver_host.py --deployment /absolute/private/host.json
```

One bounded strict JSON command arrives on stdin; one host report returns on
stdout. The deployment is an operator-owned private regular file, not a path or
executable selected by request JSON. Its root is private and canonical. It binds
the installed bundle and each run/server/GPU/observation identity to its physical
GPU UUID, CPU/core identities, expanded IPC key family, flow and run directory.
Configuration additionally supplies explicit request/stop deadlines and a fixed
`runtime.kind = "pipeline"` mapping. There is no arbitrary plugin loader.

The pipeline runtime requires SHA-bound absolute binaries for the compiler,
`numactl`, `dada_db`, `dada_dbnull`, receiver, unpack, GPU worker and GPU probe;
an explicit environment; bounded readiness/drain/poll intervals; and the observed
PSRDADA exclusive-create/max-readers/header-buffer contract. CUDA ordinal
remapping is refused. `leaf` is an assertion about an independently reviewed
no-fork executable, not proof inferred from an empty process listing. New binary
identities need that review before they can support descendant-cleanup evidence.

The CLI uses a durable mailbox and detached supervisor with redirected streams.
The supervisor retains the original child handles across ordinary SSH request
exits. One host-local SQLite journal records claims and action intent before
side effects. PID/start ticks/boot ID/UID and retained child ownership gate
signalling; no name-based, process-group or recovered-nonchild kill is allowed.
Uncertain actions are reconciled, never blindly replayed. A dead supervisor is
UNKNOWN, not permission to auto-start a replacement. Current deployment binding
is immutable for that supervisor. A batch pre-installs all run bindings and shares
one host journal; sequential runs may reuse resources only after exact claim
release. Do not create an independent root per repetition to bypass conflicts.
After the batch, the operator may invoke the same CLI with `--retire` (no stdin).
It refuses while any claimed instance is active, unclean, unresolved or while
commands are queued. Confirmed retirement closes the retained supervisor and
releases its daemon lock without signalling workers; result is `RETIRED` with
`cleanup=CONFIRMED`. `REFUSED`/`UNKNOWN` must not be relabelled successful cleanup.
The deployment cannot then auto-restart; subsequent deployment/recovery remains
an explicit operator action, not an implicit response to missing processes.

Preparation verifies bundle/compiler identities, physical resources and the full
IPC family before exclusive creation. It records exact object fingerprints and
starts output sink → GPU → unpack → receiver. READY means the configured processes
and input interfaces are prepared, not that a data-dependent GPU transfer or
calculation has completed. Optional ready/result files bind PID, configuration,
geometry and ring keys; existing algorithm/layout/header contracts are unchanged.

Start preserves the original Observation UTC and exact duration string. Each
instance has its own deadline scheduler so one slow drain does not prevent a
healthy peer's deadline. At observation end or manual stop, ingress is stopped
first; consumers drain before bounded, exact-owned forced termination. The
wall-clock deadline initiates drain but does not prove data completion. Normal
completion requires actual Station/sample extent, GPU bytes/publication, EOD and
resource cleanup. Forced or manual termination cannot become normal PASS.

Ring cleanup checks recorded SysV object IDs and ownership/size/creation facts,
and refuses attached or replaced objects. Raw captured fingerprints are retained;
only the SHM cleanup comparison permits the Linux `SHM_LOCKED`02000 state bit to
change. Low-nine-bit access permissions and every other identity/geometry field
must match. Either snapshot containing `SHM_DEST`01000 or unknown status bits is
refused, even if both match; semaphores permit no high status bits. The same rule
applies to the initial whole-family check and the immediate pre-ID-removal recheck.
Attachment checks, exact-ID deletion and final absence are unchanged; partial
deletion or any failure retains UNKNOWN and the owner claim. This cleanup rule
does not establish packet/data closure or campaign PASS.
Partial allocation without sufficient
ownership evidence remains UNKNOWN; a pre-run absence check alone never
authorizes removal. Claims release only after matching process/descendant/IPC
cleanup evidence. Run records and failure evidence are retained, not treated as
disposable resources.

Before a server dataflow test, build `psrdada_ipc_layout_probe` and run the
registered `multiserver_native_ipc_layout_test`. This read-only header/ABI check
compares installed PSRDADA constants and native structure size with the ownership
footprint model. Portable tests explicitly skip this native check; a skipped check
does not authorize real IPC creation. A changed PSRDADA ABI must be resolved first.

Local development gates:

```bash
python3 -B -m unittest discover -s tests -p 'multiserver_*_test.py'
python3 -B tests/multiserver_pipeline_runtime_test.py --compiler /absolute/observation_config_compile
```

The first includes explicit Linux/compiler skips on unsupported local platforms.
It is not real-host acceptance. The opt-in `tests/pipeline_lifecycle_hooks_test.py
--deployment /absolute/host.json` creates real resources and is reserved for the
server owner's validated fixture; never enable it during ordinary local discovery.
Unified server tests must cover the unchanged control API through this actual
runtime, not just doubles or a successful dry-run. The matrix is defined below;
remaining work is in [project status](../PROJECT_STATUS.md), with frozen identities
retained in the corresponding machine-readable results.

### Unified functional acceptance entrypoint

On HF, the server test owner uses the versioned runner:

```text
python3 -B scripts/multiserver_acceptance.py --suite /absolute/suite.json --output /absolute/feature/results/campaign
```

The trusted suite declares source/build identity, SSH endpoints, bounded deadlines
and exactly three unique run IDs per case. Suite schema 2 identifies the approved
campaign as `campaign_id: p3-four-instance-functional-v1`; its explicit
`required_cases` and actual cases must both contain exactly `all_ready`,
`prepare_rollback`, `manual_graceful`, `manual_force`, `runtime_failure` and
`disconnect_reconnect` (18 runs). Missing, skipped, duplicate or mismatched evidence
cannot produce PASS. Legacy schema 1 retains its ten-case/30-run contract; a
diagnostic subset never certifies the new campaign. Bundles, sender configs and host deployments
must already bind all run IDs and fixed future UTC windows. Tests send only formal
observation-window data, without preparation traffic. Startup readiness remains
required. The fixed peer fixture owns senders and reads receiver evidence; request
JSON cannot provide executable paths, arbitrary commands or signal targets.

The schema-2 campaign preflights two receivers with GPU0/1 each, in the same explicit
global-assignment/bundle order, with contiguous F=4/4/4/3, P=1, B=2,
CI8, 1 MHz/channel, 512 samples/packet, 16384 samples/block, Power/MEAN-128,
16.777728 s, CA/1.3 GHz centre/1 MHz spacing and dbnull without disk recording.
New generated suites use `suite_id: p3-four-instance-30g-a125-v1`: Stations
1000–1124, deterministic weights [15,1,125,2,2], 30 Gbps signal payload and
30.25 Gbps UDP datagrams. Historical A4 suites/results retain their exact A4
geometry; neither workload permits arbitrary Station counts or weight shapes.
The last participant rejects preparation only after the earlier three are READY;
their exact owners must have confirmed rollback and process/IPC release evidence.
Runtime fault repetitions target the first receiver GPU0, second receiver GPU0,
then second receiver GPU1. Legacy cases also support single/two-GPU diagnostics.
Here preparation rollback means
resource initialization failure, not pre-observation data transmission. Its private
negative bundle declares one SHA-bound deviation and the exact rejected instance.
Runtime failure must match the preinstalled fault target, process identity and
authoritative GPU exit; a different failed instance cannot satisfy the test.
Healthy instances continue after a local GPU failure; authoritative input-sender
failure stops the whole test transfer.

#### Generate the frozen P3 inputs

The existing bundle builder and acceptance peer are integrated by one local-only
fixture entrypoint (no SSH, build, credentials, new scheduler or traffic):

```text
python3 -B tests/fixtures/multiserver_campaign_fixture.py --operator /absolute/operator.json --output /absolute/new-campaign
python3 -B scripts/multiserver_acceptance.py --suite /absolute/installed-campaign/suite.json --output /absolute/results/p3
```

Run generation only after the server owner supplies the verified installed facts.
`operator.json` has exactly these fields (no guessed build-directory defaults):

| Field | Required operator fact |
| --- | --- |
| `schema_version` | Integer `1` |
| `campaign_root` | New absolute task-scoped installed path, identical on HF and all four peers |
| `source_root` | Absolute synchronized repository path, identical on all peers |
| `first_utc_start` | Future UTC `YYYY-MM-DD-HH:MM:SS`, 600–900 seconds after generation |
| `slot_seconds` | Integer 600–800 seconds between immutable observation starts |
| `identity` | Existing suite identity: `source_revision`, 64-lowercase-hex `source_manifest_sha256`, `build_id` |
| `ssh_path` | Exact absolute HF SSH executable |
| `endpoints` | Exactly `qths1`, `qths2`, `qtpulsar1`, `qtpulsar2`; each contains existing validated `ssh_host`, absolute `python_path`, task-scoped absolute `known_hosts_file` |
| `receivers` | Exactly `qths1`, `qths2`; each contains `binaries`, verified `ipc`, observed `cpus` and `online_cpus` |
| `senders` | Exactly `qtpulsar1`, `qtpulsar2`; each is its installed `fpga_sender_sim` binary pin |

Each receiver `binaries` map contains `compiler`, `numactl`, `dada_db`,
`dada_dbnull`, `gpu`, `unpack`, `receiver`, `gpu_probe`. Every binary pin is exactly
`{path,sha256,leaf:true}`: absolute installed path, lowercase SHA256, and reviewed
no-fork/exec-only contract. `ipc` is exactly
`{max_readers,header_buffers,exclusive_create:true}`, using the native probe's
validated PSRDADA constants (both 1–64). Generation validates these declarations;
it does not assert that remote bytes, loader behavior or capabilities were checked.

Each receiver's `cpus` uses the existing deployment-inventory CPU map shape:
logical CPU strings map to exactly `{socket_id,core_id,numa_node,smt_siblings}`.
`online_cpus` is the separately observed list of online integer logical IDs.
Supply the complete per-host map, including SMT siblings; do not copy one host's
map to another or derive raw package/core IDs from logical numbering or lscpu's
dense CORE indices. For example, both observed maps contain this fragment:

```json
"cpus": {
  "2": {"socket_id": 0, "core_id": 3, "numa_node": 0, "smt_siblings": [2, 26]},
  "26": {"socket_id": 0, "core_id": 3, "numa_node": 0, "smt_siblings": [2, 26]}
}
```

This is a fragment, not a complete runnable operator input. CPU4 differs:
qths1 has raw core5, qths2 raw core6. The authoritative correction evidence is
`.staging/p3-functional-20261017073133Z/cpu-topology-raw-20261017.json`, SHA256
`4db12fea94fb617a90252b88d740ec82aae073c3a3dd924a2df25bbae17bf78f`.
For each host, use its successful `parsed.cpus` records: convert the observed
`physical_package_id` and `core_id` strings to integer `socket_id` and `core_id`;
require exactly one observed `numa_nodes` entry for `numa_node`; convert that
record's comma-separated `thread_siblings_list` to integer `smt_siblings` (the
supplied evidence contains comma pairs, not ranges). Populate `online_cpus` only
from records with `online == "1"`, checked against the observed `cpu_online` mask.
Do not synthesize absent rows or replace IDs with list positions. Keep the evidence
identity with the operator record. Generation builds one inventory from these
explicit records and derives all bundle inventories and installed resource claims
from that same inventory. It rejects missing/offline assigned CPUs, duplicate
physical cores, inconsistent sibling records and invalid required NUMA placement;
the server's exact live sysfs comparison remains mandatory.

HF authentication remains the existing validated configuration: generation creates
no SSH aliases, IdentityFile option, persistent configuration or credentials.
The server owner must test the exact adapter argv with BatchMode,
StrictHostKeyChecking and the supplied known-host file before allocating resources.

The tree contains `suite.json`, `expectations.json`, eighteen `inputs/` directories
with ordinary bundle-builder outputs, two shared `hosts/` deployments, four
`peers/` configurations and four fixed `precheck/` STATUS requests. It also emits
private mode0700 `state/<host>` parents for all four receiver/sender endpoints,
and receiver `runs/` and `logs/` parents. Preserve empty directories and their
permissions during installation; the runtime still creates only its owned leaf
where specified. Every serialized remote run_dir remains the declared lexical
POSIX path. Generation validates a copy but does not write generator-host
`Path.resolve()` results into remote artifacts (for example macOS must not rewrite
`/home/...` to `/System/Volumes/Data/home/...`). Runtime canonicalization/no-follow
security checks remain unchanged on the actual target.
Each sender has four jobs per observation (72 pinned jobs
over 18 runs). At every destination qtpulsar1 covers Stations 1000–1062 and
qtpulsar2 covers 1063–1124 exactly once (63/62 Stations). Their F4 rates are
4.0635/3.999 Gbps and F3 rates 3.0555/3.007 Gbps, with 32769 groups per Station.
Each instance expects 4,096,125 records; F4/F3 full compute blocks are
16,384,000/12,288,000 bytes. The sample axis remains 1024 full blocks plus a
512-sample tail; full/tail output remains 4096/128 and 3072/96 bytes.
Source ports 41000–41003 are distinct.
Destination ports are 10000/10001 on each observed receiver. qths1 GPU0/1 and
qths2 GPU0/1 receive contiguous F4/4/4/3. Each receiver uses primary physical cores
0–7 and 12–19 (eight independent roles per instance, no SMT/core sharing), and
separate complete raw/compute/output IPC families, including header and buffer
keys. Per-ring count is eight; RAM/VRAM budgets remain 1 GiB/2 GiB per instance.
The current Phase0 evidence supplies RAM/GPU/NIC facts and endpoints; explicit
operator per-CPU records supply topology, not arithmetic from Phase0 summaries.
Neither is a new live observation. Historical pre-preparation gaps remain historical.

Generation uses private staging and atomic no-replace publication; even an existing
empty output directory is rejected unchanged. Install the generated tree intact,
preserving private deployment/sidecar permissions, and verify its complete frozen
file identity before use. The negative bundle is an independent non-hardlinked
copy with exactly one declared weight-byte deviation and the original manifest;
only the last qths2/GPU1 rollback participant uses it. Owner-bound runtime faults
are GPU0/qths1, GPU0/qths2, GPU1/qths2 by repetition, with a fixed 1-second delay.
All runtimes enable processed-output proof. Reconnect means record reopen/query.

600-second slots reserve ten minutes for healthy launch/readiness, the 16.777728-s
stream, drain, evidence collection and cleanup. The 18-slot reservation is about
three hours, not eighteen consecutive 16-second transfers. The 800-second upper
bound also covers three immediately rejected rollback slots within the existing
one-hour sender lifetime. These are healthy-path reservations, not permission to
consume every pathological SSH timeout and still claim a successful schedule.
Verify clocks, loader/native gates, pins and deployment time before generation;
complete installation and begin the runner within the first reserved margin.
Missed readiness/start windows fail; never shift a frozen UTC or send late as PASS.
A new campaign path and schedule are required after a missed window.

Before invoking the acceptance runner, the server owner must execute these
no-dataflow installed-entry checks, each on its named receiver through the
validated HF transport (or as a separately transferred versioned validation
step). Use the actual synchronized source path and newly installed campaign path:

```text
qths1: /usr/bin/python3 -B ABS_SOURCE/tests/fixtures/multiserver_acceptance_peer.py --deployment ABS_CAMPAIGN/hosts/qths1.json
       stdin bytes: ABS_CAMPAIGN/precheck/qths1-gpu0.json; then qths1-gpu1.json
qths2: /usr/bin/python3 -B ABS_SOURCE/tests/fixtures/multiserver_acceptance_peer.py --deployment ABS_CAMPAIGN/hosts/qths2.json
       stdin bytes: ABS_CAMPAIGN/precheck/qths2-gpu0.json; then qths2-gpu1.json
```

These are four separate bounded CLI calls, retaining exact argv, exit code,
stdout/stderr and binding. Each loads its complete 36-binding host configuration;
require exit0, `state:NEW`, `outcome:UNKNOWN`, `generation:null` and false data/EOD
evidence. This means only that the observation has not started, never dataflow
PASS. Private host roots/`agent.lock` are allowed pre-control resources owned by
this new campaign and must be recorded in its run manifest. Require no daemon,
process ledger, native process, ring or observation journal; receiver run/log
parents stay empty and senders remain unarmed. Verify all four installed state
parents are private mode0700, including sender endpoints. Do not create missing
parents by manual repair: failed installation/precheck aborts before starting the
runner, and requires a newly generated/installed campaign identity and fresh UTC.
Preserve previously failed campaigns and evidence unchanged. The standalone
native/loader gates below remain separate requirements.

`expectations.json` derives exact record/raw/compute/output byte counts, Station
counts, integration samples, full blocks, 512-sample partial tail and exclusive UTC
ends. Its relative original-sample interval `[0,16777728)` is expected, not measured
GPU progress. For healthy COMPLETED schema-2 instances, collection additionally
retains the original SHA-bound `unpack.result`, ordered Station counts and highest
ordinals. Acceptance requires each Station's 32769 packets and final ordinal32768;
`source_sample_range` maps `[0,16777728)` with the immutable UTC/sample interval and
explicit basis `inferred_from_observed_highest`. It is not an independently
measured output timestamp or published-output frontier. Failed/aborted/manual-stop
owners are not required to provide a fabricated complete range. Schema1 behavior
is unchanged.

Build gates use `/home/user/wy/tools/cmake-3.31.12/bin/{cmake,ctest}` on both
receivers, `PKG_CONFIG_PATH=/home/user/psrdada/bin`,
`-DBUILD_RDMA_PIPELINE=ON -DUSE_CUDA=ON`,
`-DCMAKE_CUDA_COMPILER=/usr/local/cuda-12.8/bin/nvcc`,
`-DCUDAToolkit_ROOT=/usr/local/cuda-12.8`, and explicit build/install RPATHs for
`/home/user/psrdada/lib;/usr/local/cuda-12.8/lib64`.
For the capability-bearing receiver, verify transitive loader resolution, not just
direct RUNPATH: an executable `DT_RPATH` (for example via the reviewed build flag
`-DCMAKE_EXE_LINKER_FLAGS=-Wl,--disable-new-dtags`) or equivalently verified
dependency RPATHs must cover PSRDADA's CUDA dependency. Record `readelf -d`,
environment-clean `ldd` and environment-clean actual executable startup after the
exact approved capability step. No `not found` or startup loader error is allowed;
`LD_LIBRARY_PATH` alone is insufficient under secure exec. Runtime deployments
propagate `/usr/local/cuda-12.8/lib64:/home/user/psrdada/lib` for ordinary workers.
Do not change global ldconfig or use sudo as a loader workaround.

Run the existing native IPC probe gate with its explicit verified `--probe` path.
The standalone native no-input lifecycle hook requires an independently scoped
`runtime.kind=pipeline` deployment and must not consume frozen campaign resources;
if an existing isolated versioned fixture is unavailable, report that gate as
uncovered instead of inventing hand orchestration. Real GPU timing, capability
startup, no-input native hooks and 18 live runs remain server-owner gates, never
claims established by the portable fixture tests.

Compiler work is also an owned retained subprocess with a readiness deadline and
bounded log reads. Unknown liveness/reaping cannot justify releasing its claim.
Temporary observation uncertainty does not by itself kill a healthy pipeline or
renew the last confirmed state. Shared optional lifecycle JSON publication uses
exclusive temporary creation and no-replace publication.

### P3 first processed-output proof (opt-in)

Trusted host runtime configuration may set `processed_output_proof: true` for
`pipeline` (or the fixed `pipeline-fixture`). It must be a boolean; omission or
false leaves the normal GPU argv and processing unchanged. The runtime adds
`--first-output-file <private run_dir>/gpu.first-output --lifecycle-generation
<owner.generation>` to `pipeline_worker`. These two optional CLI arguments must
be supplied together; existing ready/result/metrics arguments remain compatible.

Only a successful positive-byte output-ring commit publishes this record, once
per worker invocation, for both staged and direct execution. Zero-byte closes,
failed commits, READY, elapsed time and CUDA completion do not produce proof.
Publication failure propagates as a worker processing failure. After successful
publication, subsequent blocks perform no further record construction or writes.
The schema-1 marker contains `pid`, `config_id`, `geometry_id`, `generation`,
`input_key`, `output_key`, positive integer `output_bytes`, and
`published_blocks: 1`. It uses the existing private atomic no-overwrite publisher.

During schema-2 manual graceful/force cases only, the existing health request
sets `context.require_processed_output: true`. Receiver peers return
`processed_outputs: [{owner, process_identity, proof, artifact}]`; a missing marker
is `{owner, process_identity: null, proof: null}`. Present records must be private,
regular, singly linked, bounded JSON, match the current run-directory owner,
generation, PID and compiler config/geometry/ring keys, and match the retained GPU
ledger's full live `/proc` fingerprint (including start ticks and boot ID).
Malformed, foreign, stale and substituted-process records are errors, not progress.

The runner waits at most `case_timeout_seconds` for all four current live
instances, retaining the triggering rows in `processed_output_before_stop` and
the same-named event before requesting stop. Missing proof cannot become PASS
through successful cleanup or cached-result reuse. Legacy schema-1 manual cases
retain their prior contract. This one-shot evidence is not live telemetry,
normal-completion proof, rate measurement or a P4 monitoring interface. Local
portable checks do not replace the Linux worker build, no-input hook gate, both
worker execution paths, and real four-instance P3 manual-stop server tests.

The runner records intent before effects and retains compact results, process/IPC
proof and first-failure evidence. Reused final results must match the suite identity,
case, run, repetition paths/expectations and complete retained immutable-input snapshot;
unbound older result files require a new campaign rather than implicit migration.
`--resume` reconciles and stops unfinished runs;
it never replays starts or injections and marks interrupted verification incomplete.
Cleanup cannot overwrite the test outcome. An unexpected failure stops later
repetitions of that case, including on resume; subsequent cases may proceed only
after confirmed cleanup. P3 requires the declared case order: all three `all_ready`
repetitions must PASS before any of the other five groups runs. Any normal failure,
including a cached failed result on resume, ends the entire campaign after cleanup.
A failed cleanup stops the entire campaign. Missing/skipped repetitions never PASS.
This is functional acceptance, not a throughput or real-time performance campaign.

## Pending monitoring and UI contracts

These are required boundaries for future work, not implemented live telemetry.
The one-shot P3 first-output proof above does not provide periodic progress.

- Snapshots bind observation/run/server/GPU/config identity, instance generation
  and report sequence. Counters are accepted VDIF records/bytes and successfully
  committed output blocks/bytes. Rates use deltas over one local monotonic-clock
  window; generation changes or resets restart the estimator. Receive/output
  rates each compare against their own expected boundary, not against each other.
- Input frontier is the greatest legal sample end and may cross missing data.
  Output end is the ordered published exclusive end on the original sample axis,
  including actual integration/partial coverage. CUDA completion, planned rate
  and wall time cannot replace publication. Quality counters retain units/range;
  absent or stale data is null/unknown, not zero or complete.
- Compare only the same run/time grid with fresh reports and visible status age.
  Common progress is the minimum confirmed output end of all required instances;
  a missing/stale participant makes current common progress unconfirmed. Never
  subtract monotonic clocks across hosts. Asynchronous max-minus-min has sampling
  uncertainty, not an exact synchronization guarantee.
- Distinguish bounded offset, recovered jitter, sustained lag, output stall while
  input continues, and stale reporting. Detect common input decline and growing
  zero-fill even when relative progress looks normal. Do not automatically
  restart, migrate or change configuration.
- Snapshot access must be thread-safe, bounded and opt-in; no per-packet file or
  network writes and no debug-log scraping as live truth. Test gaps, partial/EOD,
  failed commits, generation/report reordering, common input decline and enabled
  versus disabled overhead before reporting live monitoring accepted.
- Web and CLI reuse this controller for versioned config selection/upload,
  preflight, start/status and whole-observation stop. Show server/GPU/frequency,
  config identity, first error, actual/expected rates, original sample progress,
  quality and status age. Keep sample/time, sequence and cumulative record/byte
  counters integer-safe in JavaScript. Default loopback with authenticated/authorized
  access; bound uploads/paths, reject traversal, arbitrary programs/shell and
  cross-origin state changes. Credentials stay outside Observation/logs.

Output publication ends at the output ring. Future network-send completion is
a separate boundary, not downstream receipt/consumption or multi-instance merge.
Polling suffices for the first UI; an online schema editor, HA and automatic
recovery are outside this scope.
