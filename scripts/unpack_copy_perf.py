"""Fixed-host, optional perf stat collector for the unpack memory diagnostic."""
import math
import hashlib
import os
import pathlib
import select
import tempfile
import time
from subprocess import Popen, TimeoutExpired

CORE_EVENTS = ("cycles", "instructions", "mem_load_retired.l3_miss",
               "dtlb_load_misses.walk_completed", "cycle_activity.stalls_mem_any")
IMC_EVENTS = tuple("uncore_imc_%d/cas_count_%s/" % (channel, direction)
                   for channel in range(6) for direction in ("read", "write"))
PERF_TIMEOUT_MS = 30000
ACK_TIMEOUT_SECONDS = 2.0
REAP_ALLOWANCE_SECONDS = 5.0


def parse_stat(text, kind, mode):
    """Parse the observed per-CPU CSV; unavailable counters never become zero."""
    events = CORE_EVENTS if kind == "core" else IMC_EVENTS
    cpus = range(14, 20) if kind == "core" else (0, 12)
    expected = {(cpu, event) for cpu in cpus for event in events}
    active = {19} if mode == "B" else set(range(14, 19 if mode == "A" else 20))
    rows, seen = [], set()
    for line in text.splitlines():
        if not line.strip() or line in ("Events disabled", "Events enabled"):
            continue
        fields = line.split(";")
        if len(fields) != 8 or not fields[0].startswith("CPU"):
            raise ValueError("malformed perf CSV: " + line)
        cpu, raw, unit, event, runtime, percent, metric, metric_unit = fields
        cpu = int(cpu[3:])
        key = (cpu, event)
        if key not in expected or key in seen:
            raise ValueError("unexpected/duplicate perf CPU-event tuple")
        seen.add(key)
        runtime, percent = float(runtime), float(percent)
        if not math.isfinite(runtime) or runtime < 0 or not math.isfinite(percent) or not 0 <= percent <= 100:
            raise ValueError("invalid perf runtime/coverage")
        count = None if raw in ("<not counted>", "<not supported>") else float(raw)
        if count is not None and (not math.isfinite(count) or count < 0 or runtime <= 0):
            raise ValueError("invalid perf count/runtime")
        if unit != ("" if kind == "core" else "MiB"):
            raise ValueError("unexpected perf unit")
        available = count is not None and runtime > 0 and percent >= 90
        if not available and (kind == "imc" or cpu in active):
            raise ValueError("required perf counter unavailable/low coverage: CPU%d %s" % key)
        row = dict(cpu=cpu, event=event, raw_count=raw, unit=unit, count=count,
                   raw_runtime_ns=fields[4], runtime_ns=runtime,
                   raw_running_percent=fields[5], running_percent=percent,
                   metric=metric, metric_unit=metric_unit, available=available)
        if kind == "imc":
            # perf has already applied sysfs scale 6.103515625e-5 MiB/CAS (64 B).
            row["bytes"] = count * 1048576
        rows.append(row)
    if seen != expected:
        raise ValueError("missing perf CPU-event tuples")
    return rows


def summarize(rows, kind, enabled_seconds, payload_bytes):
    if kind == "imc":
        sockets = {}
        for socket, cpu in (("0", 0), ("1", 12)):
            values = {}
            for direction in ("read", "write"):
                count = sum(row["bytes"] for row in rows if row["cpu"] == cpu and
                            row["event"].endswith("cas_count_%s/" % direction))
                values[direction + "_bytes"] = count
                values[direction + "_Bps"] = count / enabled_seconds
            sockets[socket] = dict(reference_cpu=cpu, **values)
        return dict(scope="socket-wide including background; no idle subtraction", sockets=sockets)
    cpus = {}
    for cpu in range(14, 20):
        counts = {row["event"]: row["count"] if row["available"] else None
                  for row in rows if row["cpu"] == cpu}
        cycles, instructions, misses, walks, stalls = [counts[event] for event in CORE_EVENTS]
        ratio = lambda x, y: x / y if x is not None and y else None
        cpus[str(cpu)] = dict(ipc=ratio(instructions, cycles), dtlb_walks=walks,
                              l3_misses_per_GiB=ratio(misses, payload_bytes / 1073741824),
                              l3_misses_per_kinstruction=ratio(misses, instructions / 1000 if instructions else None),
                              stalls_mem_fraction_of_cycles=ratio(stalls, cycles))
    return dict(scope="per-CPU/system-wide, not TID-exclusive", cpus=cpus)


class PerfCollector:
    """Two fixed samplers; never signal a privileged process to clean it up."""
    def __init__(self, directory, stem, mode):
        self.directory, self.stem, self.mode = pathlib.Path(directory), stem, mode
        self.children, self.fds, self.logs, self.paths = [], [], [], []
        self.ack_buffers = {}
        self.record = dict(status="FAIL", cleanup="pending", samplers=[],
                           interpretation="PMU includes active-window cache/header/lifecycle work; core events are system-wide, not TID-exclusive; stalls_mem_any/cycles is a model-specific execution-stall indicator, not summed wall wait or DRAM latency; L3 retired load misses are not a global cache miss percentage; lease/queue wall waits remain separate; evidence need not identify a unique root cause")

    def start(self):
        path = pathlib.Path(tempfile.mkdtemp(prefix=self.stem + "-perf-", dir=self.directory))
        self.record["fifo_directory"] = dict(path=str(path), owner_uid=os.getuid(),
            created_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            task="unpack-copy-abc-pmu", source_thread_id="01a090fd-55d8-7b83-9ea1-1a53eaa1b952",
            purpose="private disabled perf control/ACK FIFOs", retention="remove only after every sampler is reaped")
        try:
            for kind, cpus, events in (("core", "14,15,16,17,18,19", CORE_EVENTS),
                                       ("imc", "0,12", IMC_EVENTS)):
                ctl, ack = path / (kind + "-control"), path / (kind + "-ack")
                for fifo in (ctl, ack):
                    os.mkfifo(fifo, 0o600)
                    self.paths.append(fifo)
                    # RDWR holds both ends deliberately: no blocking FIFO open,
                    # and no transient EOF before perf has opened its endpoint.
                    self.fds.append(os.open(fifo, os.O_RDWR | os.O_NONBLOCK))
                raw = self.directory / (self.stem + "." + kind + ".perf.log")
                log = raw.open("xb")  # User-open FD: no privileged -o path.
                self.logs.append(log)
                argv = ["/usr/bin/sudo", "-n", "/usr/bin/perf", "stat", "-a", "-A", "-C", cpus,
                        "-x", ";", "-e", ",".join(events), "-D", "-1", "--control",
                        "fifo:%s,%s" % (ctl, ack), "--timeout", str(PERF_TIMEOUT_MS)]
                item = dict(kind=kind, argv=argv, raw_artifact=raw.name, actions=[],
                            start_ns=time.monotonic_ns(), pid=None, exit_code=None, status="FAIL")
                self.record["samplers"].append(item)
                child = Popen(argv, stdin=None, stdout=log, stderr=log, start_new_session=True)
                self.children.append(child)
                item["pid"] = child.pid
        except Exception as error:
            self.record["error"] = "%s: %s" % (type(error).__name__, error)
            raise

    def command(self, command, native=None):
        if command not in ("enable", "disable") or len(self.children) != 2:
            raise RuntimeError("invalid/incomplete perf control state")
        pending = {}
        try:
            for index, (child, item) in enumerate(zip(self.children, self.record["samplers"])):
                expected = [] if command == "enable" else ["enable"]
                if [action["command"] for action in item["actions"]] != expected:
                    raise RuntimeError("out-of-order perf control command")
                if child.poll() is not None:
                    raise RuntimeError("perf exited before " + command)
                action = dict(command=command, request_ns=time.monotonic_ns(), ack_ns=None)
                item["actions"].append(action)
                written = os.write(self.fds[index * 2], (command + "\n").encode("ascii"))
                if written != len(command) + 1:
                    raise RuntimeError("short perf FIFO write")
                pending[self.fds[index * 2 + 1]] = (child, item, action)
            # Send BOTH requests before waiting for either ACK. A leftover NUL
            # from 'ack\n\0' is discarded even if delivered in a later read.
            deadline = time.monotonic() + ACK_TIMEOUT_SECONDS
            while pending:
                if native is not None and native.poll() is not None:
                    raise RuntimeError("native exited during perf ACK")
                if any(child.poll() is not None for child in self.children):
                    raise RuntimeError("perf exited during ACK")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("perf " + command + " ACK timeout")
                ready, _, _ = select.select(list(pending), [], [], min(0.02, remaining))
                for fd in ready:
                    buffer = self.ack_buffers.get(fd, b"") + os.read(fd, 4096)
                    buffer = buffer.lstrip(b"\0")
                    if len(buffer) > 4096:
                        raise ValueError("oversized perf ACK")
                    if b"\n" in buffer:
                        line, buffer = buffer.split(b"\n", 1)
                        if line != b"ack" or buffer.strip(b"\0"):
                            raise ValueError("malformed/unsolicited perf ACK")
                        _, item, action = pending.pop(fd)
                        action["ack_ns"] = time.monotonic_ns()
                        if command == "disable":
                            enable, disable = item["actions"]
                            lower = disable["request_ns"] - enable["ack_ns"]
                            upper = disable["ack_ns"] - enable["request_ns"]
                            item["window"] = dict(minimum_ns=lower, maximum_ns=upper,
                                midpoint_ns=(lower + upper) / 2, uncertainty_ns=(upper - lower) / 2,
                                note="actual enable/disable occurs within request/ACK envelopes; rates use enabled-window midpoint, not perf lifetime/native elapsed/counter runtime")
                    self.ack_buffers[fd] = buffer
        except Exception as error:
            self.record["error"] = "%s: %s" % (type(error).__name__, error)
            raise

    def finish(self, native_result):
        """Bounded internal-timeout reap, including all partial/error paths."""
        clean = True
        io = self.record["cleanup_io"] = dict(closed_logs=[], closed_fds=[], removed_fifos=[],
                                             directory_removed=False, errors=[])
        for child, item in zip(self.children, self.record["samplers"]):
            deadline = item["start_ns"] / 1e9 + PERF_TIMEOUT_MS / 1000 + REAP_ALLOWANCE_SECONDS
            try:
                item["exit_code"] = child.wait(timeout=max(0, deadline - time.monotonic()))
                item["reaped_ns"] = time.monotonic_ns()
                if item["reaped_ns"] - item["start_ns"] < PERF_TIMEOUT_MS * 1000000:
                    item["error"] = "perf exited before its internal timeout"
            except TimeoutExpired:
                item["error"] = "perf internal-timeout reap unconfirmed; no privileged signal attempted"
                clean = False
            except OSError as error:
                item["error"] = "perf reap unconfirmed: %s: %s" % (type(error).__name__, error)
                clean = False
        for log in self.logs:
            try:
                log.close()
                io["closed_logs"].append(str(log.name))
            except OSError as error:
                io["errors"].append(dict(operation="close_log", target=str(log.name), error=str(error)))
        for fd in self.fds:
            try:
                os.close(fd)
                io["closed_fds"].append(fd)
            except OSError as error:
                io["errors"].append(dict(operation="close_fd", target=fd, error=str(error)))
        if clean:
            for path in self.paths:
                try:
                    path.unlink()
                    io["removed_fifos"].append(str(path))
                except OSError as error:
                    io["errors"].append(dict(operation="unlink_fifo", target=str(path), error=str(error)))
            if "fifo_directory" in self.record:
                path = pathlib.Path(self.record["fifo_directory"]["path"])
                try:
                    path.rmdir()
                    io["directory_removed"] = True
                except OSError as error:
                    io["errors"].append(dict(operation="remove_directory", target=str(path), error=str(error)))
        self.record["cleanup"] = ("unconfirmed; FIFOs retained" if not clean else
                                  "reaped; partial I/O cleanup" if io["errors"] else "reaped; FIFOs removed")
        for item in self.record["samplers"]:
            raw = self.directory / item["raw_artifact"]
            item["raw_sha256"] = None
            item["raw_immutable"] = item["exit_code"] is not None
            try:
                item["raw_sha256"] = hashlib.sha256(raw.read_bytes()).hexdigest()
                if item.get("error") or item["exit_code"] != 0:
                    raise ValueError(item.get("error", "nonzero/unconfirmed perf exit"))
                if native_result is None or "window" not in item:
                    raise ValueError("native measurement/perf window incomplete")
                measured_ns = native_result["measured_ns"]
                window = item["window"]
                if any(abs(window[key] - measured_ns) > measured_ns * 0.05
                       for key in ("minimum_ns", "maximum_ns")) or window["minimum_ns"] <= 0:
                    raise ValueError("perf enabled-window envelope differs from native measurement by >5%")
                item["counters"] = parse_stat(raw.read_text(), item["kind"], self.mode)
                item["derived"] = summarize(item["counters"], item["kind"], window["midpoint_ns"] / 1e9,
                                             native_result["payload_bytes"])
                item["status"] = "PASS"
            except (ValueError, KeyError, OSError) as error:
                item["error"] = str(error)
        if (clean and not io["errors"] and len(self.record["samplers"]) == 2 and "error" not in self.record and
                all(item["status"] == "PASS" for item in self.record["samplers"])):
            self.record["status"] = "PASS"
        return self.record
