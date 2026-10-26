#!/usr/bin/env python3
"""Local-on-target Linux A/B/C memory diagnostic, not DADA acceptance."""
import argparse
import hashlib
import json
import math
import os
import pathlib
import selectors
import signal
import statistics
import subprocess
import sys
import time

from unpack_copy_perf import PerfCollector

CORES = list(range(14, 20)) + list(range(38, 44))


def parse_task_stat(text):
    left, right = text.find("("), text.rfind(")")
    fields = text[right + 1:].split()
    if left < 1 or right < left or len(fields) < 20:
        raise ValueError("malformed task stat")
    return dict(tid=int(text[:left]), comm=text[left + 1:right],
                utime=int(fields[11]), stime=int(fields[12]), starttime=int(fields[19]))


def parse_cpu_list(text):
    result = []
    for part in text.strip().split(","):
        ends = [int(x) for x in part.split("-")]
        if len(ends) not in (1, 2) or min(ends) < 0 or ends[0] > ends[-1]:
            raise ValueError("invalid CPU list")
        result.extend(range(ends[0], ends[-1] + 1))
    return sorted(set(result))


def role_for(affinity, mode):
    roles = {14: "coordinator", 19: "writer"}
    roles.update({cpu: "worker_%d" % (cpu - 15) for cpu in range(15, 19)})
    return roles.get(affinity[0], "unknown") if len(affinity) == 1 else "unknown"


def cpu_delta(before, after):
    delta = [y - x for x, y in zip(before[:8], after[:8])]
    if len(delta) != 8 or min(delta) < 0 or sum(delta) <= 0:
        raise ValueError("invalid/reset CPU tick interval")
    total = sum(delta)  # guest and guest_nice already included in user/nice.
    return dict(total_ticks=total, busy_percent=100.0 * (total - delta[3] - delta[4]) / total,
                iowait_percent=100.0 * delta[4] / total)


def parse_numa_maps(text):
    result = dict(node_pages={}, policy_mappings={})
    for line in text.splitlines():
        fields = line.split()
        if len(fields) < 2:
            raise ValueError("malformed numa_maps")
        policy = fields[1]
        result["policy_mappings"][policy] = result["policy_mappings"].get(policy, 0) + 1
        for field in fields[2:]:
            key, _, value = field.partition("=")
            if key.startswith("N") and key[1:].isdigit():
                result["node_pages"][key] = result["node_pages"].get(key, 0) + int(value)
    return result


def numa_summary(pid):
    return parse_numa_maps((pathlib.Path("/proc") / str(pid) / "numa_maps").read_text())


def snapshot(pid, mode, phase):
    result = dict(monotonic_ns=time.monotonic_ns(), phase=phase, pid=pid,
                  cores={}, tasks={}, unavailable=[])
    for line in pathlib.Path("/proc/stat").read_text().splitlines():
        fields = line.split()
        if fields and fields[0] in {"cpu%d" % cpu for cpu in CORES}:
            result["cores"][fields[0]] = [int(x) for x in fields[1:]]
    try:
        paths = sorted((pathlib.Path("/proc") / str(pid) / "task").iterdir())
    except FileNotFoundError:
        paths = []
        result["unavailable"].append("process exited")
    for path in paths:
        try:
            task = parse_task_stat((path / "stat").read_text())
            status = dict(line.split(":", 1) for line in (path / "status").read_text().splitlines())
            task["affinity"] = parse_cpu_list(status["Cpus_allowed_list"])
            task["role"] = role_for(task["affinity"], mode)
            result["tasks"][path.name] = task
        except FileNotFoundError:
            result["unavailable"].append(path.name)
    return result


def thread_coverage(series, hz):
    identities = {(tid, task["starttime"]) for point in series
                  for tid, task in point["tasks"].items()}
    output = []
    for tid, starttime in sorted(identities):
        seen = [(p["monotonic_ns"], p["tasks"][tid]) for p in series
                if tid in p["tasks"] and p["tasks"][tid]["starttime"] == starttime]
        first_ns, first = seen[0]
        last_ns, last = seen[-1]
        complete = (first_ns == series[0]["monotonic_ns"] and
                    last_ns == series[-1]["monotonic_ns"] and
                    all(t["affinity"] == first["affinity"] for _, t in seen))
        elapsed = (last_ns - first_ns) / 1e9
        ticks = last["utime"] + last["stime"] - first["utime"] - first["stime"]
        output.append(dict(tid=int(tid), starttime=starttime, role=first["role"],
                           affinity=first["affinity"], coverage="complete" if complete else "partial",
                           observed_ns=max(0, last_ns - first_ns), observed_ticks=ticks,
                           cpu_percent=100.0 * ticks / hz / elapsed if complete and elapsed > 0 else None))
    return output


def validate_result(result, mode):
    required = ("mode", "correctness", "blocks", "payload_bytes", "measured_ns",
                "engine_copy_bytes", "writer_copy_bytes", "missing_packets", "zero_bytes",
                "engine_copy_phase_wall_ns", "writer_copy_ns", "initialization_ns", "header_regeneration_ns",
                "batch_lifecycle_ns", "engine_parse_phase_wall_ns", "worker_copy_sum_ns", "engine_service_ns",
                "lease_wait_ns", "writer_commit_ns", "writer_acquire_wait_ns", "enqueue_wait_ns",
                "queue_high_watermark", "queue_capacity", "release_count", "wrap_views")
    if not isinstance(result, dict) or any(key not in result for key in required + ("geometry", "workers")):
        raise ValueError("missing native result fields")
    if mode not in ("A", "B", "C") or result["mode"] != mode or result["correctness"] is not True:
        raise ValueError("native mode/correctness mismatch")
    for key in required[2:]:
        if type(result[key]) is not int or result[key] < 0:
            raise ValueError("invalid native counter: " + key)
    if (not result["blocks"] or result["blocks"] % 96 or not result["measured_ns"] or
            result["payload_bytes"] != result["blocks"] * 49946624 or
            result["missing_packets"] or result["zero_bytes"] or
            result["engine_copy_bytes"] != (result["payload_bytes"] if mode != "B" else 0) or
            result["writer_copy_bytes"] != (result["payload_bytes"] if mode != "A" else 0)):
        raise ValueError("inconsistent native accounting")
    geometry = dict(A=469, F=4, P=1, packet_samples=512, record_bytes=4128, groups_per_block=26,
                    raw_block_bytes=50336832, raw_blocks=16, window_bytes=1648238592, window_groups=858,
                    compute_block_bytes=49946624, compute_blocks=8, numa_requested_node=1, B_first_slot_offset=1)
    if result["geometry"] != geometry or any(type(value) is not int for value in result["geometry"].values()):
        raise ValueError("native geometry mismatch")
    blocks = result["blocks"]
    if (result["release_count"] != (blocks if mode != "B" else 0) or
            result["wrap_views"] != (blocks // 33 if mode == "B" else 0) or
            result["queue_capacity"] != (33 if mode == "C" else 0) or
            (mode == "C" and not 1 <= result["queue_high_watermark"] <= 33) or
            (mode != "C" and (result["queue_high_watermark"] or result["enqueue_wait_ns"]))):
        raise ValueError("native lease/wrap/queue mismatch")
    inactive = ("engine_parse_phase_wall_ns", "worker_copy_sum_ns", "engine_service_ns",
                "header_regeneration_ns", "lease_wait_ns") if mode == "B" else ()
    if mode == "A":
        inactive += ("writer_commit_ns", "writer_acquire_wait_ns")
    if any(result[key] for key in inactive):
        raise ValueError("inactive native stage has counters")
    if not result["initialization_ns"] or (mode != "B" and any(not result[key] for key in
            ("header_regeneration_ns", "engine_parse_phase_wall_ns", "engine_service_ns"))):
        raise ValueError("missing active native stage timing")
    workers = result["workers"]
    if not isinstance(workers, list) or len(workers) != (0 if mode == "B" else 4):
        raise ValueError("native worker count mismatch")
    for index, worker in enumerate(workers):
        keys = ("cpu", "copy_bytes", "copy_ns", "parse_ns", "copy_samples", "parse_samples")
        if (not isinstance(worker, dict) or any(type(worker.get(key)) is not int or worker[key] < 0 for key in keys) or
                worker["cpu"] != 15 + index or worker["copy_samples"] != blocks or worker["parse_samples"] != blocks or
                not worker["copy_ns"] or not worker["parse_ns"] or
                worker["copy_bytes"] != (12194 * (index + 1) // 4 - 12194 * index // 4) * 4096 * blocks):
            raise ValueError("native worker counters mismatch")
    if (sum(worker["copy_bytes"] for worker in workers) != result["engine_copy_bytes"] or
            sum(worker["copy_ns"] for worker in workers) != result["worker_copy_sum_ns"]):
        raise ValueError("native worker aggregate mismatch")
    for prefix, byte_key, ns_key in (("engine_copy", "engine_copy_bytes", "engine_copy_phase_wall_ns"),
                                     ("writer_copy", "writer_copy_bytes", "writer_copy_ns"),
                                     ("payload", "payload_bytes", "measured_ns")):
        rate = result.get(prefix + "_GBps")
        ns, count = result[ns_key], result[byte_key]
        if (type(rate) not in (int, float) or not math.isfinite(rate) or rate < 0 or
                (count > 0 and ns <= 0) or (count == 0 and ns != 0) or
                not math.isclose(rate, count / ns if ns else 0, rel_tol=1e-5)):
            raise ValueError("invalid native stage rate/timer: " + prefix)


def validate_suite(runs):
    expected = {(mode, repetition) for mode in "ABC" for repetition in (1, 2, 3)}
    actual = [(r["mode"], r["repetition"]) for r in runs]
    if len(actual) != 9 or set(actual) != expected:
        raise ValueError("suite requires exactly A/B/C x three independent repetitions")
    if any(r["exit_code"] != 0 or r["result"]["correctness"] is not True for r in runs):
        raise ValueError("failed suite member")


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run_one(binary, mode, repetition, directory, timeout, seconds, identity,
            launch_prefix=("/usr/bin/numactl", "--membind=1"), perf_stat=False):
    # Parent/collector stays off measured CPUs and their SMT siblings. Native
    # explicitly rebinds its own coordinator and workers after exec.
    argv = list(launch_prefix) + [str(binary), "--mode", mode, "--seconds", str(seconds), "--monitor"]
    record = dict(mode=mode, repetition=repetition, argv=argv, identity=identity,
                  cpu_series=[], native_boundaries=[], exit_code=None, cleanup="pending", result=None,
                  cpu_boundary_note="proc snapshots bracket go/ack; CPU percent uses observed snapshot interval, not native measured_ns; coordinator includes separately timed benchmark header/lifecycle work")
    log_path = directory / ("%s%d.log" % (mode, repetition))
    proc, collector, selector = None, None, None
    if perf_stat:
        record.update(native_status="NOT_COMPLETED", perf=dict(status="FAIL", cleanup="not_started"))
    try:
        with log_path.open("x") as log:
            proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                    stderr=log, start_new_session=True)
            record["pid"] = proc.pid
            selector = selectors.DefaultSelector()
            selector.register(proc.stdout, selectors.EVENT_READ)
            deadline, next_sample = time.monotonic() + timeout, 0.0
            phase, events, buffer = "initialization", [], b""
            while True:
                now = time.monotonic()
                if now >= deadline:
                    raise TimeoutError("native wall timeout")
                if now >= next_sample:
                    record["cpu_series"].append(snapshot(proc.pid, mode, phase))
                    next_sample = now + 1.0
                ready = selector.select(min(0.1, max(0, next_sample - now)))
                if ready:
                    chunk = os.read(proc.stdout.fileno(), 65536)
                    if not chunk:
                        if buffer:
                            raise ValueError("unterminated native JSON")
                        break
                    buffer += chunk
                    if len(buffer) > 65536:
                        raise ValueError("oversized native output")
                    while b"\n" in buffer:
                        line, buffer = buffer.split(b"\n", 1)
                        log.write(line.decode("utf-8") + "\n")
                        log.flush()
                        event = json.loads(line)
                        kind = event.get("event")
                        expected = ["ready", "measure_end", "result"]
                        if len(events) >= 3 or kind != expected[len(events)]:
                            raise ValueError("duplicate/out-of-order native event")
                        events.append(kind)
                        if kind != "result":
                            record["native_boundaries"].append(event)
                        if kind == "ready":
                            phase = "measured"
                            record["numa_at_ready"] = numa_summary(proc.pid)
                            record["cpu_series"].append(snapshot(proc.pid, mode, "measure_begin_boundary"))
                            if perf_stat:
                                collector = PerfCollector(directory, "%s%d" % (mode, repetition), mode)
                                collector.start()
                                collector.command("enable", native=proc)
                            proc.stdin.write(b"go\n")
                            proc.stdin.flush()
                        elif kind == "measure_end":
                            if collector is not None:
                                collector.command("disable", native=proc)
                            record["cpu_series"].append(snapshot(proc.pid, mode, "measure_end_boundary"))
                            phase = "postcheck"
                            proc.stdin.write(b"ack\n")
                            proc.stdin.flush()
                        else:
                            record["result"] = event["result"]
                if proc.poll() is not None and not ready:
                    # Read EOF in the next selector iteration, never discard a final result.
                    continue
            selector.close()
            record["exit_code"] = proc.wait(timeout=max(0.01, deadline - time.monotonic()))
            if events != ["ready", "measure_end", "result"] or record["exit_code"] != 0:
                raise ValueError("native exited without one complete successful result")
            validate_result(record["result"], mode)
            if perf_stat:
                record["native_status"] = "PASS"
            measured = [p for p in record["cpu_series"] if p["phase"].startswith("measure")]
            record["thread_cpu"] = thread_coverage(measured, os.sysconf("SC_CLK_TCK"))
            record["core_intervals"] = []
            for before, after in zip(measured, measured[1:]):
                deltas = {}
                for core in before["cores"].keys() & after["cores"].keys():
                    try:
                        deltas[core] = cpu_delta(before["cores"][core], after["cores"][core])
                    except ValueError:
                        deltas[core] = None
                record["core_intervals"].append(dict(begin_ns=before["monotonic_ns"],
                                                      end_ns=after["monotonic_ns"], cores=deltas))
    except Exception as error:
        record["error"] = "%s: %s" % (type(error).__name__, error)
    finally:
        if selector is not None:
            selector.close()
        if proc is not None:
            if proc.poll() is None:  # Unreaped PID cannot be reused while ownership is checked.
                try:
                    if os.getpgid(proc.pid) == proc.pid and os.getsid(proc.pid) == proc.pid:
                        os.killpg(proc.pid, signal.SIGKILL)
                    else:
                        proc.kill()  # Fixed native peer does not fork or change its session.
                except ProcessLookupError:
                    pass
            record["exit_code"] = proc.wait()
            proc.stdin.close()
            proc.stdout.close()
        if collector is not None:
            try:
                record["perf"] = collector.finish(record["result"] if record["native_status"] == "PASS" else None)
            except Exception as error:
                # Preserve acquired PID/argv/window/cleanup evidence even if a
                # future finalizer failure escapes its per-operation handling.
                record["perf"] = collector.record
                record["perf"].update(status="FAIL", finalization_error="%s: %s" % (type(error).__name__, error))
                if record["perf"]["cleanup"] == "pending":
                    record["perf"]["cleanup"] = "unconfirmed; finalization failed"
            if record["perf"]["status"] != "PASS":
                record.setdefault("error", "PMU monitoring failed; see perf sampler status/errors")
        elif perf_stat:
            record["perf"]["error"] = "native did not reach perf startup"
        record["cleanup"] = "owned_process_group_reaped; native_IPC_RMID_mappings_kernel_detach_on_exit"
        record["log_sha256"] = sha256(log_path)
        (directory / ("%s%d.json" % (mode, repetition))).write_text(json.dumps(record, separators=(",", ":")) + "\n")
    if "error" in record:
        raise RuntimeError(record["error"])
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=pathlib.Path)
    parser.add_argument("--source-manifest", required=True, type=pathlib.Path)
    parser.add_argument("--source-manifest-sha256", required=True)
    parser.add_argument("--output", required=True, type=pathlib.Path)
    parser.add_argument("--seconds", type=float, default=6.0)
    parser.add_argument("--timeout", type=float, default=120.0)
    parser.add_argument("--perf-stat", action="store_true", help="optional fixed-host bounded sudo perf stat PMU diagnostic")
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("actual execution requires Linux /proc and affinity")
    if not args.binary.is_absolute() or not args.binary.is_file() or not os.access(args.binary, os.X_OK):
        parser.error("--binary must be an explicit absolute executable path")
    if not math.isfinite(args.seconds) or not 1 <= args.seconds <= 10 or not math.isfinite(args.timeout) or args.timeout < 30:
        parser.error("seconds must be 1..10, wall timeout at least 30 seconds")
    binary = args.binary.resolve(strict=True)
    manifest = args.source_manifest.resolve(strict=True)
    if sha256(manifest) != args.source_manifest_sha256:
        parser.error("source manifest SHA256 mismatch")
    allowed = os.sched_getaffinity(0) - set(CORES)
    if not allowed:
        parser.error("no collector CPU outside measured cores/siblings")
    os.sched_setaffinity(0, {min(allowed)})
    identity = dict(binary=str(binary), binary_directory=str(binary.parent), binary_sha256=sha256(binary),
                    source_manifest=str(manifest), source_manifest_sha256=sha256(manifest))
    args.output.mkdir(parents=True, exist_ok=False)
    summary = dict(schema_version=1, kind="memory_path_not_psrdada_acceptance", host=os.uname().nodename,
                   created_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                   task="unpack-copy-abc", source_thread_id="01a090fd-55d8-7b83-9ea1-1a53eaa1b952",
                   purpose="bounded copy A/B/C", retention="retain compact JSON and one raw log per run",
                   collector_cpu=min(allowed), clk_tck=os.sysconf("SC_CLK_TCK"),
                   htop_cpu_numbering="OS CPU + 1", identity=identity, runs=[], status="FAIL")
    try:
        for mode in "ABC":
            for repetition in (1, 2, 3):
                summary["current_run"] = "%s%d" % (mode, repetition)
                if sha256(binary) != identity["binary_sha256"] or sha256(manifest) != identity["source_manifest_sha256"]:
                    raise ValueError("binary/source identity changed during suite")
                run = run_one(binary, mode, repetition, args.output, args.timeout, args.seconds, identity,
                              perf_stat=args.perf_stat)
                summary["runs"].append(dict(mode=mode, repetition=repetition, exit_code=run["exit_code"],
                                            result=run["result"], artifact="%s%d.json" % (mode, repetition)))
        validate_suite(summary["runs"])
        summary["aggregate"] = {mode: {key: dict(mean=statistics.mean(values), minimum=min(values), maximum=max(values))
                                       for key in ("engine_copy_GBps", "writer_copy_GBps", "payload_GBps")
                                       for values in [[r["result"][key] for r in summary["runs"] if r["mode"] == mode]]}
                                for mode in "ABC"}
        summary["status"] = "PASS"
    except Exception as error:
        summary["error"] = str(error)
    finally:
        (args.output / "suite.json").write_text(json.dumps(summary, separators=(",", ":")) + "\n")
    return 0 if summary["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
