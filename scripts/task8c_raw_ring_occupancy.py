#!/usr/bin/env python3
"""Sample the campaign-owned raw DADA ring without acquiring a reader slot."""

import argparse
import json
import os
from pathlib import Path
import re
import resource
import signal
import subprocess
import sys
import time

from unpack_direct_ipc import LinuxPlatform


DBMETRIC = "/home/user/psrdada/bin/dada_dbmetric"
DBMETRIC_SHA256 = "f9c69bdfea4ed935b04539676679e676db7799643c9ae190ce2305d38cd3c0cd"
RAW_KEY = "00d2"
RAW_BLOCKS = 16
NS_PER_SECOND = 1_000_000_000

NUMA1_FILE_FIELDS = {
    "active_file": "Active(file)",
    "inactive_file": "Inactive(file)",
    "mapped": "Mapped",
    "dirty": "Dirty",
    "writeback": "Writeback",
}


def probe_memory():
    meminfo = Path("/sys/devices/system/node/node1/meminfo").read_text()
    match = re.search(r"(?m)^Node 1 MemFree:\s+([0-9]+) kB$", meminfo)
    if match is None:
        raise ValueError("NUMA1 MemFree field is missing")
    page_bytes = os.sysconf("SC_PAGE_SIZE")
    shm_rows = Path("/proc/sysvipc/shm").read_text().splitlines()
    size_column = shm_rows[0].split().index("size")
    used_pages = sum((int(row.split()[size_column]) + page_bytes - 1) // page_bytes
                     for row in shm_rows[1:] if row.strip())
    file_evidence = {}
    for name, label in NUMA1_FILE_FIELDS.items():
        row = re.search(rf"(?m)^Node 1 {re.escape(label)}:\s+([0-9]+) kB$", meminfo)
        if row is not None:
            file_evidence[f"numa1_{name}_bytes"] = int(row[1]) * 1024
    return {
        "numa1_free_bytes": int(match[1]) * 1024,
        **file_evidence,
        "shmmax_bytes": int(Path("/proc/sys/kernel/shmmax").read_text()),
        "memlock_bytes": resource.getrlimit(resource.RLIMIT_MEMLOCK)[0],
        "page_bytes": page_bytes,
        "shm_remaining_pages": int(Path("/proc/sys/kernel/shmall").read_text()) - used_pages,
        "shm_remaining_segments": (int(Path("/proc/sys/kernel/shmmni").read_text())
                                   - len(shm_rows[1:])),
    }


def validate_memory(observed, raw_block_bytes, compute_block_bytes, *,
                    raw_blocks=16, compute_blocks=48, allow_file_cache=False):
    if any(type(observed[key]) is not int for key in
           ("numa1_free_bytes", "shmmax_bytes", "memlock_bytes")):
        raise ValueError("invalid qtp4 memory evidence")
    page_bytes = observed.get("page_bytes", 4096)
    if any(type(value) is not int or value <= 0 for value in
           (page_bytes, raw_blocks, compute_blocks, raw_block_bytes, compute_block_bytes)):
        raise ValueError("invalid qtp4 ring memory geometry")
    for name in ("shm_remaining_pages", "shm_remaining_segments"):
        if name in observed and type(observed[name]) is not int:
            raise ValueError("invalid qtp4 shared-memory evidence")
    data_bytes = raw_blocks * raw_block_bytes + compute_blocks * compute_block_bytes
    # One base page per control segment on each of the supported layouts.
    metadata_pages = 2 * (8 * ((4096 + page_bytes - 1) // page_bytes) + 2)
    required_pages = (raw_blocks * ((raw_block_bytes + page_bytes - 1) // page_bytes)
                      + compute_blocks * ((compute_block_bytes + page_bytes - 1) // page_bytes)
                      + metadata_pages)
    required_segments = raw_blocks + compute_blocks + 20
    headroom = max(256 * (1 << 20), data_bytes // 10)
    required_bytes = required_pages * page_bytes + headroom
    available_bytes = observed["numa1_free_bytes"]
    file_credit = 0
    if allow_file_cache and available_bytes < required_bytes:
        cache = {name: observed.get(f"numa1_{name}_bytes") for name in NUMA1_FILE_FIELDS}
        if any(type(value) is not int or value < 0 for value in cache.values()):
            raise ValueError("missing or invalid NUMA1 file-cache evidence")
        # This is an allocation estimate, not a guarantee. Discount active
        # pages and exclude mapped pages and pages that may require writeback.
        file_credit = max(0, cache["inactive_file"] + cache["active_file"] // 2
                          - cache["mapped"] - cache["dirty"] - cache["writeback"])
        available_bytes += file_credit
    if (available_bytes < required_bytes
            or observed["shmmax_bytes"] < max(raw_block_bytes, compute_block_bytes)
            or (observed["memlock_bytes"] != -1
                and observed["memlock_bytes"] < required_bytes)
            or observed.get("shm_remaining_pages", required_pages) < required_pages
            or observed.get("shm_remaining_segments", required_segments) < required_segments):
        raise ValueError("insufficient qtp4 NUMA1/SHM/memlock capacity for requested rings")
    return dict(observed, data_ring_bytes=data_bytes, reserved_headroom_bytes=headroom,
                required_bytes=required_bytes, shm_required_pages=required_pages,
                shm_required_segments=required_segments,
                numa1_file_cache_credit_bytes=file_credit,
                numa1_estimated_capacity_bytes=available_bytes)


class SnapshotSkew(ValueError):
    """The unlocked probe saw read and write counters at different instants."""


def parse_snapshot(stderr, blocks):
    text = stderr.strip()
    if not re.fullmatch(r"[0-9]+(?:,[0-9]+){9}", text):
        raise ValueError("invalid dada_dbmetric CSV")
    total, full, clear, written, read, *_ = map(int, text.split(","))
    if total != blocks or full > total or clear > total:
        raise ValueError("dada_dbmetric data-ring geometry/counters mismatch")
    if read > written:
        raise SnapshotSkew("dada_dbmetric observed read after captured write")
    return dict(full_blocks=full, clear_blocks=clear,
                written_blocks=written, read_blocks=read)


def read_snapshot(identity, current_identity, probe, blocks):
    if current_identity() != identity:
        raise ValueError("raw ring identity changed before sampling")
    result = probe()
    if current_identity() != identity:
        raise ValueError("raw ring identity changed during sampling")
    if result.returncode or result.stdout.strip():
        raise ValueError("dada_dbmetric failed or returned unexpected stdout")
    return parse_snapshot(result.stderr, blocks)


def read_stable_sample(identity, current_identity, probe, blocks):
    for discarded in range(3):
        try:
            return read_snapshot(identity, current_identity, probe, blocks), discarded
        except SnapshotSkew:
            pass
    return None, 3


def summarize(samples, duration, blocks, *, complete=True):
    if not isinstance(samples, list) or len(samples) < (max(2, duration / 2) if complete else 1):
        raise ValueError("not enough raw occupancy samples")
    previous = None
    for sample in samples:
        for key in ("timestamp_ns", "full_blocks", "clear_blocks",
                    "written_blocks", "read_blocks"):
            if type(sample.get(key)) is not int or sample[key] < 0:
                raise ValueError("invalid raw occupancy sample")
        if (sample["written_blocks"] <= 0
                or sample["read_blocks"] > sample["written_blocks"]
                or max(sample["full_blocks"], sample["clear_blocks"]) > blocks):
            raise ValueError("raw occupancy sample is outside the data window")
        if previous is not None:
            gap = sample["timestamp_ns"] - previous["timestamp_ns"]
            if gap <= 0 or (complete and gap > 3 * NS_PER_SECOND) or any(
                sample[key] < previous[key] for key in ("written_blocks", "read_blocks")
            ):
                raise ValueError("raw occupancy samples have a gap or counter reset")
        previous = sample
    active_span_ns = samples[-1]["timestamp_ns"] - samples[0]["timestamp_ns"]
    if complete and (active_span_ns < max(1, duration - 5) * NS_PER_SECOND
                     or samples[-1]["written_blocks"] == samples[0]["written_blocks"]):
        raise ValueError("raw occupancy samples do not cover the active transfer")
    return dict(method="dada_dbmetric_sampled_full_blocks", key=RAW_KEY,
                ring_blocks=blocks, sample_interval_ns=NS_PER_SECOND, complete=complete,
                sample_count=len(samples), active_span_ns=active_span_ns,
                sampled_full_blocks_max=max(s["full_blocks"] for s in samples),
                samples=samples)


def owned_identity(run_dir):
    creator = int((run_dir / "raw-ring.child.pid").read_text())
    if not (run_dir / "raw-ring.created").is_file():
        raise ValueError("raw-ring creation marker missing")
    row = LinuxPlatform._objects().get(("shm", int(RAW_KEY, 16)))
    if (row is None or row["uid"] != os.getuid()
            or row["cuid"] != os.getuid() or row["cpid"] != creator):
        raise ValueError("raw ring identity does not match the task's producer")
    return (row["shmid"], row["cpid"], row["ctime"], row["uid"], row["size"])


def main():
    if sys.argv[1:] == ["--probe-memory"]:
        print(json.dumps(probe_memory()))
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("duration", type=float)
    parser.add_argument("--blocks", type=int, choices=(RAW_BLOCKS, 74), default=RAW_BLOCKS)
    args = parser.parse_args()
    run_dir = args.run_dir
    stop = run_dir / "raw-occupancy.stop"
    evidence = run_dir / "raw-ring-occupancy.json"
    partial = run_dir / "raw-ring-occupancy.partial.json"
    samples = []
    discarded_skewed_samples = 0
    interrupted = False

    def request_stop(_signum, _frame):
        nonlocal interrupted
        interrupted = True

    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, request_stop)
    try:
        identity = owned_identity(run_dir)

        def store(path, complete):
            payload = summarize(samples, args.duration, args.blocks, complete=complete)
            payload["sysv_identity"] = list(identity)
            payload["discarded_skewed_samples"] = discarded_skewed_samples
            temporary = path.with_suffix(".tmp")
            temporary.write_text(json.dumps(payload, separators=(",", ":")) + "\n")
            temporary.replace(path)

        deadline = time.monotonic() + 900
        while not interrupted and not stop.is_file():
            if time.monotonic() > deadline:
                raise ValueError("raw occupancy sampling deadline exceeded")
            sample, discarded = read_stable_sample(
                identity, lambda: owned_identity(run_dir),
                lambda: subprocess.run([DBMETRIC, "-k", RAW_KEY],
                                       capture_output=True, text=True, timeout=2),
                args.blocks,
            )
            discarded_skewed_samples += discarded
            if sample is not None and sample["written_blocks"] > 0:
                samples.append(dict(sample, timestamp_ns=time.time_ns()))
                store(partial, False)
            if sample is not None:
                (run_dir / "raw-occupancy.ready").touch()
            time.sleep(1)
        if interrupted:
            return 1
        store(evidence, True)
    except (OSError, ValueError, subprocess.TimeoutExpired) as error:
        print(f"raw ring sampling: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
