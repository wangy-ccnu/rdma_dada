#!/usr/bin/env python3

import importlib.util
import copy
from contextlib import contextmanager
import dataclasses
import hashlib
import io
import json
import math
import pathlib
import shlex
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock


SCRIPT = pathlib.Path(__file__).parents[1] / "scripts" / "task8c_rate_point.py"
SMALL_MULTI_STATION_CONFIG = (
    SCRIPT.parents[1] / "config" / "testing" / "multi-station-sender-small.json"
)
PRODUCTION_MULTI_STATION_CONFIG = (
    SCRIPT.parents[1]
    / "config"
    / "testing"
    / "multi-station-sender-production.json"
)
sys.path.insert(0, str(SCRIPT.parent))
sys.path.insert(0, str(SCRIPT.parents[1]))
SPEC = importlib.util.spec_from_file_location("task8c_rate_point", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = MODULE
SPEC.loader.exec_module(MODULE)


def make_plan(
    aggregate_gbps=1.0,
    duration_seconds=10.0,
    batch_packets=16,
    compute_consumer="dbdisk",
    raw_ring_blocks=8,
    compute_ring_blocks=8,
    pipeline_stage="full",
    cuda_pipeline_mode=None,
    cuda_inflight_blocks=1,
):
    per_station = aggregate_gbps / 2.0
    group_count = math.ceil(
        per_station * 1_000_000_000 * duration_seconds / 8.0 / 4128
    )
    source = {
        "observation": {
            "station_ids": [101, 102],
            "first_channel_id": 100,
            "nchan": 2,
            "npol": 2,
            "sample_interval_ps": 1000000,
        },
        "wire": {"samples_per_packet": 512},
        "receiver": {
            "device": "mlx5_0",
            "destination_mac": "98:03:9b:aa:99:d8",
            "destination_ip": "174.0.1.111",
            "destination_port": 1000,
        },
        "rings": {"raw_key": "0x00d2", "compute_key": "0x00d4", "output_key": "0x00d6"},
        "processing": {
            "backend": "CUDA",
            "cuda_device": 0,
            "run_once": True,
            "conversion": {"scale": "0.0078125"},
            "modules": [{
                "type": "beamform",
                "weights_file": "/tmp/weights.npy",
                "weights_order": "FPAB2",
                "weights_id": "campaign-test",
                "weights_scale": "0.5",
                "compute_mode": "FP32",
            }],
            "output": {"sample_format": "AUTO"},
        },
    }
    if cuda_pipeline_mode is not None:
        source["processing"]["cuda_pipeline"] = {
            "mode": cuda_pipeline_mode,
            "inflight_blocks": cuda_inflight_blocks,
        }
    resolved = {
        "schema_version": 1,
        "config_id": "a" * 64,
        "geometry_id": "b" * 64,
        "output_contract": {
            "data_stage": "BEAMFORMED",
            "order": "TFPB",
            "sample_format": "CF32",
        },
        "source_json": json.dumps(source),
        "resolved": {
            "expected_groups": group_count,
            "group_period_ps": 512000000,
            "group_start_reference_epoch": 53,
            "group_start_seconds": 3283200,
            "group_start_frame": 0,
            "payload_bytes": 4096,
            "raw_record_bytes": 4128,
            "records_per_block": 2048,
            "raw_block_bytes": 8454144,
            "compute_block_bytes": 8388608,
            "output_block_bytes": 33554432,
        },
    }
    rings = {
        "config_id": resolved["config_id"],
        "geometry_id": resolved["geometry_id"],
        "rings": {
            "raw": {
                "key": "0x00d2",
                "blocks": raw_ring_blocks,
                "block_bytes": 8454144,
            },
            "compute": {
                "key": "0x00d4",
                "blocks": compute_ring_blocks,
                "block_bytes": 8388608,
            },
            "output": {
                "key": "0x00d6",
                "blocks": compute_ring_blocks,
                "block_bytes": 33554432,
            },
        },
    }
    artifacts = {
        "resolved_observation.json": (json.dumps(resolved) + "\n").encode(),
        "ring_plan.json": (json.dumps(rings) + "\n").encode(),
        "raw.header": (
            f"DATA_STAGE RAW\nCONFIG_ID {resolved['config_id']}\n"
            f"GEOMETRY_ID {resolved['geometry_id']}\n"
        ).encode(),
        "unpacked.header": (
            f"HDR_SIZE 4096\nNBIT 8\nDATA_STAGE UNPACKED\nORDER ATFP\n"
            f"CONFIG_ID {resolved['config_id']}\n"
            f"GEOMETRY_ID {resolved['geometry_id']}\n"
        ).encode().ljust(4096, b"\0"),
        "output.header": (
            f"DATA_STAGE BEAMFORMED\nCONFIG_ID {resolved['config_id']}\n"
            f"GEOMETRY_ID {resolved['geometry_id']}\n"
        ).encode(),
        "validation_report.json": (
            json.dumps(
                {
                    "valid": True,
                    "config_id": resolved["config_id"],
                    "geometry_id": resolved["geometry_id"],
                    "gpu_pipeline_budget": {
                        "execution_mode": "SYNCHRONOUS_DIRECT",
                        "inflight_blocks": 1,
                        "service_deadline_ns": 123456,
                        "device_memory": {
                            "planned_device_bytes": 987654,
                        },
                    },
                }
            )
            + "\n"
        ).encode(),
    }
    artifacts["MANIFEST.sha256"] = "".join(
        f"{hashlib.sha256(value).hexdigest()}  {name}\n"
        for name, value in sorted(artifacts.items())
    ).encode()
    plan = MODULE.RatePlan(
        aggregate_gbps=aggregate_gbps,
        duration_seconds=duration_seconds,
        batch_packets=batch_packets,
        per_station_gbps=per_station,
        group_count=group_count,
        compute_consumer=compute_consumer,
        record_bytes=4128,
        raw_key="00d2",
        compute_key="00d4",
        records_per_block=2048,
        resolved_plan=resolved,
        ring_plan=rings,
        artifact_files=artifacts,
        pipeline_stage=pipeline_stage,
        gpu_pipeline_budget={
            "execution_mode": "SYNCHRONOUS_DIRECT",
            "inflight_blocks": 1,
            "service_deadline_ns": 123456,
            "device_memory": {"planned_device_bytes": 987654},
        },
    )
    return plan


def select_single_station(plan, station_id, source_port=41001):
    source = plan.source
    source["observation"]["station_ids"] = [station_id]
    resolved_plan = dict(plan.resolved_plan)
    resolved_plan["source_json"] = json.dumps(source)
    return dataclasses.replace(
        plan,
        per_station_gbps=plan.aggregate_gbps,
        resolved_plan=resolved_plan,
        sender_source_port=source_port,
    )


class FakeProcess:
    def __init__(self, returncode=0, output=""):
        self.returncode = returncode
        self.output = output
        self.terminated = False

    def terminate(self):
        self.terminated = True

    def poll(self):
        return -15 if self.terminated else None


class PolledProcess:
    def __init__(self, returncode, output=""):
        self.returncode = returncode
        self.output = output
        self.terminated = False

    def poll(self):
        return self.returncode

    def wait(self, timeout=None):
        raise AssertionError("sender monitoring must not wait sequentially")

    def terminate(self):
        self.terminated = True
        self.returncode = -15


class FakeBackend:
    def __init__(self, fail_stage=None):
        self.fail_stage = fail_stage
        self.calls = []
        self.processes = [
            FakeProcess(output='{"station_id":101,"sent_packets":10,"scheduled_packets":10,"failed_packets":0,"backend":"SENDMMSG","actual_payload_gbps":0.5,"payload_prefix_hex":"65667071"}'),
            FakeProcess(output='{"station_id":102,"sent_packets":10,"scheduled_packets":10,"failed_packets":0,"backend":"SENDMMSG","actual_payload_gbps":0.5,"payload_prefix_hex":"66677172"}'),
        ]

    def _stage(self, name, value):
        self.calls.append(name)
        if self.fail_stage == name:
            raise MODULE.StageError(name, [name], 17, "stdout", "diagnostic stderr")
        return value

    def prepare(self, plan, run_dir):
        return self._stage("PREPARE", {"start_utc": "2030-01-01-00:03:00"})

    def prepare_configs(self, plan, run_dir, preparation):
        return self._stage("CONFIG_READY", {"config_sha_match": True})

    def start_pipeline(self, plan, run_dir):
        return self._stage(
            "PIPELINE_READY",
            {"rings": ["00d2", "00d4"], "capability_added": True},
        )

    def start_senders(self, plan, run_dir):
        return self._stage("SENDERS_WAITING", self.processes)

    def wait_senders(self, plan, processes):
        outputs = []
        for process in processes:
            summary = json.loads(process.output)
            summary["scheduled_packets"] = plan.group_count
            summary["sent_packets"] = plan.group_count
            summary["actual_payload_gbps"] = plan.per_station_gbps
            outputs.append(json.dumps(summary))
        return self._stage("SENDERS_RUNNING", outputs)

    def collect(self, plan, run_dir):
        statistics = {
                "receiver": {
                    "accepted": plan.group_count * 2,
                    "published": plan.group_count * 2,
                    "wrong_length": 0,
                    "cq_errors": 0,
                },
                "unpack": {
                    "records": plan.group_count * 2,
                    "accepted": plan.group_count * 2,
                    "bad_header": 0,
                    "invalid_data": 0,
                    "unknown_station": 0,
                    "duplicate": 0,
                    "late": 0,
                    "out_of_range": 0,
                    "complete_groups": plan.group_count,
                    "incomplete_groups": 0,
                    "fully_missing_groups": 0,
                    "missing_station": 0,
                },
        }
        if plan.uses_pipeline_worker:
            groups_per_block = plan.records_per_block // plan.nant
            output_blocks = (
                plan.group_count + groups_per_block - 1
            ) // groups_per_block
            statistics.update({
                "output": {
                    "data_bytes": output_blocks * plan.output_block_bytes,
                    "DATA_STAGE": "BEAMFORMED",
                    "ORDER": "TFPB",
                    "CONFIG_ID": plan.config_id,
                    "GEOMETRY_ID": plan.geometry_id,
                },
                "gpu": {
                    "completed": True,
                    "metrics": {
                        "execution_mode": "SYNCHRONOUS_DIRECT",
                        "inflight_blocks": 1,
                    },
                },
            })
        else:
            statistics["compute"] = {
                    "data_bytes": plan.group_count * 8192,
                    "DATA_STAGE": "UNPACKED",
                    "ORDER": "ATFP",
                    "NANT": 2,
                    "NCHAN": 2,
                    "NPOL": 2,
                    "CONFIG_ID": plan.config_id,
                    "GEOMETRY_ID": plan.geometry_id,
                    "sample_prefix_hex": "65667071",
                }
        return self._stage("COLLECTING", statistics)

    def cleanup(self, resources, run_dir):
        self.calls.append("CLEANUP")
        return {
            "rings_destroyed": list(resources.rings),
            "capability_removed": resources.capability_added,
            "CLEANUP_RESULT": "PASS",
            "errors": [],
        }


class GpuOnlyFakeBackend(FakeBackend):
    def start_pipeline(self, plan, run_dir):
        return self._stage(
            "PIPELINE_READY",
            {"rings": [plan.compute_key, plan.output_key],
             "capability_added": False},
        )

    def start_senders(self, plan, run_dir):
        raise AssertionError("gpu-only stage must not start network senders")

    def wait_senders(self, plan, processes):
        raise AssertionError("gpu-only stage must not wait for network senders")

    def collect(self, plan, run_dir):
        pressure = MODULE.derive_gpu_pressure_input(plan)
        return self._stage(
            "COLLECTING",
            {
                "input_writer": {
                    "blocks_per_second": pressure.blocks_per_second,
                    "planned_blocks": pressure.block_count,
                    "published_blocks": pressure.block_count,
                    "block_bytes": plan.compute_block_bytes,
                    "published_bytes": pressure.total_bytes,
                    "active_elapsed_ns": int(
                        plan.duration_seconds * 1_000_000_000
                    ),
                    "actual_payload_gbps": (
                        pressure.bytes_per_second * 8 / 1_000_000_000
                    ),
                    "eod_sent": True,
                },
                "gpu": {
                    "completed": True,
                    "metrics": {
                        "execution_mode": "SYNCHRONOUS_DIRECT",
                        "inflight_blocks": 1,
                        "blocks": pressure.block_count,
                        "input_bytes": pressure.total_bytes,
                        "output_bytes": (
                            pressure.block_count * plan.output_block_bytes
                        ),
                        "transfer_elapsed_ns": 10_000_000_000,
                        "input_payload_gbps": (
                            pressure.total_bytes * 8 / 10_000_000_000
                        ),
                    },
                },
                "output": {
                    "consumer": "dada_dbnull",
                    "exit_code": 0,
                    "zero_copy": True,
                    "single_transfer": True,
                },
            },
        )


class RecordingTransport:
    def __init__(self):
        self.calls = []

    def run(self, argv, stage, check=True):
        self.calls.append(("run", stage, list(argv)))
        if "date" in argv:
            stdout = "1893456000\n"
        elif "which" in argv and "dada_dbnull" in argv:
            stdout = "/usr/bin/dada_dbnull\n"
        elif "sha256sum" in argv:
            stdout = "abc123  fixture\n"
        else:
            stdout = ""
        return MODULE.subprocess.CompletedProcess(argv, 0, stdout, "")

    def start(self, argv, stdout_path):
        self.calls.append(("start", "SENDERS_WAITING", list(argv)))
        return FakeProcess(
            output='{"sent_packets":10,"scheduled_packets":10,"failed_packets":0,"backend":"SENDMMSG","actual_payload_gbps":0.5}'
        )


class LocalArtifactCheckingTransport(RecordingTransport):
    def run(self, argv, stage, check=True):
        if argv and argv[0] == "sha256sum" and not pathlib.Path(argv[1]).is_file():
            if check:
                raise MODULE.StageError(
                    stage, argv, 1, "", f"{argv[1]}: file not found"
                )
            return MODULE.subprocess.CompletedProcess(
                argv, 1, "", f"{argv[1]}: file not found"
            )
        return super().run(argv, stage, check)


class ExpiringStartTransport(RecordingTransport):
    def run(self, argv, stage, check=True):
        self.calls.append(("run", stage, list(argv)))
        if "+%s" in argv:
            stdout = "1893456170\n"
        elif "+180 seconds" in argv:
            stdout = "2030-01-01-00:06:00\n"
        elif "sha256sum" in argv:
            stdout = "abc123  fixture\n"
        else:
            stdout = ""
        return MODULE.subprocess.CompletedProcess(argv, 0, stdout, "")


class PipelineStartFailureTransport(RecordingTransport):
    def run(self, argv, stage, check=True):
        self.calls.append(("run", stage, list(argv)))
        if stage == "PIPELINE_READY" and any("start.sh" in item for item in argv):
            raise MODULE.StageError(stage, argv, 19, "", "receiver failed")
        return MODULE.subprocess.CompletedProcess(argv, 0, "", "")


class CleanupFailureTransport(RecordingTransport):
    def run(self, argv, stage, check=True):
        self.calls.append(("run", stage, list(argv)))
        if stage == "CLEANUP" and any("cleanup.sh" in item for item in argv):
            return MODULE.subprocess.CompletedProcess(
                argv, 23, "cleanup stdout", "ring 00d4 still exists"
            )
        return MODULE.subprocess.CompletedProcess(argv, 0, "", "")


class BusySenderEndpointTransport(RecordingTransport):
    def run(self, argv, stage, check=True):
        self.calls.append(("run", stage, list(argv)))
        if (
            stage == "CONFIG_READY"
            and "/usr/bin/python3" in argv
            and any("probe_sender_endpoint.py" in item for item in argv)
        ):
            return MODULE.subprocess.CompletedProcess(
                argv, 98, "", "Address already in use"
            )
        if "date" in argv:
            return MODULE.subprocess.CompletedProcess(argv, 0, "1893456000\n", "")
        if "sha256sum" in argv:
            return MODULE.subprocess.CompletedProcess(argv, 0, "abc123  fixture\n", "")
        return MODULE.subprocess.CompletedProcess(argv, 0, "", "")


class MissingDiagnosticTransport(RecordingTransport):
    def run(self, argv, stage, check=True):
        self.calls.append(("run", stage, list(argv)))
        if (
            stage == "CLEANUP"
            and argv[0] == "scp"
            and any("output-summary.json" in item for item in argv)
        ):
            return MODULE.subprocess.CompletedProcess(
                argv, 1, "", "output-summary.json does not exist"
            )
        return MODULE.subprocess.CompletedProcess(argv, 0, "", "")


class EpochTransport(RecordingTransport):
    def run(self, argv, stage, check=True):
        self.calls.append(("run", stage, list(argv)))
        if "date" in argv:
            stdout = "1893456000\n"
        elif "sha256sum" in argv:
            stdout = "abc123  fixture\n"
        else:
            stdout = ""
        return MODULE.subprocess.CompletedProcess(argv, 0, stdout, "")


class DbnullFallbackTransport(RecordingTransport):
    def run(self, argv, stage, check=True):
        self.calls.append(("run", stage, list(argv)))
        if "which" in argv and "ethtool" in argv:
            return MODULE.subprocess.CompletedProcess(
                argv, 0, "/usr/sbin/ethtool\n", ""
            )
        if "which" in argv and any(
            tool in argv for tool in ("dada_db", "dada_dbnull")
        ):
            return MODULE.subprocess.CompletedProcess(argv, 1, "", "not in PATH")
        if "test" in argv and "-x" in argv:
            return MODULE.subprocess.CompletedProcess(
                argv,
                0
                if argv[-1]
                in {
                    "/home/user/psrdada/bin/dada_db",
                    "/home/user/psrdada/bin/dada_dbnull",
                }
                else 1,
                "",
                "",
            )
        if "date" in argv:
            return MODULE.subprocess.CompletedProcess(argv, 0, "1893456000\n", "")
        if "sha256sum" in argv:
            return MODULE.subprocess.CompletedProcess(argv, 0, "abc123  fixture\n", "")
        return MODULE.subprocess.CompletedProcess(argv, 0, "", "")


class PsrdadaFallbackTransport(RecordingTransport):
    def run(self, argv, stage, check=True):
        self.calls.append(("run", stage, list(argv)))
        if "which" in argv and "ethtool" in argv:
            return MODULE.subprocess.CompletedProcess(
                argv, 0, "/usr/sbin/ethtool\n", ""
            )
        if "which" in argv and any(
            tool in argv for tool in ("dada_db", "dada_dbdisk", "dada_dbnull")
        ):
            return MODULE.subprocess.CompletedProcess(argv, 1, "", "not in PATH")
        if "test" in argv and "-x" in argv:
            candidate = argv[-1]
            available = candidate in {
                "/home/user/psrdada/bin/dada_db",
                "/home/user/psrdada/bin/dada_dbdisk",
                "/home/user/psrdada/bin/dada_dbnull",
            }
            return MODULE.subprocess.CompletedProcess(
                argv, 0 if available else 1, "", ""
            )
        if "date" in argv:
            return MODULE.subprocess.CompletedProcess(argv, 0, "1893456000\n", "")
        if "sha256sum" in argv:
            return MODULE.subprocess.CompletedProcess(argv, 0, "abc123  fixture\n", "")
        return MODULE.subprocess.CompletedProcess(argv, 0, "", "")


class SecondSenderStartFailureTransport(ExpiringStartTransport):
    def __init__(self):
        super().__init__()
        self.started_process = FakeProcess()
        self.start_count = 0

    def start(self, argv, stdout_path):
        self.start_count += 1
        if self.start_count == 2:
            raise OSError("cannot create second SSH process")
        self.calls.append(("start", "SENDERS_WAITING", list(argv)))
        return self.started_process


class NonzeroSenderTransport(ExpiringStartTransport):
    def __init__(self):
        super().__init__()
        self.start_count = 0

    def start(self, argv, stdout_path):
        self.start_count += 1
        process = PolledProcess(
            255 if self.start_count == 1 else None,
            "ssh: connection closed by remote host" if self.start_count == 1 else "",
        )
        process.pid = 4100 + self.start_count
        self.calls.append(("start", "SENDERS_WAITING", list(argv)))
        return process


class Task8cRatePointTest(unittest.TestCase):
    def test_pipeline_topologies_define_process_and_ring_boundaries(self):
        expected = {
            "receive": {
                "rings": ("raw",),
                "consumer_ring": "raw",
                "input_kind": "network",
                "receiver": True,
                "unpack": False,
                "gpu": False,
                "senders": True,
            },
            "unpack": {
                "rings": ("raw", "compute"),
                "consumer_ring": "compute",
                "input_kind": "network",
                "receiver": True,
                "unpack": True,
                "gpu": False,
                "senders": True,
            },
            "gpu": {
                "rings": ("compute", "output"),
                "consumer_ring": "output",
                "input_kind": "pressure_writer",
                "receiver": False,
                "unpack": False,
                "gpu": True,
                "senders": False,
            },
            "full": {
                "rings": ("raw", "compute", "output"),
                "consumer_ring": "output",
                "input_kind": "network",
                "receiver": True,
                "unpack": True,
                "gpu": True,
                "senders": True,
            },
        }

        for stage, values in expected.items():
            with self.subTest(stage=stage):
                topology = MODULE.pipeline_topology(stage)
                self.assertEqual(topology.rings, values["rings"])
                self.assertEqual(topology.consumer_ring, values["consumer_ring"])
                self.assertEqual(topology.input_kind, values["input_kind"])
                self.assertEqual(topology.uses_receiver, values["receiver"])
                self.assertEqual(topology.uses_unpack_worker, values["unpack"])
                self.assertEqual(topology.uses_pipeline_worker, values["gpu"])
                self.assertEqual(topology.uses_network_senders, values["senders"])
                self.assertEqual(
                    topology.requires_rdma_capability, values["receiver"]
                )

    def test_sender_process_count_follows_host_sharding_not_station_count(self):
        self.assertEqual(MODULE.expected_sender_process_count(1), 1)
        self.assertEqual(MODULE.expected_sender_process_count(2), 2)
        self.assertEqual(MODULE.expected_sender_process_count(4), 2)
        self.assertEqual(MODULE.expected_sender_process_count(469), 2)
        with self.assertRaisesRegex(ValueError, "Station count"):
            MODULE.expected_sender_process_count(0)

    def test_gpu_topology_requires_only_compute_pressure_processes(self):
        self.assertEqual(
            MODULE.required_process_roles(MODULE.pipeline_topology("gpu")),
            (
                "compute-ring",
                "output-ring",
                "gpu_pressure_writer",
                "pipeline_worker",
                "output-consumer",
            ),
        )

    def test_gpu_stage_is_valid_and_does_not_accept_receiver_only_options(self):
        MODULE.RateRequest(
            aggregate_gbps=30.0,
            duration_seconds=30.0,
            compute_consumer="dbnull",
            pipeline_stage="gpu",
        ).validate()

        with self.assertRaisesRegex(ValueError, "station_id requires receive"):
            MODULE.RateRequest(
                aggregate_gbps=30.0,
                duration_seconds=30.0,
                compute_consumer="dbnull",
                pipeline_stage="gpu",
                station_id=101,
                sender_source_port=41001,
            ).validate()

    def test_result_directory_name_contains_stage_rate_duration_and_utc_time(self):
        request = MODULE.RateRequest(
            aggregate_gbps=5.0,
            duration_seconds=30.0,
            compute_consumer="dbnull",
            pipeline_stage="unpack",
        )

        self.assertEqual(
            MODULE.result_directory_name(request, "20260811T143000Z"),
            "unpack-5Gbps-30s-20260811T143000Z",
        )

    def test_receive_result_directory_is_named_for_rdma2dada(self):
        request = MODULE.RateRequest(
            aggregate_gbps=15.0,
            duration_seconds=30.0,
            compute_consumer="dbnull",
            pipeline_stage="receive",
        )

        self.assertEqual(
            MODULE.result_directory_name(request, "20260812T143000Z"),
            "rdma2dada-15Gbps-30s-20260812T143000Z",
        )

    def test_remote_compiler_uses_qths_binary_and_scoped_artifacts(self):
        class RecordingTransport:
            def __init__(self):
                self.calls = []

            def run(self, argv, stage, check=True):
                self.calls.append((list(argv), stage, check))
                return MODULE.subprocess.CompletedProcess(argv, 0, "", "")

        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            config = root / "observation.json"
            config.write_text("{}\n")
            output = root / "artifacts"
            transport = RecordingTransport()
            compiler = MODULE.RemoteObservationCompiler(
                transport,
                root / "known-hosts",
                pathlib.Path(
                    "/home/user/wy/rdma_dada/build-release/observation_config_compile"
                ),
                root / "run",
            )
            compiler(config, None, 30.0)
            compiler(config, output, 30.0)
            compiler.close()

        flattened = [call[0] for call in transport.calls]
        remote_invocations = [
            argv for argv in flattened
            if "/home/user/wy/rdma_dada/build-release/observation_config_compile"
            in argv and "--config" in argv
        ]
        self.assertEqual(len(remote_invocations), 2)
        self.assertIn("--preflight-only", remote_invocations[0])
        self.assertIn("--output-dir", remote_invocations[1])
        for invocation in remote_invocations:
            budget_index = invocation.index("--budget-payload-gbps")
            self.assertEqual(invocation[budget_index + 1], "30")
        self.assertTrue(
            any(argv[0] == "scp" and "-r" in argv for argv in flattened)
        )
        self.assertTrue(
            any("rm" in argv and "-rf" in argv for argv in flattened)
        )

    def test_remote_compiler_maps_repository_runtime_inputs_to_qths_mirror(self):
        compiler = MODULE.RemoteObservationCompiler(
            RecordingTransport(),
            pathlib.Path("/tmp/known-hosts"),
            pathlib.Path("/remote/build/observation_config_compile"),
            pathlib.Path("/tmp/run"),
            pathlib.Path("/home/user/wy/rdma_dada"),
        )
        local_weight = (
            pathlib.Path(MODULE.__file__).resolve().parents[1]
            / "tests/data/weights.npy"
        )

        self.assertEqual(
            compiler.map_runtime_path(local_weight),
            "/home/user/wy/rdma_dada/tests/data/weights.npy",
        )
        self.assertEqual(
            compiler.map_runtime_path(pathlib.Path("/opt/shared/weights.npy")),
            "/opt/shared/weights.npy",
        )

    def test_group_count_uses_exact_decimal_rate_arithmetic(self):
        request = MODULE.RateRequest(
            aggregate_gbps=0.1,
            duration_seconds=10.0,
        )
        self.assertEqual(
            MODULE._group_count_for_request(request, 2, 4128),
            15141,
        )

    def test_start_delay_accepts_receive_unpack_or_full_dbnull(self):
        MODULE.RateRequest(
            15.0,
            30.0,
            compute_consumer="dbnull",
            pipeline_stage="unpack",
            unpack_start_delay_seconds=1,
        ).validate()
        MODULE.RateRequest(
            15.0,
            30.0,
            compute_consumer="dbnull",
            pipeline_stage="receive",
            station_id=101,
            sender_source_port=41001,
            unpack_start_delay_seconds=1,
        ).validate()
        MODULE.RateRequest(
            15.0,
            30.0,
            compute_consumer="dbnull",
            pipeline_stage="full",
            unpack_start_delay_seconds=1,
        ).validate()
        with self.assertRaisesRegex(ValueError, "unpack_start_delay_seconds"):
            MODULE.RateRequest(
                15.0,
                30.0,
                compute_consumer="dbnull",
                pipeline_stage="gpu",
                unpack_start_delay_seconds=1,
            ).validate()

    def test_15gbps_uses_fixed_integer_packets_per_second(self):
        self.assertEqual(
            MODULE._fixed_packets_per_second(15.0, 2, 4128),
            227_108,
        )
        self.assertAlmostEqual(
            MODULE._aggregate_gbps_for_packet_rate(227_108, 2, 4128),
            15.000029184,
        )

    def test_window_blocks_include_wait_and_skew_reserve_at_30gbps(self):
        self.assertEqual(
            MODULE._window_blocks_for_horizon(
                aggregate_gbps=30.0,
                missing_wait_ms=200.0,
                station_skew_reserve_ms=200.0,
                station_count=2,
                record_bytes=4128,
                groups_per_block=6400,
            ),
            (31, 96000),
        )

    def test_compile_rate_plan_renders_rate_derived_window_blocks(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            template = root / "observation.template.json"
            template.write_text(json.dumps({
                "observation": {"observation_id": "fixture"},
                "wire": {"profile": "/tmp/wire.json"},
                "blocks": {"window_blocks": 4},
                "processing": {"modules": []},
            }))
            bootstrap = dataclasses.replace(
                make_plan(
                    aggregate_gbps=15.0,
                    duration_seconds=30.0,
                    compute_consumer="dbnull",
                    pipeline_stage="unpack",
                ),
                records_per_block=12800,
            )
            final = dataclasses.replace(
                bootstrap,
                group_count=MODULE._group_count_for_request(
                    MODULE.RateRequest(
                        15.0,
                        30.0,
                        compute_consumer="dbnull",
                        pipeline_stage="unpack",
                        missing_wait_ms=200.0,
                        station_skew_reserve_ms=200.0,
                    ),
                    bootstrap.nant,
                    bootstrap.record_bytes,
                ),
            )
            with mock.patch.object(MODULE, "_run_observation_compiler"), \
                    mock.patch.object(
                        MODULE.RatePlan,
                        "from_artifact_directory",
                        side_effect=[bootstrap, final],
                    ):
                compiled = MODULE.compile_rate_plan(
                    MODULE.RateRequest(
                        15.0,
                        30.0,
                        compute_consumer="dbnull",
                        pipeline_stage="unpack",
                        missing_wait_ms=200.0,
                        station_skew_reserve_ms=200.0,
                    ),
                    template,
                    pathlib.Path("/tmp/compiler"),
                    root / "run",
                    compiler_executor=object(),
                )

            rendered = json.loads((root / "run" / "observation.json").read_text())
            self.assertEqual(rendered["blocks"]["window_blocks"], 17)
            self.assertEqual(compiled.missing_wait_ms, 200.0)
            self.assertEqual(compiled.station_skew_reserve_ms, 200.0)

    def test_compile_unpack_plan_removes_gpu_processing_before_compiler(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            template = root / "observation.template.json"
            template.write_text(json.dumps({
                "observation": {
                    "observation_id": "fixture",
                    "station_ids": [101, 102],
                },
                "wire": {"profile": "/tmp/wire.json"},
                "blocks": {"window_blocks": 4},
                "processing": {
                    "run_once": True,
                    "modules": [{
                        "type": "beamform",
                        "weights_file": "/tmp/weights.npy",
                    }],
                },
            }))
            bootstrap = dataclasses.replace(
                make_plan(
                    aggregate_gbps=0.1,
                    duration_seconds=10.0,
                    compute_consumer="dbnull",
                    pipeline_stage="unpack",
                ),
                records_per_block=12800,
            )
            final = dataclasses.replace(
                bootstrap,
                group_count=MODULE._group_count_for_request(
                    MODULE.RateRequest(
                        0.1,
                        10.0,
                        compute_consumer="dbnull",
                        pipeline_stage="unpack",
                    ),
                    bootstrap.nant,
                    bootstrap.record_bytes,
                ),
            )
            with mock.patch.object(MODULE, "_run_observation_compiler"), \
                    mock.patch.object(
                        MODULE.RatePlan,
                        "from_artifact_directory",
                        side_effect=[bootstrap, final],
                    ):
                compiled = MODULE.compile_rate_plan(
                    MODULE.RateRequest(
                        0.1,
                        10.0,
                        compute_consumer="dbnull",
                        pipeline_stage="unpack",
                        unpack_timing_diagnostics=True,
                    ),
                    template,
                    pathlib.Path("/tmp/compiler"),
                    root / "run",
                    compiler_executor=object(),
                )

            self.assertTrue(compiled.unpack_timing_diagnostics)
            rendered = json.loads((root / "run" / "observation.json").read_text())
            self.assertEqual(rendered["processing"]["modules"], [])

    def test_dry_run_accepts_missing_wait_and_station_skew_times(self):
        with mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
            return_code = MODULE.main([
                "--aggregate-gbps", "15",
                "--duration-seconds", "30",
                "--compute-consumer", "dbnull",
                "--pipeline-stage", "unpack",
                "--missing-wait-ms", "200",
                "--station-skew-reserve-ms", "200",
                "--dry-run",
            ])
        self.assertEqual(return_code, 0)
        request = json.loads(stdout.getvalue())
        self.assertEqual(request["missing_wait_ms"], 200.0)
        self.assertEqual(request["station_skew_reserve_ms"], 200.0)

    def test_dry_run_loads_profile_runtime_and_preserves_explicit_override(self):
        with tempfile.TemporaryDirectory() as directory:
            profile_path = pathlib.Path(directory) / "profile.json"
            profile_path.write_text(json.dumps({
                "schema_version": 1,
                "profile_id": "qths1-unpack-30gbps-v1",
                "target_host": "qths1",
                "pipeline_stage": "unpack",
                "source_result": "/results/unpack-pass",
                "runtime": {
                    "receiver_poll_cpu": 13,
                    "worker_cpu_list": "14,15,16,17,18,19",
                    "sink_cpu_list": "20",
                    "sender_source_port_101": 45871,
                    "sender_source_port_102": 55871,
                    "numa_node": 1,
                    "receiver_poll_batch": 32,
                    "receiver_wr_num": 1024,
                    "unpack_start_delay_seconds": 1,
                    "missing_wait_ms": 200.0,
                    "station_skew_reserve_ms": 200.0,
                },
                "geometry": {
                    "target_payload_gbps": 30.0,
                    "duration_seconds": 60.0,
                    "raw_block_bytes": 52838400,
                    "raw_ring_blocks": 16,
                    "compute_block_bytes": 52428800,
                    "compute_ring_blocks": 8,
                    "window_blocks": 31,
                    "reorder_horizon_groups": 96000,
                },
            }) + "\n")
            expected_profile_sha = hashlib.sha256(profile_path.read_bytes()).hexdigest()
            with mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
                return_code = MODULE.main([
                    "--aggregate-gbps", "30",
                    "--duration-seconds", "60",
                    "--compute-consumer", "dbnull",
                    "--pipeline-stage", "unpack",
                    "--baseline-profile", str(profile_path),
                    "--receiver-poll-cpu", "12",
                    "--experiment-name", "poll-cpu-comparison",
                    "--dry-run",
                ])

        self.assertEqual(return_code, 0)
        request = json.loads(stdout.getvalue())
        self.assertEqual(request["receiver_poll_cpu"], 12)
        self.assertEqual(request["worker_cpu_list"], "14,15,16,17,18,19")
        self.assertEqual(request["sink_cpu_list"], "20")
        self.assertEqual(request["baseline_profile_sha256"], expected_profile_sha)

    def test_full_stage_can_inherit_accepted_unpack_baseline(self):
        with tempfile.TemporaryDirectory() as directory:
            profile_path = pathlib.Path(directory) / "unpack-profile.json"
            profile_path.write_text(json.dumps({
                "schema_version": 1,
                "profile_id": "qths1-unpack-30gbps-v1",
                "target_host": "qths1",
                "pipeline_stage": "unpack",
                "source_result": "/results/unpack-pass",
                "runtime": {
                    "receiver_poll_cpu": 13,
                    "worker_cpu_list": "14,15,16,17,18,19",
                    "sink_cpu_list": "20",
                    "sender_source_port_101": 45871,
                    "sender_source_port_102": 55871,
                    "numa_node": 1,
                    "receiver_poll_batch": 32,
                    "receiver_wr_num": 1024,
                    "unpack_start_delay_seconds": 1,
                    "missing_wait_ms": 200.0,
                    "station_skew_reserve_ms": 200.0,
                },
                "geometry": {
                    "target_payload_gbps": 30.0,
                    "duration_seconds": 60.0,
                    "raw_block_bytes": 52838400,
                    "raw_ring_blocks": 16,
                    "compute_block_bytes": 52428800,
                    "compute_ring_blocks": 8,
                    "window_blocks": 31,
                    "reorder_horizon_groups": 96000,
                },
            }) + "\n")
            with mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
                return_code = MODULE.main([
                    "--aggregate-gbps", "30",
                    "--duration-seconds", "60",
                    "--compute-consumer", "dbnull",
                    "--pipeline-stage", "full",
                    "--gpu-worker-cpu", "21",
                    "--baseline-profile", str(profile_path),
                    "--dry-run",
                ])

        self.assertEqual(return_code, 0)
        request = json.loads(stdout.getvalue())
        self.assertEqual(request["unpack_start_delay_seconds"], 1)
        self.assertEqual(request["sender_source_port_101"], 45871)
        self.assertEqual(request["sender_source_port_102"], 55871)
        self.assertEqual(request["worker_cpu_list"], "14,15,16,17,18,19")

    def test_formal_entry_rejects_missing_baseline_without_bootstrap_name(self):
        with mock.patch("sys.stderr", new_callable=io.StringIO) as stderr:
            return_code = MODULE.main([
                "--aggregate-gbps", "1",
                "--duration-seconds", "10",
                "--pipeline-stage", "gpu",
                "--compute-consumer", "dbnull",
                "--preflight-only",
            ])
        self.assertEqual(return_code, 2)
        self.assertIn("baseline profile", stderr.getvalue())

    def test_rate_plan_loads_all_geometry_from_compiler_artifacts(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            source = {
                "observation": {
                    "station_ids": [101, 102],
                    "first_channel_id": 100,
                    "nchan": 2,
                    "npol": 2,
                    "sample_interval_ps": 1000000,
                },
                "wire": {"samples_per_packet": 512},
            }
            resolved = {
                "schema_version": 1,
                "config_id": "a" * 64,
                "geometry_id": "b" * 64,
                "source_json": json.dumps(source),
                "resolved": {
                    "expected_groups": 15141,
                    "group_period_ps": 512000000,
                    "group_start_reference_epoch": 53,
                    "group_start_seconds": 3283200,
                    "group_start_frame": 0,
                    "payload_bytes": 4096,
                    "raw_record_bytes": 4128,
                    "records_per_block": 2048,
                    "raw_block_bytes": 8454144,
                    "compute_block_bytes": 8388608,
                    "output_block_bytes": 33554432,
                },
            }
            ring_plan = {
                "config_id": "a" * 64,
                "geometry_id": "b" * 64,
                "rings": {
                    "raw": {"key": "0x00d2", "blocks": 8,
                            "block_bytes": 8454144},
                    "compute": {"key": "0x00d4", "blocks": 6,
                                "block_bytes": 8388608},
                    "output": {"key": "0x00d6", "blocks": 6,
                               "block_bytes": 33554432},
                }
            }
            contents = {
                "resolved_observation.json": json.dumps(resolved).encode(),
                "ring_plan.json": json.dumps(ring_plan).encode(),
                "raw.header": (
                    f"DATA_STAGE RAW\nCONFIG_ID {resolved['config_id']}\n"
                    f"GEOMETRY_ID {resolved['geometry_id']}\n"
                ).encode(),
                "unpacked.header": (
                    f"DATA_STAGE UNPACKED\nCONFIG_ID {resolved['config_id']}\n"
                    f"GEOMETRY_ID {resolved['geometry_id']}\n"
                ).encode(),
                "converted.header": (
                    f"DATA_STAGE CONVERTED\nCONFIG_ID {resolved['config_id']}\n"
                    f"GEOMETRY_ID {resolved['geometry_id']}\n"
                ).encode(),
                "beamformed.header": (
                    f"DATA_STAGE BEAMFORMED\nCONFIG_ID {resolved['config_id']}\n"
                    f"GEOMETRY_ID {resolved['geometry_id']}\n"
                ).encode(),
                "output.header": (
                    f"DATA_STAGE BEAMFORMED\nCONFIG_ID {resolved['config_id']}\n"
                    f"GEOMETRY_ID {resolved['geometry_id']}\n"
                ).encode(),
                "validation_report.json": json.dumps(
                    {
                        "valid": True,
                        "config_id": resolved["config_id"],
                        "geometry_id": resolved["geometry_id"],
                        "gpu_pipeline_budget": {
                            "execution_mode": "STAGED_PIPELINE",
                            "inflight_blocks": 3,
                            "service_deadline_ns": 123456,
                            "device_memory": {
                                "planned_device_bytes": 987654,
                            },
                        },
                    }
                ).encode(),
            }
            manifest = []
            for name, value in sorted(contents.items()):
                (root / name).write_bytes(value)
                manifest.append(f"{hashlib.sha256(value).hexdigest()}  {name}")
            (root / "MANIFEST.sha256").write_text("\n".join(manifest) + "\n")
            plan = MODULE.RatePlan.from_artifact_directory(
                root, aggregate_gbps=1.0, duration_seconds=10.0,
                batch_packets=16, compute_consumer="dbdisk"
            )
            self.assertEqual(
                plan.as_dict()["gpu_pipeline_budget"]["device_memory"]
                ["planned_device_bytes"],
                987654,
            )
            (root / "raw.header").write_bytes(b"modified")
            with self.assertRaisesRegex(ValueError, "SHA256 mismatch"):
                MODULE.RatePlan.from_artifact_directory(
                    root,
                    aggregate_gbps=1.0,
                    duration_seconds=10.0,
                    batch_packets=16,
                    compute_consumer="dbdisk",
                )
        self.assertEqual(plan.group_count, 15141)
        self.assertEqual(plan.raw_key, "00d2")
        self.assertEqual(plan.compute_key, "00d4")
        self.assertEqual(plan.output_key, "00d6")
        self.assertEqual(plan.raw_ring_blocks, 8)
        self.assertEqual(plan.compute_ring_blocks, 6)
        self.assertEqual(plan.output_ring_blocks, 6)
        self.assertEqual(plan.output_block_bytes, 33554432)
        self.assertEqual(plan.config_id, "a" * 64)
        self.assertEqual(plan.geometry_id, "b" * 64)

    def test_qths_bundle_uses_resolved_plan_and_no_legacy_geometry_json(self):
        plan = dataclasses.replace(
            make_plan(0.1, 10.0, compute_consumer="dbnull"),
            reorder_horizon_groups=1234,
        )
        bundle = MODULE.build_qths_bundle(
            plan, "/tmp/task8c-test"
        )
        self.assertIn("resolved_observation.json", bundle)
        self.assertIn("ring_plan.json", bundle)
        self.assertNotIn("pipeline.json", bundle)
        self.assertNotIn("packet.json", bundle)
        self.assertNotIn("worker.json", bundle)
        self.assertIn(
            'vdif_unpack_worker" --plan "$run_dir/resolved_observation.json"',
            bundle["start.sh"],
        )
        self.assertIn(
            '--reorder-horizon-groups 1234', bundle["start.sh"]
        )
        self.assertIn(
            'rdma2dada" --plan "$run_dir/resolved_observation.json"',
            bundle["start.sh"],
        )
        self.assertIn(
            'pipeline_worker" "$run_dir/resolved_observation.json"',
            bundle["start.sh"],
        )
        self.assertNotIn('pipeline_worker" --plan', bundle["start.sh"])

    def test_pipeline_ready_waits_for_worker_then_receiver_before_senders(self):
        plan = dataclasses.replace(
            make_plan(
                15.0,
                30.0,
                compute_consumer="dbnull",
                pipeline_stage="unpack",
            ),
            reorder_horizon_groups=51200,
        )
        bundle = MODULE.build_qths_bundle(plan, "/tmp/task8c-ready-order")
        start = bundle["start.sh"]
        worker_start = start.index("vdif_unpack_worker")
        worker_ready = start.index('--ready-file "$run_dir/worker.ready"')
        receiver_start = start.index('rdma2dada')
        receiver_ready = start.index("Receive threads ready")
        pipeline_ready = start.index('touch "$run_dir/pipeline.ready"')
        self.assertLess(worker_start, worker_ready)
        self.assertLess(worker_ready, receiver_start)
        self.assertLess(receiver_start, receiver_ready)
        self.assertLess(receiver_ready, pipeline_ready)
        self.assertIn('--ready-file "$run_dir/worker.ready"', start)

    def test_worker_ready_failure_stops_before_receiver_and_pipeline_ready(self):
        plan = make_plan(
            15.0,
            30.0,
            compute_consumer="dbnull",
            pipeline_stage="unpack",
        )
        start = MODULE.build_qths_bundle(
            plan, "/tmp/task8c-ready-failure"
        )["start.sh"]
        worker_wait = start.index('worker.ready')
        receiver_start = start.index('rdma2dada')
        self.assertLess(worker_wait, receiver_start)
        self.assertIn('worker readiness timed out', start)
        self.assertIn('report_readiness_state worker', start)
        self.assertIn('touch "$run_dir/pipeline.ready"', start)

    def test_worker_cpu_list_maps_coordinator_workers_and_writer(self):
        plan = dataclasses.replace(
            make_plan(1.0, 30.0, compute_consumer="dbnull"),
            worker_cpu_list="14,15,16,17,18,19",
        )
        bundle = MODULE.build_qths_bundle(plan, "/tmp/task8c-taskset")
        self.assertIn(
            '--thread-cpus 14,15,16,17,18,19',
            bundle["start.sh"],
        )
        self.assertNotIn(
            '/usr/bin/taskset -c 14,15,16,17,18,19', bundle["start.sh"]
        )
        self.assertEqual(
            plan.as_dict()["unpack_threading"],
            {
                "coordinator_cpu": 14,
                "parser_worker_cpus": [15, 16, 17, 18],
                "parser_worker_count": 4,
                "writer_cpu": 19,
            },
        )

    def test_two_worker_override_changes_only_parser_worker_mapping(self):
        plan = dataclasses.replace(
            make_plan(
                30.2505, 60.0, compute_consumer="dbnull",
                pipeline_stage="unpack",
            ),
            receiver_poll_cpu=13,
            worker_cpu_list="14,15,16,19",
            sink_cpu_list="20",
            numa_node=1,
            unpack_start_delay_seconds=1,
        )

        self.assertEqual(
            plan.as_dict()["unpack_threading"],
            {
                "coordinator_cpu": 14,
                "parser_worker_cpus": [15, 16],
                "parser_worker_count": 2,
                "writer_cpu": 19,
            },
        )

    def test_worker_cpu_list_omitted_keeps_default_scheduler(self):
        plan = make_plan(1.0, 30.0, compute_consumer="dbnull")
        start = MODULE.build_qths_bundle(
            plan, "/tmp/task8c-no-taskset"
        )["start.sh"]
        self.assertNotIn('/usr/bin/taskset -c', start)

    def test_worker_cpu_list_cli_accepts_ordered_thread_cores(self):
        with mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
            return_code = MODULE.main([
                "--aggregate-gbps", "15",
                "--duration-seconds", "30",
                "--compute-consumer", "dbnull",
                "--pipeline-stage", "unpack",
                "--worker-cpu-list", "14,15,16",
                "--receiver-poll-cpu", "13",
                "--sink-cpu-list", "17",
                "--numa-node", "1",
                "--dry-run",
            ])
        self.assertEqual(return_code, 0)
        self.assertEqual(
            json.loads(stdout.getvalue())["worker_cpu_list"], "14,15,16"
        )

    def test_explicit_receive_pipeline_cpu_and_numa_placement(self):
        plan = dataclasses.replace(
            make_plan(
                15.0, 30.0, compute_consumer="dbnull",
                pipeline_stage="unpack",
            ),
            receiver_poll_cpu=13,
            worker_cpu_list="14,15,16,17,18,19",
            sink_cpu_list="20",
            numa_node=1,
        )
        bundle = MODULE.build_qths_bundle(plan, "/tmp/task8c-placement")
        self.assertIn("--poll-cpu 13", bundle["start.sh"])
        self.assertIn(
            "--thread-cpus 14,15,16,17,18,19", bundle["start.sh"]
        )
        self.assertNotIn("--copy-cpu", bundle["start.sh"])
        self.assertIn(
            "/usr/bin/numactl --membind=1 \"$project/vdif_unpack_worker\"",
            bundle["start.sh"],
        )
        self.assertIn(
            "/usr/bin/numactl --membind=1 /usr/bin/taskset -c 20",
            bundle["start.sh"],
        )
        self.assertIn(
            "/usr/bin/numactl --membind=1 dada_db",
            bundle["prepare.sh"],
        )
        self.assertIn("Receive threads ready", bundle["start.sh"])

    def test_full_stage_pins_gpu_worker_separately_from_unpack_threads(self):
        plan = dataclasses.replace(
            make_plan(1.0, 30.0, compute_consumer="dbnull"),
            receiver_poll_cpu=13,
            worker_cpu_list="14,15,16,17,18,19",
            sink_cpu_list="20",
            gpu_worker_cpu=21,
            numa_node=1,
        )
        start = MODULE.build_qths_bundle(
            plan, "/tmp/task8c-full-placement"
        )["start.sh"]
        self.assertIn("--thread-cpus 14,15,16,17,18,19", start)
        self.assertIn(
            "/usr/bin/numactl --membind=1 /usr/bin/taskset -c 21 "
            '"$project/pipeline_worker"',
            start,
        )

    def test_full_stage_can_split_ingress_and_processing_numa_domains(self):
        plan = dataclasses.replace(
            make_plan(1.0, 30.0, compute_consumer="dbnull"),
            receiver_poll_cpu=13,
            worker_cpu_list="24,25,26,27,28,29",
            gpu_worker_cpu=30,
            sink_cpu_list="31",
            numa_node=None,
            ingress_numa_node=1,
            processing_numa_node=0,
        )

        bundle = MODULE.build_qths_bundle(
            plan, "/tmp/task8c-split-numa"
        )
        prepare = bundle["prepare.sh"]
        start = bundle["start.sh"]

        self.assertIn(
            "TASK8C_NUMA_NODE=1 /usr/bin/python3", prepare
        )
        self.assertIn(
            "/usr/bin/numactl --membind=1 dada_db -k 00d2", prepare
        )
        self.assertIn(
            "TASK8C_NUMA_NODE=0 /usr/bin/python3", prepare
        )
        self.assertIn(
            "/usr/bin/numactl --membind=0 dada_db -k 00d4", prepare
        )
        self.assertIn(
            "/usr/bin/numactl --membind=0 dada_db -k 00d6", prepare
        )
        self.assertIn(
            "/usr/bin/numactl --membind=0 "
            '"$project/vdif_unpack_worker"',
            start,
        )
        self.assertIn(
            "/usr/bin/numactl --membind=0 /usr/bin/taskset -c 30 "
            '"$project/pipeline_worker"',
            start,
        )
        self.assertIn(
            "/usr/bin/numactl --membind=0 /usr/bin/taskset -c 31",
            start,
        )
        self.assertIn(
            "/usr/bin/numactl --membind=1 "
            '"$project/rdma2dada"',
            start,
        )

    def test_legacy_and_split_numa_placement_are_mutually_exclusive(self):
        with self.assertRaisesRegex(ValueError, "cannot be combined"):
            MODULE.RateRequest(
                1.0,
                30.0,
                compute_consumer="dbnull",
                pipeline_stage="full",
                receiver_poll_cpu=13,
                worker_cpu_list="24,25,26,27,28,29",
                gpu_worker_cpu=30,
                sink_cpu_list="31",
                numa_node=1,
                ingress_numa_node=1,
                processing_numa_node=0,
            ).validate()

    def test_split_numa_cli_is_visible_in_dry_run_contract(self):
        with mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
            return_code = MODULE.main([
                "--aggregate-gbps", "1",
                "--duration-seconds", "30",
                "--compute-consumer", "dbnull",
                "--pipeline-stage", "full",
                "--receiver-poll-cpu", "13",
                "--worker-cpu-list", "24,25,26,27,28,29",
                "--gpu-worker-cpu", "30",
                "--sink-cpu-list", "31",
                "--ingress-numa-node", "1",
                "--processing-numa-node", "0",
                "--dry-run",
            ])

        self.assertEqual(return_code, 0)
        request = json.loads(stdout.getvalue())
        self.assertIsNone(request["numa_node"])
        self.assertEqual(request["ingress_numa_node"], 1)
        self.assertEqual(request["processing_numa_node"], 0)

    def test_partial_or_overlapping_cpu_placement_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "supplied together"):
            MODULE.RateRequest(
                15.0, 30.0, compute_consumer="dbnull",
                pipeline_stage="unpack", receiver_poll_cpu=13,
            ).validate()
        with self.assertRaisesRegex(ValueError, "must be distinct"):
            MODULE.RateRequest(
                15.0, 30.0, compute_consumer="dbnull",
                pipeline_stage="unpack", receiver_poll_cpu=13,
                worker_cpu_list="14,15,16", sink_cpu_list="16", numa_node=1,
            ).validate()

    def test_ring_creation_uses_compiler_ring_plan_values(self):
        plan = make_plan(0.1, 10.0, compute_consumer="dbnull")
        bundle = MODULE.build_qths_bundle(
            plan, "/tmp/task8c-test"
        )
        prepare = bundle["prepare.sh"]
        self.assertIn(
            f"-k {plan.raw_key} -b {plan.raw_block_bytes} -a 4096 "
            f"-n {plan.raw_ring_blocks}", prepare
        )
        self.assertIn(
            f"-k {plan.compute_key} -b {plan.compute_block_bytes} -a 4096 "
            f"-n {plan.compute_ring_blocks}", prepare
        )
        self.assertIn(
            f"-k {plan.output_key} -b {plan.output_block_bytes} -a 4096 "
            f"-n {plan.output_ring_blocks}", prepare
        )
        self.assertIn("check_ring_owner raw", prepare)
        self.assertIn("check_ring_owner compute", prepare)
        self.assertIn("check_ring_owner output", prepare)
        self.assertIn('tail -n 80 "$run_dir/$name-ring.log"', prepare)

    def test_receive_ring_prepare_reports_owner_log_before_failing(self):
        plan = make_plan(
            30.0, 30.0, compute_consumer="dbnull",
            pipeline_stage="receive",
        )
        prepare = MODULE.build_qths_bundle(
            plan, "/tmp/task8c-receive-ring-diagnostic"
        )["prepare.sh"]
        self.assertIn("check_ring_owner raw", prepare)
        self.assertNotIn("check_ring_owner compute", prepare)
        self.assertNotIn("check_ring_owner output", prepare)
        self.assertIn('echo "$name ring owner exited during prepare"', prepare)
        self.assertIn('tail -n 80 "$run_dir/$name-ring.log"', prepare)

    def test_dbnull_consumes_one_complete_output_transfer_zero_copy(self):
        plan = make_plan(1.0, 30.0, compute_consumer="dbnull")
        bundle = MODULE.build_qths_bundle(plan, "/tmp/task8c-full-pipeline")
        self.assertIn(
            f"dada_dbnull -k {plan.output_key} -s -z -q",
            bundle["start.sh"],
        )
        self.assertNotIn(
            f"dada_dbnull -k {plan.compute_key}", bundle["start.sh"]
        )
        self.assertIn("pipeline-worker.pid", bundle["start.sh"])
        self.assertNotIn("gpu_pressure_writer", bundle["start.sh"])
        self.assertNotIn("gpu-pressure-writer-metrics.json", bundle["start.sh"])
        self.assertIn("output-ring.pid", bundle["prepare.sh"])
        self.assertIn("output-ring.created", bundle["cleanup.sh"])
        for process in ("reader", "pipeline-worker", "worker", "receiver"):
            self.assertIn(
                f'kill -0 "$(cat "$run_dir/{process}.pid")"',
                bundle["start.sh"],
            )
            self.assertIn(f'"$run_dir/{process}.exit"', bundle["start.sh"])
        self.assertIn('exited during readiness', bundle["start.sh"])
        self.assertIn('tail -n 40 "$run_dir/$name.log"', bundle["start.sh"])
        self.assertIn(
            "Receive threads ready",
            bundle["start.sh"],
        )
        self.assertIn("readiness timed out", bundle["start.sh"])
        self.assertIn("report_readiness_state", bundle["start.sh"])

    def test_unpack_stage_drains_compute_ring_without_gpu_pipeline(self):
        plan = make_plan(
            1.0,
            30.0,
            compute_consumer="dbnull",
            pipeline_stage="unpack",
        )
        bundle = MODULE.build_qths_bundle(plan, "/tmp/task8c-unpack-only")
        self.assertIn(
            f"dada_dbnull -k {plan.compute_key} -s -z -q",
            bundle["start.sh"],
        )
        self.assertNotIn("pipeline_worker", bundle["start.sh"])
        self.assertNotIn("output-ring", bundle["prepare.sh"])
        self.assertNotIn("output-ring", bundle["cleanup.sh"])
        self.assertNotIn(f"-k {plan.output_key}", bundle["prepare.sh"])
        self.assertNotIn("output_key", plan.as_dict())
        self.assertNotIn("output_block_bytes", plan.as_dict())
        for process in ("reader", "worker", "receiver"):
            self.assertIn(
                f'kill -0 "$(cat "$run_dir/{process}.pid")"',
                bundle["start.sh"],
            )

    def test_receive_stage_drains_raw_ring_without_unpack_or_compute_ring(self):
        plan = make_plan(
            15.0,
            30.0,
            compute_consumer="dbnull",
            pipeline_stage="receive",
        )

        bundle = MODULE.build_qths_bundle(plan, "/tmp/task8c-receive-only")

        self.assertIn(
            f"dada_dbnull -k {plan.raw_key} -s -z -q",
            bundle["start.sh"],
        )
        self.assertIn(f"-k {plan.raw_key}", bundle["prepare.sh"])
        self.assertNotIn(f"-k {plan.compute_key}", bundle["prepare.sh"])
        self.assertNotIn("compute-ring", bundle["prepare.sh"])
        self.assertNotIn("vdif_unpack_worker", bundle["start.sh"])
        self.assertNotIn("worker.ready", bundle["start.sh"])
        self.assertNotIn("pipeline_worker", bundle["start.sh"])
        self.assertIn("Receive threads ready", bundle["start.sh"])
        self.assertIn('touch "$run_dir/pipeline.ready"', bundle["start.sh"])
        self.assertNotIn("compute_key", plan.as_dict())
        self.assertNotIn("compute_block_bytes", plan.as_dict())

    def test_gpu_stage_uses_only_compute_and_output_rings(self):
        plan = make_plan(
            30.0,
            10.0,
            compute_consumer="dbnull",
            pipeline_stage="gpu",
        )

        bundle = MODULE.build_qths_bundle(
            plan,
            "/tmp/task8c-gpu-only",
        )

        self.assertNotIn("raw-ring", bundle["prepare.sh"])
        self.assertIn("compute-ring", bundle["prepare.sh"])
        self.assertIn("output-ring", bundle["prepare.sh"])
        self.assertNotIn("rdma2dada", bundle["start.sh"])
        self.assertNotIn("vdif_unpack_worker", bundle["start.sh"])
        self.assertNotIn("capture_nic_counters", bundle["start.sh"])
        self.assertIn("pipeline_worker", bundle["start.sh"])
        self.assertIn(
            '--metrics-json "$run_dir/pipeline-worker-metrics.json"',
            bundle["start.sh"],
        )
        self.assertIn('"$project/gpu_pressure_writer"', bundle["start.sh"])
        pressure = MODULE.derive_gpu_pressure_input(plan)
        self.assertIn(
            f"--blocks-per-second {pressure.blocks_per_second}",
            bundle["start.sh"],
        )
        self.assertIn(
            f"--block-count {pressure.block_count}", bundle["start.sh"]
        )
        self.assertIn(
            f"--block-bytes {plan.compute_block_bytes}",
            bundle["start.sh"],
        )
        self.assertIn(' --header "$run_dir/unpacked.header"', bundle["start.sh"])
        self.assertIn(
            ' --metrics-json "$run_dir/gpu-pressure-writer-metrics.json"',
            bundle["start.sh"],
        )
        self.assertIn("input-writer.pid", bundle["start.sh"])
        self.assertNotIn("gpu-input.header", bundle)
        self.assertNotIn("input.dada", bundle["prepare.sh"])
        self.assertNotIn("raw_key", plan.as_dict())
        self.assertIn("compute_key", plan.as_dict())
        self.assertIn("output_key", plan.as_dict())

    def test_gpu_stage_pins_worker_and_sink_from_profile_fields(self):
        plan = dataclasses.replace(
            make_plan(
                12.5, 10.0, compute_consumer="dbnull",
                pipeline_stage="gpu",
            ),
            gpu_worker_cpu=21,
            sink_cpu_list="20",
            numa_node=1,
        )
        plan.source  # ensure the fixture retains a valid resolved contract
        bundle = MODULE.build_qths_bundle(plan, "/tmp/task8c-gpu-placement")
        self.assertIn(
            "/usr/bin/numactl --membind=1 /usr/bin/taskset -c 21 "
            '"$project/pipeline_worker"',
            bundle["start.sh"],
        )
        self.assertIn(
            "/usr/bin/numactl --membind=1 /usr/bin/taskset -c 20 dada_dbnull",
            bundle["start.sh"],
        )
        self.assertIn("TASK8C_NUMA_NODE=1", bundle["prepare.sh"])

    def test_gpu_stage_can_wrap_only_pipeline_worker_with_nsys(self):
        plan = make_plan(
            75.0, 10.0, compute_consumer="dbnull", pipeline_stage="gpu"
        )
        bundle = MODULE.build_qths_bundle(
            plan,
            "/tmp/task8c-gpu-nsys",
            pipeline_profiler="nsys",
            nsys_path="/usr/local/cuda-12.8/bin/nsys",
        )

        self.assertIn('mkdir -p "$run_dir/nsys"', bundle["start.sh"])
        self.assertIn(
            "/usr/local/cuda-12.8/bin/nsys profile "
            "--trace=cuda,nvtx,osrt --sample=none --cpuctxsw=none "
            "--force-overwrite=true "
            "--output=\"$run_dir/nsys/pipeline-worker\" ",
            bundle["start.sh"],
        )
        self.assertIn(
            '"$project/pipeline_worker" "$run_dir/resolved_observation.json"',
            bundle["start.sh"],
        )
        self.assertNotIn("nsys", bundle["reader_start.sh"] if "reader_start.sh" in bundle else "")

    def test_default_gpu_stage_does_not_enable_nsys(self):
        plan = make_plan(
            75.0, 10.0, compute_consumer="dbnull", pipeline_stage="gpu"
        )
        bundle = MODULE.build_qths_bundle(plan, "/tmp/task8c-gpu-no-nsys")
        self.assertNotIn("nsys profile", bundle["start.sh"])

    def test_pipeline_profiler_is_rejected_outside_gpu_stage(self):
        with self.assertRaisesRegex(
            ValueError, "pipeline profiler requires gpu pipeline_stage"
        ):
            MODULE.build_qths_bundle(
                make_plan(1.0, 10.0, compute_consumer="dbnull"),
                "/tmp/task8c-full-nsys",
                pipeline_profiler="nsys",
                nsys_path="/usr/local/cuda-12.8/bin/nsys",
            )

    def test_pipeline_profiler_request_is_gpu_only(self):
        request = MODULE.RateRequest(
            75.0, 10.0, compute_consumer="dbnull",
            pipeline_stage="full", pipeline_profiler="nsys",
        )
        with self.assertRaisesRegex(
            ValueError, "pipeline_profiler requires gpu pipeline_stage"
        ):
            request.validate()

    def test_pipeline_profiler_cli_is_explicit_and_defaults_off(self):
        parser = MODULE._build_parser()
        common = [
            "--aggregate-gbps", "75", "--pipeline-stage", "gpu",
            "--compute-consumer", "dbnull", "--dry-run",
        ]
        self.assertEqual(parser.parse_args(common).pipeline_profiler, "none")
        self.assertEqual(
            parser.parse_args(common + ["--pipeline-profiler", "nsys"])
            .pipeline_profiler,
            "nsys",
        )

    def test_backend_profiler_setting_reaches_generated_gpu_bundle(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            backend = MODULE.SshBackend(
                transport=RecordingTransport(),
                project_root=root,
                pipeline_profiler="nsys",
            )
            backend.local_run_dir = root
            backend.remote_run_dir = "/tmp/task8c-profile-bundle"
            bundle_root = backend._write_bundle(
                make_plan(
                    75.0, 10.0, compute_consumer="dbnull",
                    pipeline_stage="gpu",
                ),
                "",
            )
            start = (bundle_root / "qths" / "start.sh").read_text()
        self.assertIn(
            "/usr/local/cuda-12.8/bin/nsys profile", start
        )

    def test_gpu_stage_preserves_compiler_input_header(self):
        plan = make_plan(
            30.0, 10.0, compute_consumer="dbnull", pipeline_stage="gpu"
        )
        bundle = MODULE.build_qths_bundle(plan, "/tmp/task8c-gpu-header")
        self.assertEqual(
            bundle["unpacked.header"], plan.artifact_files["unpacked.header"]
        )
        self.assertNotIn("gpu-input.header", bundle)

    def test_gpu_pressure_input_rounds_up_each_second_for_any_target_rate(self):
        plan = make_plan(
            30.0, 1.0, compute_consumer="dbnull", pipeline_stage="gpu"
        )
        pressure = MODULE.derive_gpu_pressure_input(plan)
        target_bytes_per_second = 30_000_000_000 // 8
        self.assertEqual(
            pressure.blocks_per_second,
            math.ceil(target_bytes_per_second / plan.compute_block_bytes),
        )
        self.assertEqual(
            pressure.bytes_per_second,
            pressure.blocks_per_second * plan.compute_block_bytes,
        )
        self.assertGreaterEqual(pressure.bytes_per_second, target_bytes_per_second)
        self.assertEqual(pressure.block_count, pressure.blocks_per_second)

    def test_gpu_result_reports_block_aligned_pressure_not_zero_senders(self):
        plan = make_plan(
            12.5, 3.0, compute_consumer="dbnull", pipeline_stage="gpu"
        )
        result = {
            "plan": plan.as_dict(),
            "senders": [],
            "statistics": {
                "input_writer": {"actual_payload_gbps": 12.75},
                "gpu": {"metrics": {"active_input_payload_gbps": 90.0}},
            },
        }
        self.assertEqual(
            MODULE._actual_result_payload_gbps(result), 12.75
        )

    def test_gpu_result_never_falls_back_to_gpu_or_planned_rate(self):
        plan = make_plan(
            12.5, 3.0, compute_consumer="dbnull", pipeline_stage="gpu"
        )
        result = {
            "plan": plan.as_dict(),
            "senders": [],
            "statistics": {
                "input_writer": {},
                "gpu": {"metrics": {"active_input_payload_gbps": 90.0}},
            },
        }
        with self.assertRaisesRegex(
            ValueError, "input_writer.actual_payload_gbps"
        ):
            MODULE._actual_result_payload_gbps(result)

    def test_gpu_suite_summary_names_writer_actual_rate_as_source(self):
        plan = make_plan(
            12.5, 3.0, compute_consumer="dbnull", pipeline_stage="gpu"
        )
        with tempfile.TemporaryDirectory() as directory:
            summary = MODULE.run_rate_sequence(
                plan,
                lambda: FakeBackend(plan),
                pathlib.Path(directory),
                warmup_runs=0,
                measured_runs=1,
            )
        self.assertEqual(
            summary["actual_aggregate_gbps_source"],
            "input_writer.actual_payload_gbps",
        )

    def test_gpu_statistics_require_every_configured_input_and_output_block(self):
        plan = make_plan(
            2.75, 2.0, compute_consumer="dbnull", pipeline_stage="gpu"
        )
        pressure = MODULE.derive_gpu_pressure_input(plan)
        statistics = {
            "input_writer": {
                "blocks_per_second": pressure.blocks_per_second,
                "planned_blocks": pressure.block_count,
                "published_blocks": pressure.block_count,
                "block_bytes": plan.compute_block_bytes,
                "published_bytes": pressure.total_bytes,
                "active_elapsed_ns": int(
                    plan.duration_seconds * 1_000_000_000
                ),
                "actual_payload_gbps": (
                    pressure.bytes_per_second * 8 / 1_000_000_000
                ),
                "eod_sent": True,
            },
            "gpu": {
                "completed": True,
                "metrics": {
                    "execution_mode": "SYNCHRONOUS_DIRECT",
                    "inflight_blocks": 1,
                    "blocks": pressure.block_count,
                    "input_bytes": pressure.total_bytes,
                    "output_bytes": pressure.block_count * plan.output_block_bytes,
                    "transfer_elapsed_ns": 2_000_000_000,
                    "input_payload_gbps": pressure.total_bytes * 8 / 2_000_000_000,
                },
            },
            "output": {
                "consumer": "dada_dbnull",
                "exit_code": 0,
                "zero_copy": True,
                "single_transfer": True,
            },
        }
        MODULE._validate_statistics(statistics, plan, "")
        statistics["gpu"]["metrics"]["blocks"] -= 1
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE._validate_statistics(statistics, plan, "")
        self.assertIn("gpu-statistics", raised.exception.argv)

    def test_gpu_statistics_reject_writer_count_deficit(self):
        plan = make_plan(
            2.75, 2.0, compute_consumer="dbnull", pipeline_stage="gpu"
        )
        pressure = MODULE.derive_gpu_pressure_input(plan)
        statistics = {
            "input_writer": {
                "published_blocks": pressure.block_count - 1,
                "published_bytes": pressure.total_bytes - plan.compute_block_bytes,
                "eod_sent": True,
            },
            "gpu": {
                "completed": True,
                "metrics": {
                    "execution_mode": "SYNCHRONOUS_DIRECT",
                    "inflight_blocks": 1,
                    "blocks": pressure.block_count,
                    "input_bytes": pressure.total_bytes,
                    "output_bytes": pressure.block_count * plan.output_block_bytes,
                    "transfer_elapsed_ns": 2_000_000_000,
                    "input_payload_gbps": pressure.total_bytes * 8 / 2_000_000_000,
                },
            },
            "output": {
                "consumer": "dada_dbnull",
                "exit_code": 0,
                "zero_copy": True,
                "single_transfer": True,
            },
        }
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE._validate_statistics(statistics, plan, "")
        self.assertIn("gpu-statistics", raised.exception.argv)
        self.assertIn("input_writer.published_blocks", raised.exception.stderr)

    def test_gpu_statistics_reject_writer_rate_deficit(self):
        plan = make_plan(
            2.75, 2.0, compute_consumer="dbnull", pipeline_stage="gpu"
        )
        pressure = MODULE.derive_gpu_pressure_input(plan)
        planned_gbps = pressure.bytes_per_second * 8 / 1_000_000_000
        statistics = {
            "input_writer": {
                "blocks_per_second": pressure.blocks_per_second,
                "planned_blocks": pressure.block_count,
                "published_blocks": pressure.block_count,
                "block_bytes": plan.compute_block_bytes,
                "published_bytes": pressure.total_bytes,
                "active_elapsed_ns": int(plan.duration_seconds * 1_200_000_000),
                "actual_payload_gbps": planned_gbps / 1.2,
                "eod_sent": True,
            },
            "gpu": {
                "completed": True,
                "metrics": {
                    "execution_mode": "SYNCHRONOUS_DIRECT",
                    "inflight_blocks": 1,
                    "blocks": pressure.block_count,
                    "input_bytes": pressure.total_bytes,
                    "output_bytes": pressure.block_count * plan.output_block_bytes,
                    "transfer_elapsed_ns": 1_000_000_000,
                    "input_payload_gbps": planned_gbps,
                },
            },
            "output": {
                "consumer": "dada_dbnull",
                "exit_code": 0,
                "zero_copy": True,
                "single_transfer": True,
            },
        }
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE._validate_statistics(statistics, plan, "")
        self.assertIn("input_writer.actual_payload_gbps", raised.exception.stderr)

    def test_staged_gpu_statistics_require_closed_ordered_lifecycle(self):
        plan = make_plan(
            2.75, 2.0, compute_consumer="dbnull", pipeline_stage="gpu",
            cuda_pipeline_mode="STAGED_PIPELINE", cuda_inflight_blocks=3,
        )
        pressure = MODULE.derive_gpu_pressure_input(plan)
        output_bytes = pressure.block_count * plan.output_block_bytes
        statistics = {
            "input_writer": {
                "blocks_per_second": pressure.blocks_per_second,
                "planned_blocks": pressure.block_count,
                "published_blocks": pressure.block_count,
                "block_bytes": plan.compute_block_bytes,
                "published_bytes": pressure.total_bytes,
                "active_elapsed_ns": int(
                    plan.duration_seconds * 1_000_000_000
                ),
                "actual_payload_gbps": (
                    pressure.bytes_per_second * 8 / 1_000_000_000
                ),
                "eod_sent": True,
            },
            "gpu": {
                "completed": True,
                "metrics": {
                    "execution_mode": "STAGED_PIPELINE",
                    "inflight_blocks": 3,
                    "blocks": pressure.block_count,
                    "submitted_blocks": pressure.block_count,
                    "completed_blocks": pressure.block_count,
                    "published_blocks": pressure.block_count,
                    "max_inflight": 3,
                    "cuda_h2d_stream_count": 1,
                    "cuda_compute_stream_count": 3,
                    "cuda_d2h_stream_count": 3,
                    "cuda_submission_policy": "ONE_BLOCK_H2D_LOOKAHEAD",
                    "h2d_lookahead_submission_count": max(
                        pressure.block_count - 1, 0
                    ),
                    "h2d_lookahead_eod_flush_count": (
                        1 if pressure.block_count else 0
                    ),
                    "h2d_compute_overlap_sample_count": max(
                        pressure.block_count - 1, 0
                    ),
                    "h2d_compute_overlap_ns_total": 1_000_000,
                    "h2d_compute_overlap_ns_max": 500_000,
                    "input_bytes": pressure.total_bytes,
                    "output_bytes": output_bytes,
                    "input_staging_bytes": 0,
                    "input_staging_copy_ns_total": 0,
                    "input_staging_copy_ns_max": 0,
                    "input_ring_cuda_registered": True,
                    "registered_ring_blocks": plan.compute_ring_blocks,
                    "registered_ring_bytes": (
                        plan.compute_ring_blocks * plan.compute_block_bytes
                    ),
                    "input_ring_registration_ns": 75_000_000,
                    "output_staging_bytes": output_bytes,
                    "active_elapsed_ns": 2_000_000_000,
                    "active_input_payload_gbps": (
                        pressure.total_bytes * 8 / 2_000_000_000
                    ),
                    "transfer_elapsed_ns": 2_000_000_000,
                    "input_payload_gbps": (
                        pressure.total_bytes * 8 / 2_000_000_000
                    ),
                },
            },
            "output": {
                "consumer": "dada_dbnull",
                "exit_code": 0,
                "zero_copy": True,
                "single_transfer": True,
            },
        }
        MODULE._validate_statistics(statistics, plan, "")
        statistics["gpu"]["metrics"]["published_blocks"] -= 1
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE._validate_statistics(statistics, plan, "")
        self.assertIn("published_blocks", raised.exception.stderr)
        statistics["gpu"]["metrics"]["published_blocks"] += 1
        del statistics["gpu"]["metrics"]["cuda_h2d_stream_count"]
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE._validate_statistics(statistics, plan, "")
        self.assertIn("cuda_h2d_stream_count", raised.exception.stderr)
        statistics["gpu"]["metrics"]["cuda_h2d_stream_count"] = 1
        del statistics["gpu"]["metrics"]["cuda_submission_policy"]
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE._validate_statistics(statistics, plan, "")
        self.assertIn("cuda_submission_policy", raised.exception.stderr)
        statistics["gpu"]["metrics"]["cuda_submission_policy"] = (
            "ONE_BLOCK_H2D_LOOKAHEAD"
        )
        del statistics["gpu"]["metrics"]["active_elapsed_ns"]
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE._validate_statistics(statistics, plan, "")
        self.assertIn("active_elapsed_ns", raised.exception.stderr)

    def test_full_result_rate_uses_sender_wire_rate_not_gpu_elapsed(self):
        result = {
            "plan": {"pipeline_stage": "full"},
            "statistics": {
                "gpu": {"metrics": {
                    "active_input_payload_gbps": 29.5,
                    "input_payload_gbps": 4.9,
                }}
            },
            "senders": [
                {"actual_payload_gbps": 14.9999999},
                {"actual_payload_gbps": 14.9999998},
            ],
        }
        self.assertAlmostEqual(
            MODULE._actual_result_payload_gbps(result), 29.9999997
        )

    def test_process_supervisor_persists_lifecycle_ledger(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            script = root / "supervise.py"
            exit_path = root / "pipeline-worker.exit"
            script.write_text(MODULE.build_process_supervisor())
            completed = subprocess.run(
                [sys.executable, str(script), str(exit_path), "/bin/sh", "-c", "exit 0"],
                text=True,
                capture_output=True,
                check=False,
            )
            ledger = json.loads(
                (root / "pipeline-worker.process.json").read_text()
            )

        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertEqual(ledger["role"], "pipeline-worker")
        self.assertEqual(ledger["argv"], ["/bin/sh", "-c", "exit 0"])
        self.assertGreater(ledger["pid"], 0)
        self.assertEqual(ledger["state"], "EXITED")
        self.assertEqual(ledger["returncode"], 0)
        self.assertIsNotNone(ledger["started_utc"])
        self.assertIsNotNone(ledger["ended_utc"])

    def test_receive_stage_passes_explicit_rdma_queue_parameters(self):
        plan = dataclasses.replace(
            make_plan(
                15.0,
                30.0,
                compute_consumer="dbnull",
                pipeline_stage="receive",
            ),
            receiver_poll_batch=32,
            receiver_wr_num=1024,
        )

        bundle = MODULE.build_qths_bundle(
            plan, "/tmp/task8c-rdma-queue-parameters"
        )

        self.assertIn(
            '--poll-batch 32 --recv-wr-num 1024',
            bundle["start.sh"],
        )
        self.assertNotIn('--send_n', bundle["start.sh"])
        self.assertNotIn('--nsge', bundle["start.sh"])
        self.assertEqual(plan.as_dict()["receiver_poll_batch"], 32)
        self.assertEqual(plan.as_dict()["receiver_wr_num"], 1024)

    def test_receive_stage_uses_tuned_rdma_queue_defaults(self):
        request = MODULE.RateRequest(
            15.0,
            30.0,
            compute_consumer="dbnull",
            pipeline_stage="receive",
        )

        self.assertEqual(request.receiver_poll_batch, 32)
        self.assertEqual(request.receiver_wr_num, 1024)

        plan = make_plan(
            15.0,
            30.0,
            compute_consumer="dbnull",
            pipeline_stage="receive",
        )
        bundle = MODULE.build_qths_bundle(plan, "/tmp/task8c-default-rdma-queue")
        self.assertIn(
            '--poll-batch 32 --recv-wr-num 1024',
            bundle["start.sh"],
        )

    def test_direct_receiver_queue_geometry_is_rejected_early(self):
        with self.assertRaisesRegex(ValueError, "queue parameters"):
            MODULE.RateRequest(15.0, 30.0, receiver_wr_num=0).validate()
        with self.assertRaisesRegex(ValueError, "queue parameters"):
            MODULE.RateRequest(
                15.0, 30.0, receiver_poll_batch=33, receiver_wr_num=32
            ).validate()

    def test_unpack_missing_per_second_diagnostics_are_opt_in(self):
        default_plan = make_plan(
            15.0,
            30.0,
            compute_consumer="dbnull",
            pipeline_stage="unpack",
        )
        default_bundle = MODULE.build_qths_bundle(
            default_plan, "/tmp/task8c-unpack-default-diagnostics"
        )
        self.assertNotIn("--diagnostics missing-per-second",
                         default_bundle["start.sh"])

        diagnostic_plan = dataclasses.replace(
            default_plan, unpack_missing_per_second=True
        )
        diagnostic_bundle = MODULE.build_qths_bundle(
            diagnostic_plan, "/tmp/task8c-unpack-second-diagnostics"
        )
        self.assertIn("--diagnostics missing-per-second",
                      diagnostic_bundle["start.sh"])
        self.assertTrue(
            diagnostic_plan.as_dict()["unpack_missing_per_second"]
        )

    def test_unpack_timing_request_is_opt_in_and_only_for_unpack_stages(self):
        self.assertFalse(MODULE.RateRequest(1.0, 1.0).unpack_timing_diagnostics)
        parser = MODULE._build_parser()
        common = ["--aggregate-gbps", "1", "--pipeline-stage", "unpack",
                  "--compute-consumer", "dbnull", "--dry-run"]
        self.assertFalse(parser.parse_args(common).unpack_timing_diagnostics)
        self.assertTrue(parser.parse_args(
            common + ["--unpack-timing-diagnostics", "--unpack-missing-per-second"]
        ).unpack_timing_diagnostics)
        with mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
            self.assertEqual(MODULE.main(common + ["--unpack-timing-diagnostics"]), 0)
        self.assertIs(json.loads(stdout.getvalue())["unpack_timing_diagnostics"], True)
        for stage in ("unpack", "full"):
            request = MODULE.RateRequest(1.0, 1.0, pipeline_stage=stage,
                                         compute_consumer="dbnull",
                                         unpack_timing_diagnostics=True)
            request.validate()
        for stage in ("receive", "gpu"):
            with self.assertRaisesRegex(ValueError, "unpack_timing_diagnostics"):
                MODULE.RateRequest(1.0, 1.0, pipeline_stage=stage,
                                   compute_consumer="dbnull",
                                   unpack_timing_diagnostics=True).validate()

    def test_unpack_timing_launch_matches_argv_ledger_and_combines_selectors(self):
        base = make_plan(1.0, 1.0, pipeline_stage="unpack",
                         compute_consumer="dbnull")
        for timing in (False, True):
            for missing in (False, True):
                plan = dataclasses.replace(base, unpack_timing_diagnostics=timing,
                                           unpack_missing_per_second=missing)
                bundle = MODULE.build_qths_bundle(plan, "/tmp/timing-flags")
                ledger = json.loads(bundle["worker-argv.json"])
                self.assertEqual(ledger.count("timing"), int(timing))
                self.assertEqual(ledger.count("missing-per-second"), int(missing))
                self.assertEqual(bundle["start.sh"].count("--diagnostics timing"),
                                 int(timing))
                self.assertEqual(plan.as_dict()["unpack_timing_diagnostics"], timing)

    def test_timing_parser_rejects_absent_disabled_malformed_or_duplicate(self):
        self.assertEqual(MODULE._parse_unpack_timing_diagnostics("old log", False),
                         {"enabled": False, "available": False})
        for log in ("old log", 'VDIF unpack timing diagnostics: {"enabled":false}',
                    'VDIF unpack timing diagnostics: {broken}',
                    'VDIF unpack timing diagnostics: {"enabled":true,"available":true}'):
            with self.assertRaises(MODULE.StageError):
                MODULE._parse_unpack_timing_diagnostics(log, True)
        timing = {
            "enabled": True, "available": True,
            **{name: {"samples": 1, "total_ns": 20, "max_ns": 20}
               for name in ("worker_parse", "worker_copy", "parse_workers",
                            "copy_workers", "prepare_missing", "lease_wait",
                            "writer_copy", "writer_commit")},
            "worker_copy_bytes": 120, "prepare_missing_zero_calls": 3,
            "prepare_missing_zero_bytes": 120, "writer_copy_bytes": 240,
            "workers": [{"index": 0, "cpu": 16,
                         "parse": {"samples": 1, "total_ns": 20, "max_ns": 20},
                         "copy": {"samples": 1, "total_ns": 20, "max_ns": 20},
                         "copy_bytes": 120}],
        }
        log = "[INFO] VDIF unpack timing diagnostics: " + json.dumps(timing) + "\n"
        self.assertEqual(MODULE._parse_unpack_timing_diagnostics(log, True), timing)
        with self.assertRaises(MODULE.StageError):
            MODULE._parse_unpack_timing_diagnostics(log + log, True)
        for bad in (True, -1, "20", 21):
            malformed = json.loads(json.dumps(timing))
            malformed["worker_copy"]["max_ns"] = bad
            with self.assertRaises(MODULE.StageError):
                MODULE._parse_unpack_timing_diagnostics(
                    "VDIF unpack timing diagnostics: " + json.dumps(malformed), True)

    def test_unpack_start_delay_adds_worker_pre_timeline_policy(self):
        plan = dataclasses.replace(
            make_plan(
                15.0,
                30.0,
                compute_consumer="dbnull",
                pipeline_stage="unpack",
            ),
            unpack_start_delay_seconds=1,
            preparation_groups=227_108,
        )
        bundle = MODULE.build_qths_bundle(plan, "/tmp/task8c-unpack-delay")
        self.assertIn("--pre-timeline-policy discard", bundle["start.sh"])
        self.assertIn(
            "--pre-timeline-policy",
            json.loads(bundle["worker-argv.json"]),
        )

    def test_receive_queue_cli_parameters_are_recorded_in_dry_run(self):
        with mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
            return_code = MODULE.main([
                "--aggregate-gbps", "15",
                "--duration-seconds", "30",
                "--compute-consumer", "dbnull",
                "--pipeline-stage", "receive",
                "--receiver-poll-batch", "32",
                "--receiver-wr-num", "1024",
                "--dry-run",
            ])
        self.assertEqual(return_code, 0)
        rendered = json.loads(stdout.getvalue())
        self.assertEqual(rendered["receiver_poll_batch"], 32)
        self.assertEqual(rendered["receiver_wr_num"], 1024)

    def test_receive_stage_accepts_explicit_single_station_sender(self):
        with mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
            try:
                return_code = MODULE.main([
                    "--aggregate-gbps", "15",
                    "--duration-seconds", "30",
                    "--compute-consumer", "dbnull",
                    "--pipeline-stage", "receive",
                    "--station-id", "101",
                    "--sender-source-port", "41001",
                    "--dry-run",
                ])
            except SystemExit as error:
                self.fail(f"single-Station CLI was rejected: {error}")
        self.assertEqual(return_code, 0)
        rendered = json.loads(stdout.getvalue())
        self.assertEqual(rendered["station_id"], 101)
        self.assertEqual(rendered["sender_source_port"], 41001)

    def test_single_station_selection_is_receive_only(self):
        with self.assertRaisesRegex(ValueError, "station_id requires receive"):
            MODULE.RateRequest(
                15.0,
                30.0,
                compute_consumer="dbnull",
                pipeline_stage="unpack",
                station_id=101,
                sender_source_port=41001,
            ).validate()

    def test_receive_stage_requires_dbnull(self):
        MODULE.RateRequest(
            15.0,
            30.0,
            compute_consumer="dbnull",
            pipeline_stage="receive",
        ).validate()
        with self.assertRaisesRegex(ValueError, "receive pipeline_stage requires dbnull"):
            MODULE.RateRequest(
                15.0,
                30.0,
                compute_consumer="dbdisk",
                pipeline_stage="receive",
            ).validate()

    def test_receive_stage_statistics_require_exact_receiver_and_raw_consumer(self):
        plan = make_plan(
            15.0,
            30.0,
            compute_consumer="dbnull",
            pipeline_stage="receive",
        )
        records = plan.group_count * plan.nant
        receiver = (
            f"Receive summary: accepted={records}, wrong_length=0, "
            f"published={records}, blocks=1, partial_blocks=1, "
            "cq_tail_records=0\n"
        )
        statistics = MODULE.parse_receive_statistics(
            receiver,
            {
                "consumer": "dada_dbnull",
                "exit_code": 0,
                "zero_copy": True,
                "single_transfer": True,
            },
        )

        MODULE._validate_statistics(statistics, plan, "")
        self.assertNotIn("unpack", statistics)
        self.assertEqual(statistics["raw"]["consumer"], "dada_dbnull")

        statistics["receiver"]["accepted"] -= 1
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE._validate_statistics(statistics, plan, "")
        self.assertEqual(raised.exception.classification, "PERFORMANCE_FAIL")

    def test_direct_receiver_summary_is_parsed(self):
        receiver = (
            "[RDMA] Receive summary: accepted=99, wrong_length=1, zeroed=1, "
            "published=100, blocks=1, partial_blocks=1, cq_tail_records=4\n"
            "[RDMA] Direct receive summary: poll_calls=10, empty_polls=3, "
            "full_polls=2, reposted_wrs=100, repost_failures=0, "
            "repost_batches=7, min_posted_wrs=900, "
            "poll_batch_high_watermark=32, "
            "completion_to_repost_ns_total=1234, "
            "completion_to_repost_ns_max=80, "
            "drain_duration_ns=1000042000, "
            "completions_after_stop=17, exit_reason=DRAIN_DEADLINE\n"
        )
        parsed = MODULE._parse_receiver_statistics(receiver)
        self.assertEqual(parsed["zeroed"], 1)
        self.assertEqual(parsed["published"], 100)
        self.assertEqual(parsed["direct"]["repost_batches"], 7)
        self.assertEqual(
            parsed["direct"]["poll_batch_high_watermark"], 32
        )
        self.assertEqual(parsed["direct"]["drain_duration_ns"], 1000042000)
        self.assertEqual(parsed["direct"]["completions_after_stop"], 17)
        self.assertEqual(parsed["direct"]["exit_reason"], "DRAIN_DEADLINE")

    def test_unpack_stage_dbnull_statistics_do_not_require_gpu_marker(self):
        plan = make_plan(
            0.1,
            10.0,
            compute_consumer="dbnull",
            pipeline_stage="unpack",
        )
        records = plan.group_count * plan.nant
        receiver = (
            f"Receive summary: accepted={records}, wrong_length=0, "
            f"published={records}, blocks=1, partial_blocks=1, "
            "cq_tail_records=0\n"
        )
        worker = (
            "VDIF unpack statistics: "
            f"records={records} accepted={records} bad_header=0 invalid_data=0 "
            "unknown_station=0 duplicate=0 late=0 out_of_range=0 "
            f"complete_groups={plan.group_count} incomplete_groups=0 "
            f"fully_missing_groups=0 missing_station=0/{records} "
            "large_gap_advances=0/0 max_station_ordinal_skew=0 "
            "raw_blocks_single=0 raw_blocks_mixed=1 "
            "max_station_records_per_raw_block=1 max_consecutive_station_records=1 "
            "payload_copies=100/409600 emitted_blocks=1 emitted_bytes=409600 "
            "writer_acquire=1 commit=1 blocks=1 bytes=409600 "
            "acquire_wait_ns=10 writer_queue_hwm=1 writer_queue_capacity=8 "
            "writer_enqueue_wait_ns=20 "
            "raw_block_service=1/1000/1000/1000/1000 "
            "raw_block_arrival=0/0/0/0/0 timing_quantization_ns=10000\n"
            f"VDIF unpack station statistics: antenna=0 station=101 "
            f"observed={plan.group_count} accepted={plan.group_count} late=0 "
            f"highest_ordinal={plan.group_count - 1}\n"
            f"VDIF unpack station statistics: antenna=1 station=102 "
            f"observed={plan.group_count} accepted={plan.group_count} late=0 "
            f"highest_ordinal={plan.group_count - 1}\n"
            "VDIF unpack transfer completed\n"
        )
        statistics = MODULE.parse_qths_statistics(
            receiver,
            worker,
            {
                "consumer": "dada_dbnull",
                "exit_code": 0,
                "zero_copy": True,
                "single_transfer": True,
            },
            expect_pipeline_worker=False,
        )
        self.assertNotIn("gpu", statistics)
        MODULE._validate_statistics(statistics, plan, "")

    def test_unpack_start_accepts_loss_only_during_preparation(self):
        plan = dataclasses.replace(
            make_plan(
                15.0,
                30.0,
                compute_consumer="dbnull",
                pipeline_stage="unpack",
            ),
            unpack_start_delay_seconds=1,
            preparation_groups=227_108,
            packets_per_second=227_108,
        )
        formal_records = plan.group_count * plan.nant
        statistics = {
            "receiver": {
                "accepted": formal_records + 400_000,
                "published": formal_records + 400_000,
                "wrong_length": 0,
                "cq_errors": 0,
            },
            "unpack": {
                "records": formal_records,
                "accepted": formal_records,
                "bad_header": 0,
                "invalid_data": 0,
                "unknown_station": 0,
                "duplicate": 0,
                "late": 0,
                "out_of_range": 0,
                "complete_groups": plan.group_count,
                "incomplete_groups": 0,
                "fully_missing_groups": 0,
                "missing_station": 0,
            },
            "compute": {
                "consumer": "dada_dbnull",
                "exit_code": 0,
                "zero_copy": True,
                "single_transfer": True,
            },
        }

        MODULE._validate_statistics(statistics, plan, "")

    def test_unpack_missing_per_second_statistics_are_parsed_and_reconciled(self):
        plan = make_plan(
            0.1,
            2.0,
            compute_consumer="dbnull",
            pipeline_stage="unpack",
        )
        records = plan.group_count * plan.nant
        receiver = (
            f"Receive summary: accepted={records - 3}, wrong_length=0, "
            f"published={records - 3}, blocks=1, partial_blocks=1, "
            "cq_tail_records=0\n"
        )
        worker = (
            "VDIF unpack statistics: "
            f"records={records - 3} accepted={records - 3} "
            "bad_header=0 invalid_data=0 unknown_station=0 duplicate=0 "
            "late=0 out_of_range=0 "
            f"complete_groups={plan.group_count - 2} incomplete_groups=2 "
            f"fully_missing_groups=1 missing_station=3/{records} "
            "large_gap_advances=0/0 max_station_ordinal_skew=0 "
            "raw_blocks_single=0 raw_blocks_mixed=1 "
            "max_station_records_per_raw_block=1 "
            "max_consecutive_station_records=1 "
            "payload_copies=100/409600 emitted_blocks=1 emitted_bytes=409600 "
            "writer_acquire=1 commit=1 blocks=1 bytes=409600 "
            "acquire_wait_ns=10 writer_queue_hwm=1 writer_queue_capacity=8 "
            "writer_enqueue_wait_ns=20 "
            "raw_block_service=1/1000/1000/1000/1000 "
            "raw_block_arrival=0/0/0/0/0 timing_quantization_ns=10000\n"
            f"VDIF unpack station statistics: antenna=0 station=101 "
            f"observed={plan.group_count - 1} accepted={plan.group_count - 1} "
            f"late=0 highest_ordinal={plan.group_count - 1}\n"
            f"VDIF unpack station statistics: antenna=1 station=102 "
            f"observed={plan.group_count - 2} accepted={plan.group_count - 2} "
            f"late=0 highest_ordinal={plan.group_count - 1}\n"
            "VDIF missing per second: second_index=0 "
            "vdif_seconds=3283200 missing=1\n"
            "VDIF missing per second: second_index=1 "
            "vdif_seconds=3283201 missing=2\n"
            "VDIF unpack transfer completed\n"
        )
        statistics = MODULE.parse_qths_statistics(
            receiver,
            worker,
            {
                "consumer": "dada_dbnull",
                "exit_code": 0,
                "zero_copy": True,
                "single_transfer": True,
            },
            expect_pipeline_worker=False,
            expect_missing_per_second=True,
        )
        self.assertEqual(
            statistics["unpack"]["missing_packets_per_second"],
            [
                {"second_index": 0, "vdif_seconds": 3283200, "missing": 1},
                {"second_index": 1, "vdif_seconds": 3283201, "missing": 2},
            ],
        )

        inconsistent = worker.replace("missing=2", "missing=1")
        with self.assertRaises(MODULE.StageError):
            MODULE.parse_qths_statistics(
                receiver,
                inconsistent,
                {
                    "consumer": "dada_dbnull",
                    "exit_code": 0,
                    "zero_copy": True,
                    "single_transfer": True,
                },
                expect_pipeline_worker=False,
                expect_missing_per_second=True,
            )

    def test_hf_controller_does_not_ssh_back_through_hf(self):
        argv = MODULE.build_ssh_argv(
            "qths1", ["date", "-u", "+%s"], "/tmp/task8c-known-hosts"
        )
        self.assertEqual(argv[0], "ssh")
        self.assertIn("qths1", argv)
        self.assertNotIn("HF", argv)
        self.assertEqual(argv[-3:], ["date", "-u", "+%s"])

    def test_rate_plan_preserves_unaligned_finite_transfer_boundary(self):
        plan = make_plan(1.0, 10.0, batch_packets=16)
        self.assertEqual(plan.per_station_gbps, 0.5)
        self.assertEqual(plan.record_bytes, 4128)
        self.assertEqual(plan.group_count, math.ceil(625_000_000 / 4128))
        self.assertNotEqual(plan.group_count % 16, 0)
        self.assertNotEqual((plan.group_count * 2) % plan.records_per_block, 0)
        self.assertGreaterEqual(plan.group_count * plan.record_bytes * 8, 5_000_000_000)

    def test_sender_configs_share_geometry_and_start_time(self):
        plan = make_plan(1.0, 10.0, batch_packets=16)
        first = MODULE.build_sender_config(
            plan, 101, "174.0.1.100", 41001, "2030-01-01-00:03:00"
        )
        second = MODULE.build_sender_config(
            plan, 102, "174.0.1.101", 42001, "2030-01-01-00:03:00"
        )
        self.assertEqual(first["time"], second["time"])
        self.assertEqual(first["time"]["group_count"], plan.group_count)
        self.assertEqual(first["transmit"]["target_gbps"], 0.5)
        self.assertEqual(first["station"]["station_id"], 101)
        self.assertEqual(second["station"]["station_id"], 102)
        self.assertEqual(first["destination"], second["destination"])

    def test_sender_starts_one_vdif_second_before_formal_timeline(self):
        base = make_plan(
            15.0,
            30.0,
            compute_consumer="dbnull",
            pipeline_stage="unpack",
        )
        source = base.source
        resolved_plan = dict(base.resolved_plan)
        resolved_plan["source_json"] = json.dumps(source)
        plan = dataclasses.replace(
            base,
            resolved_plan=resolved_plan,
            unpack_start_delay_seconds=1,
            preparation_groups=227_108,
            packets_per_second=227_108,
        )

        sender = MODULE.build_sender_config(
            plan, 101, "174.0.1.100", 41001, "2030-01-01-00:03:00"
        )

        self.assertEqual(sender["packet"]["sample_interval_ps"], "1000000")
        self.assertEqual(sender["time"]["groups_per_second"], 227_108)
        self.assertEqual(
            sender["time"]["start_seconds"],
            plan.resolved_plan["resolved"]["group_start_seconds"] - 1,
        )
        self.assertEqual(
            sender["time"]["group_count"], plan.group_count + 227_108
        )
        self.assertAlmostEqual(
            sender["transmit"]["target_gbps"], 7.500014592
        )

    def test_sender_source_ports_are_deterministic_per_run_and_distinct(self):
        first = MODULE.derive_sender_source_ports("suite-a-measured-01")
        repeated = MODULE.derive_sender_source_ports("suite-a-measured-01")
        second_run = MODULE.derive_sender_source_ports("suite-a-measured-02")
        self.assertEqual(first, repeated)
        self.assertNotEqual(first, second_run)
        self.assertTrue(40000 <= first[0] < 50000)
        self.assertTrue(50000 <= first[1] < 60000)
        self.assertNotEqual(first[0], first[1])

    def test_sender_source_ports_are_fixed_across_suite_repetitions(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            packet_dir = root / "config" / "packet_formats"
            packet_dir.mkdir(parents=True)
            (packet_dir / "frontend.example-v1.json").write_text(
                json.dumps({"schema_version": 1, "format_id": "project-vdif-v1"})
            )
            plan = make_plan(1.0, 10.0)
            source = plan.source
            source["observation"]["observation_id"] = "fixed-suite"
            resolved_plan = dict(plan.resolved_plan)
            resolved_plan["source_json"] = json.dumps(source)
            plan = dataclasses.replace(plan, resolved_plan=resolved_plan)

            ports = []
            for run_name in ("warmup-01", "measured-01", "measured-02"):
                run_dir = root / "fixed-suite" / run_name
                run_dir.mkdir(parents=True)
                backend = MODULE.SshBackend(
                    transport=RecordingTransport(),
                    project_root=root,
                    known_hosts=root / f"known-hosts-{run_name}",
                )
                backend.local_run_dir = run_dir
                backend.remote_run_dir = f"/tmp/task8c-fixed-suite-{run_name}"
                backend._write_bundle(plan, "2030-01-01-00:03:00")
                ports.append(tuple(spec.source_port for spec in backend._sender_specs))

        self.assertEqual(ports, [ports[0], ports[0], ports[0]])

    def test_sender_specs_use_explicit_two_station_source_ports(self):
        plan = dataclasses.replace(
            make_plan(30.0, 60.0, pipeline_stage="full"),
            sender_source_port_101=45871,
            sender_source_port_102=55871,
        )

        specs = MODULE.sender_specs_for_plan(plan, "another-suite")

        self.assertEqual(
            [(spec.station_id, spec.source_port) for spec in specs],
            [(101, 45871), (102, 55871)],
        )

    def test_large_observation_uses_two_fixed_endpoint_multi_station_senders(self):
        base = make_plan(30.2505, 30.0, pipeline_stage="full")
        source = base.source
        stations = list(range(1000, 1469))
        source["observation"]["station_ids"] = stations
        resolved_plan = dict(base.resolved_plan)
        resolved_plan["source_json"] = json.dumps(source)
        plan = dataclasses.replace(
            base,
            resolved_plan=resolved_plan,
            per_station_gbps=0.0645,
            sender_source_port_101=45871,
            sender_source_port_102=55871,
        )

        specs = MODULE.sender_specs_for_plan(plan, "large-array-suite")

        self.assertEqual(len(specs), 2)
        self.assertEqual(specs[0].host, "qtpulsar1")
        self.assertEqual(specs[1].host, "qtpulsar2")
        self.assertEqual(specs[0].source_port, 45871)
        self.assertEqual(specs[1].source_port, 55871)
        self.assertEqual(list(specs[0].station_ids), stations[:235])
        self.assertEqual(list(specs[1].station_ids), stations[235:])

        first = MODULE.build_sender_config(
            plan, specs[0].station_ids, specs[0].source_ip,
            specs[0].source_port, "2030-01-01-00:03:00"
        )
        second = MODULE.build_sender_config(
            plan, specs[1].station_ids, specs[1].source_ip,
            specs[1].source_port, "2030-01-01-00:03:00"
        )
        self.assertEqual(first["schema_version"], 3)
        self.assertEqual(first["station"]["station_ids"], stations[:235])
        self.assertEqual(second["station"]["station_ids"], stations[235:])
        self.assertAlmostEqual(first["transmit"]["target_gbps"], 15.1575)
        self.assertAlmostEqual(second["transmit"]["target_gbps"], 15.093)
        self.assertEqual(first["time"], second["time"])

    def test_preparation_packet_rate_emits_sender_rates_with_at_most_nine_decimals(self):
        base = make_plan(30.2505, 30.0, pipeline_stage="unpack")
        source = base.source
        stations = list(range(1000, 1469))
        source["observation"]["station_ids"] = stations
        resolved_plan = dict(base.resolved_plan)
        resolved_plan["source_json"] = json.dumps(source)
        plan = dataclasses.replace(
            base,
            resolved_plan=resolved_plan,
            per_station_gbps=30.2505 / 469,
            unpack_start_delay_seconds=1,
            preparation_groups=1953,
            packets_per_second=1953,
            sender_source_port_101=45871,
            sender_source_port_102=55871,
        )

        configs = [
            MODULE.build_sender_config(
                plan,
                spec.station_ids,
                spec.source_ip,
                spec.source_port,
                "2030-01-01-00:03:00",
            )
            for spec in MODULE.sender_specs_for_plan(plan, "preparation-rate")
        ]

        self.assertEqual(
            [config["transmit"]["target_gbps"] for config in configs],
            [15.15652992, 15.092034048],
        )
        for config in configs:
            encoded = json.dumps(config, separators=(",", ":"))
            target_text = encoded.split('"target_gbps":', 1)[1].split(",", 1)[0]
            self.assertNotIn("e", target_text.lower())
            self.assertLessEqual(len(target_text.partition(".")[2]), 9)

    def test_bundle_writer_records_exact_preparation_sender_rate_tokens(self):
        base = make_plan(30.2505, 30.0, pipeline_stage="unpack")
        source = base.source
        source["observation"]["station_ids"] = list(range(1000, 1469))
        resolved_plan = dict(base.resolved_plan)
        resolved_plan["source_json"] = json.dumps(source)
        plan = dataclasses.replace(
            base,
            resolved_plan=resolved_plan,
            per_station_gbps=30.2505 / 469,
            unpack_start_delay_seconds=1,
            preparation_groups=1953,
            packets_per_second=1953,
            sender_source_port_101=45871,
            sender_source_port_102=55871,
        )

        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            backend = MODULE.SshBackend(
                transport=RecordingTransport(),
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            backend.local_run_dir = root / "run"
            backend.local_run_dir.mkdir()
            backend.remote_run_dir = "/tmp/task8c-rate-token-test"
            bundle = backend._write_bundle(plan, "2030-01-01-00:03:00")

            self.assertEqual(
                [
                    item["target_gbps_token"]
                    for item in backend._sender_config_evidence
                ],
                ["15.15652992", "15.092034048"],
            )
            for item in backend._sender_config_evidence:
                config_bytes = (bundle / item["bundle_name"]).read_bytes()
                self.assertEqual(
                    hashlib.sha256(config_bytes).hexdigest(), item["sha256"]
                )

    def test_checked_in_multi_station_observations_render_two_schema3_senders(self):
        cases = (
            (SMALL_MULTI_STATION_CONFIG, 0.258, (2, 2), (0.129, 0.129)),
            (
                PRODUCTION_MULTI_STATION_CONFIG,
                30.2505,
                (235, 234),
                (15.1575, 15.093),
            ),
        )
        for path, aggregate_gbps, partition_sizes, target_rates in cases:
            with self.subTest(path=path.name):
                source = json.loads(path.read_text())
                base = make_plan(aggregate_gbps, 30.0, pipeline_stage="unpack")
                resolved_plan = dict(base.resolved_plan)
                resolved_plan["source_json"] = json.dumps(source)
                station_count = len(source["observation"]["station_ids"])
                plan = dataclasses.replace(
                    base,
                    resolved_plan=resolved_plan,
                    per_station_gbps=aggregate_gbps / station_count,
                    sender_source_port_101=45871,
                    sender_source_port_102=55871,
                )

                specs = MODULE.sender_specs_for_plan(plan, "checked-in-fixture")
                configs = [
                    MODULE.build_sender_config(
                        plan,
                        spec.station_ids,
                        spec.source_ip,
                        spec.source_port,
                        "2030-01-01-00:03:00",
                    )
                    for spec in specs
                ]

                self.assertEqual(tuple(len(spec.station_ids) for spec in specs), partition_sizes)
                self.assertEqual([item["schema_version"] for item in configs], [3, 3])
                self.assertEqual(
                    tuple(item["transmit"]["target_gbps"] for item in configs),
                    target_rates,
                )
                self.assertEqual([spec.source_port for spec in specs], [45871, 55871])

    def test_multi_station_sender_validation_requires_exact_groups_per_station(self):
        summary = {
            "station_ids": [1000, 1001, 1002],
            "station_counts": [
                {"station_id": station, "scheduled_packets": 4, "sent_packets": 4}
                for station in (1000, 1001, 1002)
            ],
            "scheduled_packets": 12,
            "sent_packets": 12,
            "failed_packets": 0,
            "backend": "SENDMMSG",
            "payload_prefix_hex": "e8e9f2f3",
            "actual_payload_gbps": 0.192,
        }
        MODULE._validate_sender(summary, 0.192, (1000, 1001, 1002), 4)

        summary["station_counts"][1]["scheduled_packets"] = 3
        summary["station_counts"][1]["sent_packets"] = 3
        with self.assertRaises(MODULE.StageError):
            MODULE._validate_sender(summary, 0.192, (1000, 1001, 1002), 4)

    def test_qths_bundle_uses_exact_pid_files_and_no_wildcard_kill(self):
        plan = make_plan(1.0, 10.0)
        bundle = MODULE.build_qths_bundle(
            plan, "/tmp/task8c-run-abc"
        )
        combined = "\n".join(
            value for value in bundle.values() if isinstance(value, str)
        )
        self.assertIn("receiver.pid", combined)
        self.assertIn("worker.pid", combined)
        self.assertIn("reader.pid", combined)
        self.assertIn("raw-ring.pid", combined)
        self.assertIn("compute-ring.pid", combined)
        self.assertNotIn("pkill", combined)
        self.assertNotIn("killall", combined)
        self.assertIn(str(plan.raw_block_bytes), bundle["prepare.sh"])
        self.assertIn(str(plan.compute_block_bytes), bundle["prepare.sh"])

    def test_qths_bundle_does_not_regenerate_wire_or_geometry(self):
        plan = make_plan(0.1, 10.0)
        bundle = MODULE.build_qths_bundle(
            plan,
            "/tmp/task8c-wire-only",
        )
        self.assertEqual(
            bundle["resolved_observation.json"],
            plan.artifact_files["resolved_observation.json"],
        )
        self.assertNotIn("packet.json", bundle)
        self.assertNotIn("pipeline.json", bundle)
        self.assertNotIn("worker.json", bundle)

    def test_qths_bundle_can_select_an_isolated_release_binary_directory(self):
        plan = make_plan(0.1, 10.0)
        bundle = MODULE.build_qths_bundle(
            plan,
            "/tmp/task8c-release",
            qths_binary_dir="/home/user/wy/rdma_dada/build-task8c-release",
        )
        self.assertIn(
            'project=/home/user/wy/rdma_dada/build-task8c-release',
            bundle["start.sh"],
        )
        self.assertIn('"$project/vdif_unpack_worker"', bundle["start.sh"])
        self.assertIn('"$project/rdma2dada"', bundle["start.sh"])
        self.assertIn(
            "binary=/home/user/wy/rdma_dada/build-task8c-release/rdma2dada",
            bundle["cleanup.sh"],
        )

    def test_backend_uses_explicit_release_sender_binary_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            run_dir = root / "suite" / "measured-01"
            run_dir.mkdir(parents=True)
            transport = RecordingTransport()
            backend = MODULE.SshBackend(
                transport=transport,
                project_root=root,
                known_hosts=root / "known-hosts",
                sender_binary_dir=pathlib.Path(
                    "/home/user/wy/rdma_dada/build-observation-task7-release"
                ),
            )
            plan = make_plan(0.1, 10.0)
            preparation = backend.prepare(plan, run_dir)
            evidence = backend.prepare_configs(plan, run_dir, preparation)
            backend.start_senders(plan, run_dir)
        expected = (
            "/home/user/wy/rdma_dada/"
            "build-observation-task7-release/fpga_sender_sim"
        )
        self.assertEqual(evidence["binary_path"]["qtpulsar1:fpga_sender_sim"], expected)
        sender_commands = [
            call[2] for call in transport.calls if call[0] == "start"
        ]
        self.assertEqual(len(sender_commands), 2)
        self.assertTrue(all(expected in command for command in sender_commands))

    def test_single_station_backend_only_prepares_and_starts_selected_sender(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            run_dir = root / "suite" / "measured-01"
            run_dir.mkdir(parents=True)
            transport = RecordingTransport()
            backend = MODULE.SshBackend(
                transport=transport,
                project_root=root,
                known_hosts=root / "known-hosts",
                sender_binary_dir=pathlib.Path("/opt/task8c-sender"),
            )
            plan = select_single_station(
                make_plan(
                    15.0,
                    30.0,
                    compute_consumer="dbnull",
                    pipeline_stage="receive",
                ),
                101,
            )
            preparation = backend.prepare(plan, run_dir)
            try:
                evidence = backend.prepare_configs(plan, run_dir, preparation)
                processes = backend.start_senders(plan, run_dir)
            except MODULE.StageError as error:
                self.fail(f"single-Station receive-only setup failed: {error}")

            self.assertTrue((run_dir / "bundle" / "sender101.json").exists())
            self.assertFalse((run_dir / "bundle" / "sender102.json").exists())
            self.assertEqual(evidence["sender_endpoints"], ["174.0.1.100:41001"])
            self.assertIn("qtpulsar1:fpga_sender_sim", evidence["binary_sha"])
            self.assertNotIn("qtpulsar2:fpga_sender_sim", evidence["binary_sha"])
            self.assertEqual(len(processes), 1)
            try:
                backend._capture_sender_nic("after")
            except AttributeError as error:
                self.fail(f"sender NIC capture is unavailable: {error}")

        remote_commands = [call[2] for call in transport.calls]
        self.assertTrue(any("qtpulsar1" in command for command in remote_commands))
        self.assertFalse(any("qtpulsar2" in command for command in remote_commands))
        sender_nic_commands = [
            command for command in remote_commands
            if any("capture_nic_counters.py" in item for item in command)
            and any("sender-nic-" in item for item in command)
        ]
        self.assertEqual(len(sender_nic_commands), 2)

    def test_dbnull_consumer_uses_single_transfer_zero_copy_without_disk_output(self):
        plan = make_plan(
            5.0, 10.0, compute_consumer="dbnull"
        )
        bundle = MODULE.build_qths_bundle(
            plan, "/tmp/task8c-dbnull"
        )
        self.assertIn("dada_dbnull -k 00d6 -s -z -q", bundle["start.sh"])
        self.assertIn(
            '/usr/bin/python3 "$run_dir/supervise.py" '
            '"$run_dir/reader.exit"',
            bundle["start.sh"],
        )
        self.assertNotIn("dada_dbdisk", bundle["start.sh"])
        self.assertIn('"consumer": "dada_dbnull"', bundle["summarize.py"])

    def test_qths_bundle_captures_run_scoped_nic_counters(self):
        plan = make_plan(5.0, 30.0, compute_consumer="dbnull")
        bundle = MODULE.build_qths_bundle(
            plan,
            "/tmp/task8c-nic-counters",
            ethtool_path="/usr/sbin/ethtool",
        )
        self.assertIn("capture_nic_counters.py", bundle)
        self.assertIn(
            'capture_nic_counters.py" mlx5_0 /usr/sbin/ethtool '
            '"$run_dir/nic-before.json"',
            bundle["start.sh"],
        )
        self.assertIn(
            'capture_nic_counters.py" mlx5_0 /usr/sbin/ethtool '
            '"$run_dir/nic-after.json"',
            bundle["finish.sh"],
        )

    def test_nic_counter_delta_preserves_before_after_and_positive_delta(self):
        before = {
            "interface": "ens2np0",
            "sysfs": {"rx_packets": 100, "rx_dropped": 3},
            "ethtool": {"rx_out_of_buffer": 7, "rx_discards_phy": 11},
        }
        after = {
            "interface": "ens2np0",
            "sysfs": {"rx_packets": 140, "rx_dropped": 4},
            "ethtool": {"rx_out_of_buffer": 9, "rx_discards_phy": 11},
        }
        result = MODULE.nic_counter_evidence(before, after)
        self.assertEqual(result["interface"], "ens2np0")
        self.assertEqual(result["delta"]["sysfs"]["rx_packets"], 40)
        self.assertEqual(result["delta"]["sysfs"]["rx_dropped"], 1)
        self.assertEqual(result["delta"]["ethtool"]["rx_out_of_buffer"], 2)
        self.assertEqual(result["delta"]["ethtool"]["rx_discards_phy"], 0)

    def test_nic_counter_delta_rejects_interface_change(self):
        before = {"interface": "ens2np0", "sysfs": {}, "ethtool": {}}
        after = {"interface": "ens3np0", "sysfs": {}, "ethtool": {}}
        with self.assertRaises(ValueError):
            MODULE.nic_counter_evidence(before, after)

    def test_dbnull_statistics_require_consumer_eod_and_exact_unpack_counts(self):
        plan = make_plan(
            5.0, 10.0, compute_consumer="dbnull"
        )
        records = plan.group_count * 2
        receiver = (
            f"[RDMA] Receive summary: accepted={records}, wrong_length=0, "
            f"published={records}, blocks=149, partial_blocks=1, "
            "cq_tail_records=12, wrong_length_ratio=0.000000000\n"
        )
        worker = (
            "VDIF unpack statistics: "
            f"records={records} accepted={records} bad_header=0 invalid_data=0 "
            "unknown_station=0 duplicate=0 late=0 out_of_range=0 "
            f"complete_groups={plan.group_count} incomplete_groups=0 "
            "fully_missing_groups=0 "
            f"missing_station=0/{records} (0.000000%) "
            "large_gap_advances=0/0 max_station_ordinal_skew=0 "
            "raw_blocks_single=0 raw_blocks_mixed=149 "
            "max_station_records_per_raw_block=1024 "
            "max_consecutive_station_records=16 "
            "payload_copies=100/409600 emitted_blocks=1 emitted_bytes=409600 "
            "writer_acquire=1 commit=1 blocks=1 bytes=409600 "
            "acquire_wait_ns=10 writer_queue_hwm=1 writer_queue_capacity=8 "
            "writer_enqueue_wait_ns=20 "
            "raw_block_service=1/1000/1000/1000/1000 "
            "raw_block_arrival=0/0/0/0/0 timing_quantization_ns=10000\n"
            f"VDIF unpack station statistics: antenna=0 station=101 "
            f"observed={plan.group_count} accepted={plan.group_count} "
            f"late=0 highest_ordinal={plan.group_count - 1}\n"
            f"VDIF unpack station statistics: antenna=1 station=102 "
            f"observed={plan.group_count} accepted={plan.group_count} "
            f"late=0 highest_ordinal={plan.group_count - 1}\n"
            "VDIF unpack transfer completed\n"
        )
        statistics = MODULE.parse_qths_statistics(
            receiver,
            worker,
            {
                "consumer": "dada_dbnull",
                "exit_code": 0,
                "zero_copy": True,
                "single_transfer": True,
            },
            "pipeline transfer completed\n",
        )
        self.assertTrue(statistics["gpu"]["completed"])
        statistics["gpu"]["metrics"] = {
            "execution_mode": "SYNCHRONOUS_DIRECT",
            "inflight_blocks": 1,
        }
        MODULE._validate_statistics(statistics, plan, "65667071")
        statistics["output"]["exit_code"] = 1
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE._validate_statistics(statistics, plan, "65667071")
        self.assertEqual(raised.exception.classification, "PRODUCT_FAIL")

    def test_staged_full_statistics_use_partial_tail_block_bytes(self):
        plan = make_plan(
            1.0, 10.0, compute_consumer="dbnull", pipeline_stage="full",
            cuda_pipeline_mode="STAGED_PIPELINE", cuda_inflight_blocks=3,
        )
        records = plan.group_count * plan.nant
        groups_per_block = plan.records_per_block // plan.nant
        blocks = (plan.group_count + groups_per_block - 1) // groups_per_block
        input_bytes = plan.group_count * plan.payload_bytes * plan.nant
        self.assertEqual(
            (plan.output_block_bytes * plan.group_count) % groups_per_block,
            0,
        )
        output_bytes = (
            plan.output_block_bytes * plan.group_count // groups_per_block
        )
        statistics = {
            "receiver": {
                "accepted": records,
                "published": records,
                "wrong_length": 0,
                "cq_errors": 0,
            },
            "unpack": {
                "records": records,
                "accepted": records,
                "bad_header": 0,
                "invalid_data": 0,
                "unknown_station": 0,
                "duplicate": 0,
                "late": 0,
                "out_of_range": 0,
                "complete_groups": plan.group_count,
                "incomplete_groups": 0,
                "fully_missing_groups": 0,
                "missing_station": 0,
            },
            "output": {
                "consumer": "dada_dbnull",
                "exit_code": 0,
                "zero_copy": True,
                "single_transfer": True,
            },
            "gpu": {
                "completed": True,
                "metrics": {
                    "execution_mode": "STAGED_PIPELINE",
                    "inflight_blocks": 3,
                    "blocks": blocks,
                    "submitted_blocks": blocks,
                    "completed_blocks": blocks,
                    "published_blocks": blocks,
                    "max_inflight": 3,
                    "cuda_h2d_stream_count": 1,
                    "cuda_compute_stream_count": 3,
                    "cuda_d2h_stream_count": 3,
                    "cuda_submission_policy": "ONE_BLOCK_H2D_LOOKAHEAD",
                    "h2d_lookahead_submission_count": max(blocks - 1, 0),
                    "h2d_lookahead_eod_flush_count": 1 if blocks else 0,
                    "h2d_compute_overlap_sample_count": max(blocks - 1, 0),
                    "h2d_compute_overlap_ns_total": 1_000_000,
                    "h2d_compute_overlap_ns_max": 500_000,
                    "input_bytes": input_bytes,
                    "output_bytes": output_bytes,
                    "input_staging_bytes": 0,
                    "input_staging_copy_ns_total": 0,
                    "input_staging_copy_ns_max": 0,
                    "input_ring_cuda_registered": True,
                    "registered_ring_blocks": plan.compute_ring_blocks,
                    "registered_ring_bytes": (
                        plan.compute_ring_blocks * plan.compute_block_bytes
                    ),
                    "input_ring_registration_ns": 75_000_000,
                    "output_staging_bytes": output_bytes,
                    "active_elapsed_ns": 10_000_000_000,
                    "active_input_payload_gbps": (
                        input_bytes * 8 / 10_000_000_000
                    ),
                },
            },
        }
        MODULE._validate_statistics(statistics, plan, "65667071")

        statistics["gpu"]["metrics"]["input_staging_bytes"] = input_bytes
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE._validate_statistics(statistics, plan, "65667071")
        self.assertIn("input_staging_bytes", raised.exception.stderr)

    def test_dbnull_count_deficit_is_a_performance_failure(self):
        plan = make_plan(5.0, 30.0, compute_consumer="dbnull")
        records = plan.group_count * plan.nant
        statistics = {
            "receiver": {
                "accepted": records - 1,
                "published": records - 1,
                "wrong_length": 0,
                "cq_errors": 0,
            },
            "unpack": {
                "records": records - 1,
                "accepted": records - 1,
                "bad_header": 0,
                "invalid_data": 0,
                "unknown_station": 0,
                "duplicate": 0,
                "late": 0,
                "out_of_range": 0,
                "complete_groups": plan.group_count - 1,
                "incomplete_groups": 1,
                "fully_missing_groups": 0,
                "missing_station": 1,
            },
            "output": {
                "consumer": "dada_dbnull",
                "exit_code": 0,
                "zero_copy": True,
                "single_transfer": True,
            },
            "gpu": {
                "completed": True,
                "metrics": {
                    "execution_mode": "SYNCHRONOUS_DIRECT",
                    "inflight_blocks": 1,
                },
            },
        }
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE._validate_statistics(statistics, plan, "65667071")
        self.assertEqual(raised.exception.classification, "PERFORMANCE_FAIL")

    def test_live_backend_builds_direct_host_commands_and_local_bundle(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            packet_dir = root / "config" / "packet_formats"
            packet_dir.mkdir(parents=True)
            (packet_dir / "frontend.example-v1.json").write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "format_id": "project-vdif-v1",
                        "record": {},
                        "application_header": {"fields": []},
                        "payload": {"axes": []},
                    }
                )
            )
            transport = RecordingTransport()
            backend = MODULE.SshBackend(
                transport=transport,
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            plan = make_plan(1.0, 10.0)
            run_dir = root / "results" / "run"
            run_dir.mkdir(parents=True)
            preparation = backend.prepare(plan, run_dir)
            config_evidence = backend.prepare_configs(plan, run_dir, preparation)
            commands = [call[2] for call in transport.calls]
            self.assertTrue((run_dir / "bundle" / "qths" / "prepare.sh").exists())
            self.assertTrue((run_dir / "bundle" / "sender101.json").exists())
            self.assertTrue((run_dir / "bundle" / "sender102.json").exists())
        self.assertTrue(any("qths1" in command for command in commands))
        self.assertFalse(any("HF" in command for command in commands))
        self.assertEqual(
            sorted(config_evidence["config_sha"]),
            [
                "qths1:MANIFEST.sha256",
                "qths1:capture_nic_counters.py",
                "qths1:cleanup.sh",
                "qths1:finish.sh",
                "qths1:output.header",
                "qths1:prepare.sh",
                "qths1:raw.header",
                "qths1:resolved_observation.json",
                "qths1:ring_plan.json",
                "qths1:start.sh",
                "qths1:summarize.py",
                "qths1:supervise.py",
                "qths1:unpacked.header",
                "qths1:validate_worker_ready.py",
                "qths1:validation_report.json",
                "qths1:worker-argv.json",
                "qtpulsar1:101.json",
                "qtpulsar1:capture_nic_counters.py",
                "qtpulsar1:probe_sender_endpoint.py",
                "qtpulsar2:102.json",
                "qtpulsar2:capture_nic_counters.py",
                "qtpulsar2:probe_sender_endpoint.py",
            ],
        )
        self.assertEqual(
            sorted(config_evidence["binary_sha"]),
            [
                "qths1:dada_db",
                "qths1:dada_dbdisk",
                "qths1:ethtool",
                "qths1:pipeline_worker",
                "qths1:rdma2dada",
                "qths1:vdif_unpack_worker",
                "qtpulsar1:ethtool",
                "qtpulsar1:fpga_sender_sim",
                "qtpulsar2:ethtool",
                "qtpulsar2:fpga_sender_sim",
            ],
        )

    def test_prepare_configs_preflights_each_sender_source_endpoint(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            packet_dir = root / "config" / "packet_formats"
            packet_dir.mkdir(parents=True)
            (packet_dir / "frontend.example-v1.json").write_text(
                json.dumps({"schema_version": 1, "format_id": "project-vdif-v1"})
            )
            transport = RecordingTransport()
            backend = MODULE.SshBackend(
                transport=transport,
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            run_dir = root / "suite" / "measured-01"
            run_dir.mkdir(parents=True)
            plan = make_plan(0.1, 10.0)
            preparation = backend.prepare(plan, run_dir)
            evidence = backend.prepare_configs(plan, run_dir, preparation)
        probes = [
            call
            for call in transport.calls
            if call[0] == "run"
            and call[1] == "CONFIG_READY"
            and "/usr/bin/python3" in call[2]
            and any("probe_sender_endpoint.py" in item for item in call[2])
        ]
        self.assertEqual(len(probes), 2)
        self.assertTrue(all("-c" not in probe[2] for probe in probes))
        self.assertEqual(len(evidence["sender_endpoints"]), 2)
        self.assertEqual(len(evidence["source_ports"]), 2)

    def test_busy_sender_endpoint_is_environment_blocker_before_rings(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            packet_dir = root / "config" / "packet_formats"
            packet_dir.mkdir(parents=True)
            (packet_dir / "frontend.example-v1.json").write_text(
                json.dumps({"schema_version": 1, "format_id": "project-vdif-v1"})
            )
            backend = MODULE.SshBackend(
                transport=BusySenderEndpointTransport(),
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            run_dir = root / "suite" / "measured-01"
            run_dir.mkdir(parents=True)
            plan = make_plan(0.1, 10.0)
            preparation = backend.prepare(plan, run_dir)
            with self.assertRaises(MODULE.StageError) as raised:
                backend.prepare_configs(plan, run_dir, preparation)
        self.assertEqual(raised.exception.classification, "ENV_BLOCKED")
        self.assertEqual(raised.exception.stage, "CONFIG_READY")

    def test_remote_run_directory_includes_suite_and_run_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            run_dir = root / "suite-20260807" / "measured-01"
            run_dir.mkdir(parents=True)
            backend = MODULE.SshBackend(
                transport=RecordingTransport(),
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            preparation = backend.prepare(
                make_plan(1.0, 10.0), run_dir
            )
        self.assertEqual(
            preparation["remote_run_dir"],
            "/tmp/task8c-suite-20260807-measured-01",
        )
        self.assertTrue(str(backend.known_hosts).endswith("suite-20260807-measured-01"))

    def test_future_start_is_derived_from_remote_epoch_without_spaced_date_argument(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            run_dir = root / "suite" / "measured-01"
            run_dir.mkdir(parents=True)
            transport = EpochTransport()
            backend = MODULE.SshBackend(
                transport=transport,
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            preparation = backend.prepare(
                make_plan(1.0, 10.0), run_dir
            )
        self.assertEqual(preparation["start_utc"], "2030-01-01-00:03:00")
        date_commands = [
            call[2] for call in transport.calls if "date" in call[2]
        ]
        self.assertEqual(date_commands[0][-3:], ["date", "-u", "+%s"])
        self.assertFalse(any(" " in argument for argument in date_commands[0][-3:]))

    def test_dbnull_binary_is_included_in_remote_manifest_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            packet_dir = root / "config" / "packet_formats"
            packet_dir.mkdir(parents=True)
            (packet_dir / "frontend.example-v1.json").write_text(
                json.dumps({"schema_version": 1, "format_id": "project-vdif-v1"})
            )
            run_dir = root / "suite" / "measured-01"
            run_dir.mkdir(parents=True)
            backend = MODULE.SshBackend(
                transport=RecordingTransport(),
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            plan = make_plan(
                5.0, 10.0, compute_consumer="dbnull"
            )
            preparation = backend.prepare(plan, run_dir)
            evidence = backend.prepare_configs(plan, run_dir, preparation)
        self.assertEqual(evidence["binary_sha"]["qths1:dada_dbnull"], "abc123")

    def test_dbnull_falls_back_to_known_absolute_install_path(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            packet_dir = root / "config" / "packet_formats"
            packet_dir.mkdir(parents=True)
            (packet_dir / "frontend.example-v1.json").write_text(
                json.dumps({"schema_version": 1, "format_id": "project-vdif-v1"})
            )
            run_dir = root / "suite" / "measured-01"
            run_dir.mkdir(parents=True)
            backend = MODULE.SshBackend(
                transport=DbnullFallbackTransport(),
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            plan = make_plan(
                5.0, 10.0, compute_consumer="dbnull"
            )
            preparation = backend.prepare(plan, run_dir)
            evidence = backend.prepare_configs(plan, run_dir, preparation)
            start_script = (run_dir / "bundle" / "qths" / "start.sh").read_text()
        self.assertIn(
            "/home/user/psrdada/bin/dada_dbnull -k 00d6 -s -z -q",
            start_script,
        )
        self.assertEqual(evidence["binary_sha"]["qths1:dada_dbnull"], "abc123")

    def test_dbdisk_bundle_uses_preflighted_absolute_psrdada_tools(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            packet_dir = root / "config" / "packet_formats"
            packet_dir.mkdir(parents=True)
            (packet_dir / "frontend.example-v1.json").write_text(
                json.dumps({"schema_version": 1, "format_id": "project-vdif-v1"})
            )
            run_dir = root / "suite" / "measured-01"
            run_dir.mkdir(parents=True)
            backend = MODULE.SshBackend(
                transport=PsrdadaFallbackTransport(),
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            plan = make_plan(
                1.0, 10.0, compute_consumer="dbdisk"
            )
            preparation = backend.prepare(plan, run_dir)
            evidence = backend.prepare_configs(plan, run_dir, preparation)
            qths = run_dir / "bundle" / "qths"
            prepare_script = (qths / "prepare.sh").read_text()
            start_script = (qths / "start.sh").read_text()
            cleanup_script = (qths / "cleanup.sh").read_text()
        self.assertIn(
            "/home/user/psrdada/bin/dada_db -k 00d2", prepare_script
        )
        self.assertIn(
            "/home/user/psrdada/bin/dada_dbdisk -k 00d6", start_script
        )
        self.assertIn(
            "/home/user/psrdada/bin/dada_db -d -k 00d2", cleanup_script
        )
        self.assertEqual(evidence["binary_sha"]["qths1:dada_db"], "abc123")
        self.assertEqual(
            evidence["binary_sha"]["qths1:dada_dbdisk"], "abc123"
        )

    def test_cleanup_skips_missing_runtime_logs_when_prepare_created_no_resources(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            transport = RecordingTransport()
            backend = MODULE.SshBackend(
                transport=transport,
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            backend.remote_run_dir = "/tmp/task8c-prepare-failed"
            cleanup = backend.cleanup(MODULE.RunResources(), root)
        diagnostic_copies = [
            call for call in transport.calls
            if call[0] == "run"
            and call[1] == "CLEANUP"
            and call[2][0] == "scp"
        ]
        self.assertEqual(diagnostic_copies, [])
        self.assertEqual(cleanup["CLEANUP_RESULT"], "PASS")

    def test_automatically_generated_run_ids_do_not_collide_within_one_second(self):
        first = MODULE.RatePointController(FakeBackend(), pathlib.Path("/tmp"))
        second = MODULE.RatePointController(FakeBackend(), pathlib.Path("/tmp"))
        self.assertNotEqual(first.run_id, second.run_id)

    def test_success_persists_result_before_cleanup_state(self):
        with tempfile.TemporaryDirectory() as directory:
            backend = FakeBackend()
            controller = MODULE.RatePointController(
                backend, pathlib.Path(directory), run_id="success"
            )
            result = controller.run(make_plan(1.0, 10.0))
            saved = json.loads(
                (pathlib.Path(directory) / "success" / "result.json").read_text()
            )
            state = json.loads(
                (pathlib.Path(directory) / "success" / "state.json").read_text()
            )
        self.assertEqual(result["TEST_RESULT"], "PASS")
        self.assertEqual(saved["TEST_RESULT"], "PASS")
        self.assertEqual(state["state"], "CLEANED")
        self.assertEqual(state["test_result"], "PASS")
        self.assertEqual(saved["cleanup"]["rings_destroyed"], ["00d2", "00d4"])

    def test_state_history_preserves_every_controller_transition(self):
        with tempfile.TemporaryDirectory() as directory:
            controller = MODULE.RatePointController(
                FakeBackend(), pathlib.Path(directory), run_id="state-history"
            )
            controller.run(make_plan(1.0, 10.0))
            history = [
                json.loads(line)
                for line in (
                    pathlib.Path(directory)
                    / "state-history"
                    / "state-history.jsonl"
                ).read_text().splitlines()
            ]
        self.assertEqual(
            [entry["state"] for entry in history],
            [
                "PREPARE", "CONFIG_READY", "RINGS_READY", "PIPELINE_READY",
                "SENDERS_WAITING", "SENDERS_RUNNING", "COLLECTING", "PASS",
                "CLEANED",
            ],
        )
        self.assertTrue(all("timestamp_utc" in entry for entry in history))

    def test_manifest_records_controller_launcher_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            controller = MODULE.RatePointController(
                FakeBackend(), pathlib.Path(directory), run_id="launcher-identity"
            )
            controller.run(make_plan(1.0, 10.0))
            manifest = json.loads(
                (
                    pathlib.Path(directory)
                    / "launcher-identity"
                    / "manifest.json"
                ).read_text()
            )
        self.assertEqual(manifest["launcher"]["argv"], MODULE.sys.argv)
        self.assertEqual(manifest["launcher"]["pid"], MODULE.os.getpid())
        self.assertEqual(manifest["launcher"]["pgid"], MODULE.os.getpgrp())

    def test_gpu_only_controller_skips_network_senders(self):
        with tempfile.TemporaryDirectory() as directory:
            backend = GpuOnlyFakeBackend()
            plan = make_plan(
                30.0, 10.0, compute_consumer="dbnull",
                pipeline_stage="gpu",
            )
            controller = MODULE.RatePointController(
                backend, pathlib.Path(directory), run_id="gpu-only"
            )

            result = controller.run(plan)

        self.assertEqual(result["TEST_RESULT"], "PASS")
        self.assertEqual(result["senders"], [])
        self.assertNotIn("SENDERS_WAITING", backend.calls)
        self.assertNotIn("SENDERS_RUNNING", backend.calls)
        self.assertEqual(
            result["cleanup"]["rings_destroyed"], ["00d4", "00d6"]
        )

    def test_gpu_only_backend_preflight_has_no_network_dependencies(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            run_dir = root / "suite" / "measured-01"
            run_dir.mkdir(parents=True)
            transport = LocalArtifactCheckingTransport()
            backend = MODULE.SshBackend(
                transport=transport,
                project_root=root,
                known_hosts=root / "known-hosts",
                qths_binary_dir=root / "build-release",
            )
            plan = make_plan(
                30.0, 10.0, compute_consumer="dbnull",
                pipeline_stage="gpu",
            )

            preparation = backend.prepare(plan, run_dir)
            evidence = backend.prepare_configs(plan, run_dir, preparation)

        invoked_hosts = [
            call[2][8] for call in transport.calls
            if call[0] == "run" and call[2][0] == "ssh"
            and len(call[2]) > 8
        ]
        self.assertNotIn("qtpulsar1", invoked_hosts)
        self.assertNotIn("qtpulsar2", invoked_hosts)
        self.assertEqual(evidence["sender_endpoints"], [])
        self.assertIsNone(evidence["receiver_preflight"])
        self.assertIn("qths1:pipeline_worker", evidence["binary_sha"])
        self.assertIn("qths1:gpu_pressure_writer", evidence["binary_sha"])
        self.assertNotIn("qths1:rdma2dada", evidence["binary_sha"])
        self.assertNotIn("qths1:ethtool", evidence["binary_sha"])

    def test_failure_keeps_command_diagnostics_after_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            backend = FakeBackend(fail_stage="CONFIG_READY")
            controller = MODULE.RatePointController(
                backend, pathlib.Path(directory), run_id="failure"
            )
            result = controller.run(make_plan(1.0, 10.0))
            saved = json.loads(
                (pathlib.Path(directory) / "failure" / "result.json").read_text()
            )
            state = json.loads(
                (pathlib.Path(directory) / "failure" / "state.json").read_text()
            )
        self.assertEqual(result["TEST_RESULT"], "HARNESS_FAIL")
        self.assertEqual(saved["failure"]["stage"], "CONFIG_READY")
        self.assertEqual(saved["failure"]["exit_code"], 17)
        self.assertEqual(saved["failure"]["stderr"], "diagnostic stderr")
        self.assertEqual(state["state"], "CLEANED")
        self.assertEqual(state["test_result"], "HARNESS_FAIL")
        self.assertEqual(saved["cleanup"]["rings_destroyed"], [])
        self.assertFalse(saved["cleanup"]["capability_removed"])

    def test_sender_failure_is_not_reported_as_pass(self):
        with tempfile.TemporaryDirectory() as directory:
            backend = FakeBackend()
            backend.processes[1].output = (
                '{"sent_packets":9,"scheduled_packets":10,'
                '"failed_packets":1,"backend":"SENDMMSG",'
                '"actual_payload_gbps":0.45}'
            )
            controller = MODULE.RatePointController(
                backend, pathlib.Path(directory), run_id="sender-failure"
            )
            result = controller.run(make_plan(1.0, 10.0))
        self.assertEqual(result["TEST_RESULT"], "PRODUCT_FAIL")
        self.assertEqual(result["failure"]["stage"], "SENDERS_RUNNING")

    def test_missing_pipeline_statistics_is_not_reported_as_pass(self):
        class MissingStatisticsBackend(FakeBackend):
            def collect(self, plan, run_dir):
                return {"receiver": {}, "unpack": {}, "compute": {}}

        with tempfile.TemporaryDirectory() as directory:
            controller = MODULE.RatePointController(
                MissingStatisticsBackend(),
                pathlib.Path(directory),
                run_id="missing-statistics",
            )
            result = controller.run(make_plan(1.0, 10.0))
        self.assertEqual(result["TEST_RESULT"], "PRODUCT_FAIL")
        self.assertEqual(result["failure"]["stage"], "COLLECTING")

    def test_expired_start_time_is_regenerated_for_both_senders(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            packet_dir = root / "config" / "packet_formats"
            packet_dir.mkdir(parents=True)
            (packet_dir / "frontend.example-v1.json").write_text(
                json.dumps({"schema_version": 1, "format_id": "project-vdif-v1"})
            )
            run_dir = root / "results" / "run"
            run_dir.mkdir(parents=True)
            transport = ExpiringStartTransport()
            backend = MODULE.SshBackend(
                transport=transport,
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            backend.local_run_dir = run_dir
            backend.remote_run_dir = "/tmp/task8c-run"
            backend.preparation = {
                "start_utc": "2030-01-01-00:03:00",
                "remote_run_dir": backend.remote_run_dir,
            }
            backend._write_bundle(
                make_plan(1.0, 10.0),
                backend.preparation["start_utc"],
            )
            backend.start_senders(make_plan(1.0, 10.0), run_dir)
            first = json.loads((run_dir / "bundle" / "sender101.json").read_text())
            second = json.loads((run_dir / "bundle" / "sender102.json").read_text())
        self.assertEqual(first["time"]["start_utc"], "2030-01-01-00:05:50")
        self.assertEqual(second["time"]["start_utc"], "2030-01-01-00:05:50")
        sender_transfers = [
            call
            for call in transport.calls
            if call[0] == "run"
            and call[1] == "CONFIG_READY"
            and call[2][0] == "scp"
            and ("101.json" in call[2][-1] or "102.json" in call[2][-1])
        ]
        self.assertEqual(len(sender_transfers), 2)

    def test_pipeline_start_failure_still_cleans_acquired_rings_and_capability(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            transport = PipelineStartFailureTransport()
            backend = MODULE.SshBackend(
                transport=transport,
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            backend.remote_run_dir = "/tmp/task8c-partial"
            run_dir = root / "results"
            run_dir.mkdir()
            with self.assertRaises(MODULE.StageError) as raised:
                backend.start_pipeline(make_plan(1.0, 10.0), run_dir)
            cleanup = backend.cleanup(MODULE.RunResources(), run_dir)
        cleanup_commands = [
            call[2]
            for call in transport.calls
            if call[0] == "run" and call[1] == "CLEANUP"
        ]
        self.assertEqual(
            cleanup["rings_destroyed"], ["00d2", "00d4", "00d6"]
        )
        self.assertTrue(cleanup["capability_removed"])
        self.assertTrue(
            any("/tmp/task8c-partial/cleanup.sh" in command for command in cleanup_commands)
        )
        self.assertEqual(raised.exception.classification, "PRODUCT_FAIL")

    def test_receive_pipeline_start_resolves_only_raw_ring_key(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            plan = make_plan(30.0, 30.0, pipeline_stage="receive")
            ring_plan = json.loads(json.dumps(plan.ring_plan))
            del ring_plan["rings"]["output"]
            plan = dataclasses.replace(plan, ring_plan=ring_plan)
            backend = MODULE.SshBackend(
                transport=RecordingTransport(),
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            backend.remote_run_dir = "/tmp/task8c-receive-only"
            readiness = backend.start_pipeline(plan, root)
        self.assertEqual(readiness["rings"], ["00d2"])
        self.assertTrue(readiness["capability_added"])

    def test_cleanup_nonzero_exit_is_persisted_as_cleanup_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            backend = MODULE.SshBackend(
                transport=CleanupFailureTransport(),
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            backend.remote_run_dir = "/tmp/task8c-cleanup-failure"
            backend._rings_acquired = ["00d2", "00d4"]
            cleanup = backend.cleanup(MODULE.RunResources(), root)
        self.assertEqual(cleanup["CLEANUP_RESULT"], "FAIL")
        self.assertTrue(
            any("ring 00d4 still exists" in error for error in cleanup["errors"])
        )

    def test_missing_early_failure_diagnostic_does_not_fail_resource_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            backend = MODULE.SshBackend(
                transport=MissingDiagnosticTransport(),
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            backend.remote_run_dir = "/tmp/task8c-missing-diagnostic"
            backend._rings_acquired = ["00d2", "00d4"]
            cleanup = backend.cleanup(MODULE.RunResources(), root)
        self.assertEqual(cleanup["CLEANUP_RESULT"], "PASS")
        self.assertEqual(cleanup["errors"], [])
        self.assertEqual(len(cleanup["diagnostic_errors"]), 1)
        self.assertIn("output-summary.json", cleanup["diagnostic_errors"][0])

    def test_second_sender_start_failure_terminates_first_sender(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            packet_dir = root / "config" / "packet_formats"
            packet_dir.mkdir(parents=True)
            (packet_dir / "frontend.example-v1.json").write_text(
                json.dumps({"schema_version": 1, "format_id": "project-vdif-v1"})
            )
            run_dir = root / "suite" / "measured-01"
            run_dir.mkdir(parents=True)
            transport = SecondSenderStartFailureTransport()
            backend = MODULE.SshBackend(
                transport=transport,
                project_root=root,
                known_hosts=root / "known-hosts",
            )
            backend.local_run_dir = run_dir
            backend.remote_run_dir = "/tmp/task8c-partial-senders"
            backend.preparation = {"start_utc": "2030-01-01-00:06:00"}
            backend._write_bundle(
                make_plan(1.0, 10.0),
                backend.preparation["start_utc"],
            )
            with self.assertRaises(MODULE.StageError):
                backend.start_senders(make_plan(1.0, 10.0), run_dir)
            backend.cleanup(MODULE.RunResources(), run_dir)
        self.assertTrue(transport.started_process.terminated)

    def test_one_sender_early_exit_immediately_aborts_the_other_sender(self):
        backend = MODULE.SshBackend(transport=RecordingTransport())
        running = PolledProcess(None)
        failed = PolledProcess(7, "SEND_ERROR: source stream unavailable")
        with self.assertRaises(MODULE.StageError) as raised:
            backend.wait_senders(
                make_plan(1.0, 10.0), [running, failed]
            )
        self.assertEqual(raised.exception.classification, "PRODUCT_FAIL")
        self.assertTrue(running.terminated)

    def test_wait_without_started_sender_runtime_writes_no_evidence_file(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            backend = MODULE.SshBackend(transport=RecordingTransport())
            backend.local_run_dir = root
            running = PolledProcess(None)
            failed = PolledProcess(7, "SEND_ERROR: source stream unavailable")
            with self.assertRaises(MODULE.StageError):
                backend.wait_senders(
                    make_plan(1.0, 10.0), [running, failed]
                )
            self.assertFalse((root / "sender-processes.json").exists())

    def test_nonzero_sender_exit_persists_host_command_pid_and_output(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            packet_dir = root / "config" / "packet_formats"
            packet_dir.mkdir(parents=True)
            (packet_dir / "frontend.example-v1.json").write_text(
                json.dumps({"schema_version": 1, "format_id": "project-vdif-v1"})
            )
            run_dir = root / "suite" / "warmup-01"
            run_dir.mkdir(parents=True)
            transport = NonzeroSenderTransport()
            backend = MODULE.SshBackend(
                transport=transport,
                project_root=root,
                known_hosts=root / "known-hosts",
                sender_binary_dir=root / "sender-release",
            )
            backend.local_run_dir = run_dir
            backend.remote_run_dir = "/tmp/task8c-sender-evidence"
            backend.preparation = {"start_utc": "2030-01-01-00:06:00"}
            plan = make_plan(0.1, 10.0)
            backend._write_bundle(plan, backend.preparation["start_utc"])
            processes = backend.start_senders(plan, run_dir)
            with self.assertRaises(MODULE.StageError) as raised:
                backend.wait_senders(plan, processes)
            evidence = json.loads(
                (run_dir / "sender-processes.json").read_text()
            )
        self.assertEqual(raised.exception.exit_code, 255)
        self.assertEqual(raised.exception.classification, "HARNESS_FAIL")
        self.assertEqual(raised.exception.argv, evidence[0]["argv"])
        self.assertEqual(evidence[0]["host"], "qtpulsar1")
        self.assertEqual(evidence[0]["station_id"], 101)
        self.assertEqual(evidence[0]["pid"], 4101)
        self.assertEqual(evidence[0]["returncode"], 255)
        self.assertEqual(evidence[0]["state"], "EXITED")
        self.assertIn("connection closed", evidence[0]["output"])
        self.assertTrue(evidence[0]["output_path"].endswith("sender101.log"))
        self.assertEqual(evidence[1]["state"], "TERMINATED_BY_PEER_FAILURE")

    def test_sender_bind_collision_is_environment_blocker_and_aborts_peer(self):
        failed = PolledProcess(
            1, "SEND_ERROR: bind source endpoint: Address already in use"
        )
        running = FakeProcess()
        backend = MODULE.SshBackend(transport=RecordingTransport())
        with self.assertRaises(MODULE.StageError) as raised:
            backend.wait_senders(
                make_plan(0.1, 10.0), [failed, running]
            )
        self.assertEqual(raised.exception.classification, "ENV_BLOCKED")
        self.assertTrue(running.terminated)

    def test_finish_script_fails_when_owned_process_does_not_exit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            for name in ("receiver", "worker", "reader"):
                (root / f"{name}.pid").write_text("12345\n")
            bundle = MODULE.build_qths_bundle(
                make_plan(1.0, 10.0),
                str(root),
            )
            finish = root / "finish.sh"
            finish.write_text(bundle["finish.sh"])
            finish.chmod(0o755)
            capture = root / "capture_nic_counters.py"
            capture.write_text(
                "import pathlib, sys\npathlib.Path(sys.argv[3]).write_text('{}')\n"
            )
            bash_env = root / "bash-env"
            bash_env.write_text("kill() { return 0; }\n")
            environment = os.environ.copy()
            environment.update(
                {
                    "BASH_ENV": str(bash_env),
                    "TASK8C_WAIT_ATTEMPTS": "1",
                    "TASK8C_WAIT_SLEEP": "0",
                }
            )
            completed = subprocess.run(
                ["bash", str(finish)],
                text=True,
                capture_output=True,
                timeout=2,
                env=environment,
            )
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("did not exit", completed.stderr)

    def test_process_supervisor_forwards_term_and_records_child_exit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            bundle = MODULE.build_qths_bundle(
                make_plan(1.0, 10.0),
                str(root),
            )
            supervisor = root / "supervise.py"
            supervisor.write_text(bundle["supervise.py"])
            child = root / "child.sh"
            child.write_text(
                "#!/usr/bin/env bash\n"
                "trap 'printf terminated >\"$1\"; exit 0' TERM\n"
                "printf ready >\"$2\"\n"
                "while true; do sleep 0.05; done\n"
            )
            child.chmod(0o755)
            marker = root / "child.terminated"
            ready = root / "child.ready"
            exit_path = root / "receiver.exit"
            process = subprocess.Popen(
                [
                    sys.executable,
                    str(supervisor),
                    str(exit_path),
                    str(child),
                    str(marker),
                    str(ready),
                ]
            )
            try:
                for _ in range(500):
                    if ready.exists():
                        break
                    time.sleep(0.01)
                self.assertTrue(ready.exists())
                process.terminate()
                process.wait(timeout=2)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=2)

            self.assertEqual(process.returncode, 0)
            self.assertEqual(marker.read_text(), "terminated")
            self.assertEqual(exit_path.read_text().strip(), "0")
            process_record = json.loads(
                exit_path.with_name("receiver.process.json").read_text()
            )
            self.assertGreater(process_record["elapsed_ns"], 0)
            self.assertGreaterEqual(process_record["user_cpu_ns"], 0)
            self.assertGreaterEqual(process_record["system_cpu_ns"], 0)
            self.assertEqual(
                process_record["cpu_time_ns"],
                process_record["user_cpu_ns"]
                + process_record["system_cpu_ns"],
            )

    def test_qths_logs_are_parsed_into_reconciled_statistics(self):
        plan = make_plan(1.0, 10.0)
        records = plan.group_count * 2
        receiver = (
            f"[RDMA] Receive summary: accepted={records}, wrong_length=0, "
            f"published={records}, blocks=149, partial_blocks=1, "
            "cq_tail_records=12, wrong_length_ratio=0.000000000\n"
        )
        worker = (
            "VDIF unpack statistics: "
            f"records={records} accepted={records} bad_header=0 invalid_data=0 "
            "unknown_station=0 duplicate=0 late=0 out_of_range=0 "
            f"complete_groups={plan.group_count} incomplete_groups=0 "
            "fully_missing_groups=0 "
            "missing_station=0/302816 (0.000000%) "
            "large_gap_advances=0/0 max_station_ordinal_skew=3 "
            "raw_blocks_single=1 raw_blocks_mixed=148 "
            "max_station_records_per_raw_block=1024 "
            "max_consecutive_station_records=32 "
            "payload_copies=302816/1240350720 "
            "emitted_blocks=24 emitted_bytes=1240350720 "
            "writer_acquire=24 commit=24 blocks=24 bytes=1240350720 "
            "acquire_wait_ns=12000 writer_queue_hwm=7 "
            "writer_queue_capacity=33 writer_enqueue_wait_ns=34000 "
            "raw_block_service=149/1200000000/12000000/7000000/9000000 "
            "raw_block_arrival=148/1250000000/13000000/8000000/10000000 "
            "timing_quantization_ns=10000\n"
            f"VDIF unpack station statistics: antenna=0 station=101 "
            f"observed={plan.group_count} accepted={plan.group_count} "
            f"late=0 highest_ordinal={plan.group_count - 1}\n"
            f"VDIF unpack station statistics: antenna=1 station=102 "
            f"observed={plan.group_count} accepted={plan.group_count} "
            f"late=0 highest_ordinal={plan.group_count - 1}\n"
            "VDIF unpack transfer completed\n"
        )
        compute = {
            "data_bytes": plan.group_count * 8192,
            "header": {
                "DATA_STAGE": "UNPACKED",
                "ORDER": "ATFP",
                "NANT": "2",
                "NCHAN": "2",
                "NPOL": "2",
                "CONFIG_ID": plan.config_id,
                "GEOMETRY_ID": plan.geometry_id,
            },
            "sample_hex": "65667071",
        }
        plan = dataclasses.replace(plan, pipeline_stage="unpack")
        statistics = MODULE.parse_qths_statistics(
            receiver,
            worker,
            compute,
            expect_pipeline_worker=False,
            worker_process={
                "user_cpu_ns": 900000000,
                "system_cpu_ns": 100000000,
                "cpu_time_ns": 1000000000,
                "elapsed_ns": 1500000000,
            },
        )
        MODULE._validate_statistics(statistics, plan, "65667071")
        self.assertEqual(statistics["receiver"]["accepted"], records)
        self.assertEqual(statistics["unpack"]["complete_groups"], plan.group_count)
        self.assertEqual(statistics["unpack"]["max_station_ordinal_skew"], 3)
        self.assertEqual(statistics["unpack"]["station"][0]["station"], 101)
        self.assertEqual(statistics["compute"]["sample_hex"], "65667071")
        self.assertEqual(statistics["unpack"]["payload_copy_bytes"], 1240350720)
        self.assertEqual(statistics["unpack"]["timing_diagnostics"],
                         {"enabled": False, "available": False})
        with self.assertRaisesRegex(MODULE.StageError, "COLLECTING"):
            MODULE.parse_qths_statistics(receiver, worker, compute,
                                         expect_pipeline_worker=False,
                                         expect_timing_diagnostics=True)
        self.assertEqual(statistics["unpack"]["writer_queue_high_watermark"], 7)
        self.assertEqual(statistics["unpack"]["writer_queue_capacity"], 33)
        self.assertEqual(statistics["unpack"]["raw_block_service_ns_p95"], 9000000)
        self.assertEqual(statistics["unpack"]["raw_block_arrival_interval_ns_p50"], 8000000)
        self.assertEqual(statistics["unpack"]["process_cpu"]["cpu_time_ns"], 1000000000)
        self.assertAlmostEqual(
            statistics["unpack"]["process_cpu"]["average_cpu_cores"],
            2 / 3,
        )
        self.assertAlmostEqual(
            statistics["unpack"]["process_cpu"]["cpu_seconds_per_payload_gb"],
            1000000000 / 1240350720,
        )
        MODULE._annotate_unpack_performance(statistics["unpack"], plan)
        performance = statistics["unpack"]["performance"]
        expected_interval_ns = plan.raw_block_bytes * 8 / plan.aggregate_gbps
        self.assertAlmostEqual(
            performance["planned_raw_block_interval_ns"], expected_interval_ns
        )
        self.assertAlmostEqual(
            performance["service_capacity_gbps_at_p95"],
            plan.raw_block_bytes * 8 / 9000000,
        )
        self.assertAlmostEqual(
            performance["service_headroom_ratio_at_p95"],
            expected_interval_ns / 9000000 - 1.0,
        )
        self.assertAlmostEqual(
            performance["writer_queue_high_watermark_ratio"], 7 / 33
        )

        invalid_queue = worker.replace(
            "writer_queue_hwm=7 writer_queue_capacity=33",
            "writer_queue_hwm=34 writer_queue_capacity=33",
        )
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE.parse_qths_statistics(
                receiver,
                invalid_queue,
                compute,
                expect_pipeline_worker=False,
            )
        self.assertEqual(raised.exception.classification, "HARNESS_FAIL")
        self.assertIn("writer_queue_high_watermark", raised.exception.stderr)

    def test_dbdisk_statistics_reject_mixed_configuration_identity(self):
        plan = make_plan(0.1, 10.0)
        backend = FakeBackend()
        statistics = backend.collect(plan, pathlib.Path("unused"))
        statistics["output"]["CONFIG_ID"] = "c" * 64
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE._validate_statistics(statistics, plan, "65667071")
        self.assertEqual(raised.exception.classification, "PRODUCT_FAIL")

    def test_unpack_performance_annotation_uses_p95_and_queue_capacity(self):
        plan = dataclasses.replace(
            make_plan(
                30.2505, 60.0, compute_consumer="dbnull",
                pipeline_stage="unpack",
            ),
            worker_cpu_list="14,15,16,19",
        )
        unpack = {
            "raw_block_service_ns_p95": 12_000_000,
            "writer_queue_high_watermark": 7,
            "writer_queue_capacity": 33,
        }

        MODULE._annotate_unpack_performance(unpack, plan)

        performance = unpack["performance"]
        expected_interval_ns = plan.raw_block_bytes * 8 / plan.aggregate_gbps
        self.assertAlmostEqual(
            performance["planned_raw_block_interval_ns"], expected_interval_ns
        )
        self.assertAlmostEqual(
            performance["service_capacity_gbps_at_p95"],
            plan.raw_block_bytes * 8 / 12_000_000,
        )
        self.assertAlmostEqual(
            performance["service_headroom_ratio_at_p95"],
            expected_interval_ns / 12_000_000 - 1.0,
        )
        self.assertAlmostEqual(
            performance["writer_queue_high_watermark_ratio"], 7 / 33
        )

    def test_preflight_only_runs_configuration_gate_without_starting_pipeline(self):
        with tempfile.TemporaryDirectory() as directory:
            backend = FakeBackend()
            controller = MODULE.RatePointController(
                backend, pathlib.Path(directory), run_id="preflight"
            )
            result = controller.preflight(make_plan(0.1, 10.0))
            saved = json.loads(
                (pathlib.Path(directory) / "preflight" / "result.json").read_text()
            )
        self.assertEqual(result["TEST_RESULT"], "PASS")
        self.assertEqual(saved["mode"], "preflight-only")
        self.assertEqual(
            backend.calls,
            ["PREPARE", "CONFIG_READY", "CLEANUP"],
        )

    def test_request_uses_backend_remote_observation_compiler(self):
        class RemoteCompilerBackend(FakeBackend):
            def __init__(self):
                super().__init__()
                self.remote_compiler = mock.Mock()
                self.compiler_requests = []

            def observation_compiler(self, compiler, run_dir):
                self.compiler_requests.append((compiler, run_dir))
                return self.remote_compiler

        with tempfile.TemporaryDirectory() as directory:
            backend = RemoteCompilerBackend()
            controller = MODULE.RatePointController(
                backend, pathlib.Path(directory), run_id="remote-compiler"
            )
            original_compile = MODULE.compile_rate_plan

            def compile_with_remote_executor(request, *_args, **kwargs):
                self.assertIs(
                    kwargs.get("compiler_executor"), backend.remote_compiler
                )
                return make_plan(
                    request.aggregate_gbps,
                    request.duration_seconds,
                    request.batch_packets,
                    request.compute_consumer,
                )

            MODULE.compile_rate_plan = compile_with_remote_executor
            try:
                result = controller.preflight_request(
                    MODULE.RateRequest(0.1, 10.0),
                    pathlib.Path("observation.json"),
                    pathlib.Path("/remote/observation_config_compile"),
                )
            finally:
                MODULE.compile_rate_plan = original_compile

        self.assertEqual(result["TEST_RESULT"], "PASS")
        self.assertEqual(len(backend.compiler_requests), 1)

    def test_execute_cli_routes_through_real_controller_entry(self):
        with tempfile.TemporaryDirectory() as directory:
            original = MODULE.SshBackend
            original_compile = MODULE.compile_rate_plan
            MODULE.SshBackend = lambda **_kwargs: FakeBackend()
            MODULE.compile_rate_plan = lambda request, *_args: make_plan(
                request.aggregate_gbps, request.duration_seconds,
                request.batch_packets, request.compute_consumer
            )
            try:
                return_code = MODULE.main(
                    [
                        "--aggregate-gbps",
                        "1",
                        "--duration-seconds",
                        "10",
                        "--result-root",
                        directory,
                        "--qths-binary-dir",
                        "/tmp/task8c-release",
                        "--sender-binary-dir",
                        "/tmp/task8c-sender-release",
                        "--observation-config",
                        "/tmp/observation.json",
                        "--config-compiler",
                        "/tmp/observation_config_compile",
                        "--experiment-name",
                        "bootstrap-full-v1",
                        "--execute",
                    ]
                )
            finally:
                MODULE.SshBackend = original
                MODULE.compile_rate_plan = original_compile
            results = list(
                pathlib.Path(directory).glob("*/runs/measured-01.json")
            )
            self.assertEqual(len(results), 1)
            self.assertRegex(
                results[0].parents[1].name,
                r"^full-1Gbps-10s-\d{8}T\d{6}Z$",
            )
            result = json.loads(results[0].read_text())
        self.assertEqual(return_code, 0)
        self.assertEqual(result["TEST_RESULT"], "PASS")

    def test_preflight_cli_runs_same_gate_without_runtime_resources(self):
        with tempfile.TemporaryDirectory() as directory:
            original = MODULE.SshBackend
            original_compile = MODULE.compile_rate_plan
            backend = FakeBackend()
            MODULE.SshBackend = lambda **_kwargs: backend
            MODULE.compile_rate_plan = lambda request, *_args: make_plan(
                request.aggregate_gbps,
                request.duration_seconds,
                request.batch_packets,
                request.compute_consumer,
            )
            try:
                return_code = MODULE.main(
                    [
                        "--aggregate-gbps",
                        "0.1",
                        "--result-root",
                        directory,
                        "--qths-binary-dir",
                        "/tmp/task8c-release",
                        "--sender-binary-dir",
                        "/tmp/task8c-sender-release",
                        "--observation-config",
                        "/tmp/observation.json",
                        "--config-compiler",
                        "/tmp/observation_config_compile",
                        "--experiment-name",
                        "bootstrap-full-v1",
                        "--preflight-only",
                    ]
                )
            finally:
                MODULE.SshBackend = original
                MODULE.compile_rate_plan = original_compile
            results = list(pathlib.Path(directory).glob("*/result.json"))
            result = json.loads(results[0].read_text())
        self.assertEqual(return_code, 0)
        self.assertEqual(result["mode"], "preflight-only")
        self.assertEqual(backend.calls, ["PREPARE", "CONFIG_READY", "CLEANUP"])

    def test_execute_cli_returns_nonzero_when_cleanup_fails(self):
        class CleanupFailedBackend(FakeBackend):
            def cleanup(self, resources, run_dir):
                return {
                    "CLEANUP_RESULT": "FAIL",
                    "rings_destroyed": [],
                    "capability_removed": False,
                    "errors": ["ring remains"],
                }

        with tempfile.TemporaryDirectory() as directory:
            original = MODULE.SshBackend
            original_compile = MODULE.compile_rate_plan
            MODULE.SshBackend = lambda **_kwargs: CleanupFailedBackend()
            MODULE.compile_rate_plan = lambda request, *_args: make_plan(
                request.aggregate_gbps, request.duration_seconds,
                request.batch_packets, request.compute_consumer
            )
            try:
                return_code = MODULE.main(
                    [
                        "--aggregate-gbps",
                        "1",
                        "--result-root",
                        directory,
                        "--qths-binary-dir",
                        "/tmp/task8c-release",
                        "--sender-binary-dir",
                        "/tmp/task8c-sender-release",
                        "--observation-config",
                        "/tmp/observation.json",
                        "--config-compiler",
                        "/tmp/observation_config_compile",
                        "--experiment-name",
                        "bootstrap-full-v1",
                        "--execute",
                    ]
                )
            finally:
                MODULE.SshBackend = original
                MODULE.compile_rate_plan = original_compile
        self.assertEqual(return_code, 1)

    def test_sequence_cli_returns_nonzero_on_harness_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            original = MODULE.SshBackend
            original_compile = MODULE.compile_rate_plan
            MODULE.SshBackend = lambda **_kwargs: FakeBackend(
                fail_stage="PREPARE"
            )
            MODULE.compile_rate_plan = lambda request, *_args: make_plan(
                request.aggregate_gbps, request.duration_seconds,
                request.batch_packets, request.compute_consumer
            )
            try:
                return_code = MODULE.main(
                    [
                        "--aggregate-gbps",
                        "1",
                        "--warmup-runs",
                        "1",
                        "--measured-runs",
                        "1",
                        "--result-root",
                        directory,
                        "--qths-binary-dir",
                        "/tmp/task8c-release",
                        "--sender-binary-dir",
                        "/tmp/task8c-sender-release",
                        "--observation-config",
                        "/tmp/observation.json",
                        "--config-compiler",
                        "/tmp/observation_config_compile",
                        "--experiment-name",
                        "bootstrap-full-v1",
                        "--execute",
                    ]
                )
            finally:
                MODULE.SshBackend = original
                MODULE.compile_rate_plan = original_compile
        self.assertEqual(return_code, 1)

    def test_request_compile_exception_persists_harness_failure_and_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            backend = FakeBackend()
            controller = MODULE.RatePointController(
                backend, pathlib.Path(directory), run_id="bad-artifacts"
            )
            original_compile = MODULE.compile_rate_plan
            MODULE.compile_rate_plan = lambda *_args: (_ for _ in ()).throw(
                ValueError("compiler manifest mismatch")
            )
            try:
                result = controller.run_request(
                    MODULE.RateRequest(0.1, 10.0),
                    pathlib.Path("observation.json"),
                    pathlib.Path("observation_config_compile"),
                )
            finally:
                MODULE.compile_rate_plan = original_compile
            saved = json.loads(
                (pathlib.Path(directory) / "bad-artifacts" / "result.json").read_text()
            )
        self.assertEqual(result["TEST_RESULT"], "HARNESS_FAIL")
        self.assertEqual(saved["failure"]["stage"], "CONFIG_READY")
        self.assertIn("compiler manifest mismatch", saved["failure"]["stderr"])
        self.assertEqual(saved["cleanup"]["CLEANUP_RESULT"], "PASS")

    def test_execute_requires_explicit_qths_binary_directory(self):
        class MustNotConstructBackend:
            def __init__(self, **_kwargs):
                raise AssertionError("backend must not use an implicit stale build")

        original = MODULE.SshBackend
        MODULE.SshBackend = MustNotConstructBackend
        try:
            return_code = MODULE.main(
                ["--aggregate-gbps", "0.1", "--execute"]
            )
        finally:
            MODULE.SshBackend = original
        self.assertEqual(return_code, 2)

    def test_acceptance_sequence_runs_one_warmup_and_three_fresh_measurements(self):
        with tempfile.TemporaryDirectory() as directory:
            created = []

            def backend_factory():
                backend = FakeBackend()
                created.append(backend)
                return backend

            summary = MODULE.run_rate_sequence(
                make_plan(1.0, 10.0),
                backend_factory,
                pathlib.Path(directory),
                warmup_runs=1,
                measured_runs=3,
                suite_id="acceptance",
            )
            result_files = sorted(
                (pathlib.Path(directory) / "acceptance" / "runs").glob("*.json")
            )
            evidence_files = sorted(
                (pathlib.Path(directory) / "acceptance" / "runs").glob(
                    "*.evidence.log"
                )
            )
        self.assertEqual(len(created), 4)
        self.assertEqual(len(result_files), 4)
        self.assertEqual(len(evidence_files), 4)
        self.assertEqual(summary["TEST_RESULT"], "PASS")
        self.assertEqual(summary["warmup_count"], 1)
        self.assertEqual(summary["measured_count"], 3)
        self.assertEqual(summary["actual_aggregate_gbps"]["median"], 1.0)
        self.assertEqual(summary["actual_aggregate_gbps"]["minimum"], 1.0)
        self.assertEqual(summary["actual_aggregate_gbps"]["maximum"], 1.0)
        self.assertEqual(summary["actual_aggregate_gbps"]["spread"], 0.0)

    def test_acceptance_sequence_does_not_start_measurements_after_failed_warmup(self):
        class ProductFailedBackend(FakeBackend):
            def collect(self, plan, run_dir):
                raise MODULE.StageError(
                    "COLLECTING",
                    ["validate", "pipeline-statistics"],
                    1,
                    stderr="receiver accepted count mismatch",
                    classification="PRODUCT_FAIL",
                )

        with tempfile.TemporaryDirectory() as directory:
            created = []

            def backend_factory():
                backend = ProductFailedBackend()
                created.append(backend)
                return backend

            summary = MODULE.run_rate_sequence(
                make_plan(5.0, 10.0),
                backend_factory,
                pathlib.Path(directory),
                warmup_runs=1,
                measured_runs=3,
                suite_id="failed-warmup",
            )
            result_files = sorted(
                (pathlib.Path(directory) / "failed-warmup" / "runs").glob(
                    "*.json"
                )
            )

        self.assertEqual(len(created), 1)
        self.assertEqual(len(result_files), 1)
        self.assertEqual(summary["TEST_RESULT"], "PRODUCT_FAIL")
        self.assertEqual(len(summary["runs"]), 1)
        self.assertEqual(summary["runs"][0]["role"], "warmup")
        self.assertEqual(summary["runs"][0]["CLEANUP_RESULT"], "PASS")

    def test_compact_suite_run_keeps_json_and_raw_evidence_only(self):
        with tempfile.TemporaryDirectory() as directory:
            suite_root = pathlib.Path(directory) / "suite"
            run_dir = suite_root / "measured-01"
            (run_dir / "observation-artifacts").mkdir(parents=True)
            (run_dir / "qths").mkdir()
            (run_dir / "bundle").mkdir()
            (run_dir / "observation.json").write_text(
                '{"observation":{"observation_id":"test"}}\n'
            )
            (run_dir / "observation-artifacts" / "resolved_observation.json").write_text(
                '{"config_id":"abc"}\n'
            )
            (run_dir / "manifest.json").write_text(json.dumps({
                "run_id": "measured-01",
                "launcher": {"argv": ["controller"], "pid": 10},
                "preparation": {"start_utc": "2026-08-21-00:00:00"},
                "config": {"binary_sha": {"qths1:pipeline_worker": "abc"}},
            }))
            (run_dir / "state-history.jsonl").write_text(
                '{"state":"PREPARE"}\n{"state":"CLEANED"}\n'
            )
            (run_dir / "sender-processes.json").write_text(json.dumps([
                {"role": "sender", "argv": ["fpga_sender_sim"], "returncode": 0}
            ]))
            (run_dir / "qths" / "receiver.log").write_text(
                "progress that should be dropped\n"
                "Receive summary: accepted=10, wrong_length=0, published=10\n"
            )
            (run_dir / "qths" / "pipeline-worker.log").write_text(
                "cannot configure staged GPU pipeline: pinned allocation failed\n"
                "ERR: Error calling open function\n"
            )
            (run_dir / "bundle" / "temporary.sh").write_text("temporary\n")
            result = {
                "TEST_RESULT": "HARNESS_FAIL",
                "run_id": "measured-01",
                "statistics": {"receiver": {"accepted": 10}},
                "cleanup": {"CLEANUP_RESULT": "PASS"},
            }
            (run_dir / "result.json").write_text(json.dumps(result))

            compact = MODULE.compact_suite_run(suite_root, "measured-01", result)

            run_json = suite_root / "runs" / "measured-01.json"
            evidence = suite_root / "runs" / "measured-01.evidence.log"
            saved = json.loads(run_json.read_text())
            self.assertFalse(run_dir.exists())
            self.assertTrue((suite_root / "observation.json").is_file())
            self.assertTrue((suite_root / "resolved_observation.json").is_file())
            self.assertTrue((suite_root / "preflight.json").is_file())
            self.assertEqual(saved["stages"][0]["state"], "PREPARE")
            self.assertEqual(saved["processes"][1]["role"], "sender")
            self.assertIn("Receive summary: accepted=10", evidence.read_text())
            self.assertIn(
                "cannot configure staged GPU pipeline: pinned allocation failed",
                evidence.read_text(),
            )
            self.assertNotIn("progress that should be dropped", evidence.read_text())
            self.assertEqual(
                compact["evidence_sha256"],
                hashlib.sha256(evidence.read_bytes()).hexdigest(),
            )

    def test_compaction_preserves_nsys_report_outside_verbose_run(self):
        with tempfile.TemporaryDirectory() as directory:
            suite_root = pathlib.Path(directory) / "suite"
            run_dir = suite_root / "measured-01"
            profile_dir = run_dir / "qths" / "nsys"
            profile_dir.mkdir(parents=True)
            report = profile_dir / "pipeline-worker.nsys-rep"
            report.write_bytes(b"nsys-report")
            (run_dir / "manifest.json").write_text("{}\n")
            result = {
                "TEST_RESULT": "HARNESS_FAIL",
                "run_id": "measured-01",
                "cleanup": {"CLEANUP_RESULT": "PASS"},
            }

            compact = MODULE.compact_suite_run(
                suite_root, "measured-01", result
            )

            retained = (
                suite_root / "profiles" / "measured-01" /
                "pipeline-worker.nsys-rep"
            )
            self.assertFalse(run_dir.exists())
            self.assertEqual(retained.read_bytes(), b"nsys-report")
            self.assertEqual(
                compact["profiling"]["reports"][0]["path"],
                "profiles/measured-01/pipeline-worker.nsys-rep",
            )
            self.assertEqual(
                compact["profiling"]["reports"][0]["sha256"],
                hashlib.sha256(b"nsys-report").hexdigest(),
            )

    def test_suite_identity_ignores_compiler_temporary_source_path_only(self):
        with tempfile.TemporaryDirectory() as directory:
            suite_root = pathlib.Path(directory) / "suite"
            suite_root.mkdir()
            result = {
                "plan": {
                    "resolved_plan": {
                        "config_id": "abc",
                        "geometry_id": "def",
                    }
                }
            }
            for run_name, source_path in (
                ("warmup-01", "/tmp/compiler-warmup/config-4.json"),
                ("measured-01", "/tmp/compiler-measured/config-4.json"),
            ):
                run_dir = suite_root / run_name
                artifacts = run_dir / "observation-artifacts"
                artifacts.mkdir(parents=True)
                (artifacts / "resolved_observation.json").write_text(
                    json.dumps({
                        "config_id": "abc",
                        "geometry_id": "def",
                        "source_path": source_path,
                        "resolved": {"raw_block_bytes": 52838400},
                    })
                )
                MODULE._copy_suite_identity(run_dir, suite_root, result)

            saved = json.loads(
                (suite_root / "resolved_observation.json").read_text()
            )
            self.assertEqual(
                saved["source_path"], "/tmp/compiler-warmup/config-4.json"
            )

    def test_suite_identity_rejects_real_resolved_configuration_change(self):
        with tempfile.TemporaryDirectory() as directory:
            suite_root = pathlib.Path(directory) / "suite"
            suite_root.mkdir()
            result = {"plan": {"resolved_plan": {}}}
            for run_name, block_bytes in (
                ("warmup-01", 52838400),
                ("measured-01", 52838401),
            ):
                run_dir = suite_root / run_name
                artifacts = run_dir / "observation-artifacts"
                artifacts.mkdir(parents=True)
                (artifacts / "resolved_observation.json").write_text(
                    json.dumps({
                        "config_id": "abc",
                        "geometry_id": "def",
                        "source_path": f"/tmp/{run_name}/config.json",
                        "resolved": {"raw_block_bytes": block_bytes},
                    })
                )
                if run_name == "warmup-01":
                    MODULE._copy_suite_identity(run_dir, suite_root, result)
                else:
                    with self.assertRaisesRegex(
                        ValueError, "suite configuration identity changed"
                    ):
                        MODULE._copy_suite_identity(run_dir, suite_root, result)

    def test_compact_failed_run_keeps_first_failure_debug_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            suite_root = pathlib.Path(directory) / "suite"
            run_dir = suite_root / "warmup-01"
            run_dir.mkdir(parents=True)
            qths = run_dir / "qths"
            qths.mkdir()
            (qths / "pipeline-worker.log").write_text(
                "registered input DADA ring with CUDA\n"
                "cannot configure staged GPU pipeline: fixture failure\n"
            )
            (run_dir / "manifest.json").write_text("{}\n")
            (run_dir / "state-history.jsonl").write_text(
                '{"state":"FAIL"}\n'
            )
            result = {
                "TEST_RESULT": "PRODUCT_FAIL",
                "run_id": "warmup-01",
                "failure": {
                    "stage": "COLLECTING",
                    "argv": ["validate", "pipeline-statistics"],
                    "exit_code": 1,
                    "stdout": "receiver summary evidence",
                    "stderr": "count mismatch",
                },
                "cleanup": {"CLEANUP_RESULT": "PASS", "rings_destroyed": ["00d2"]},
            }
            (run_dir / "result.json").write_text(json.dumps(result))

            MODULE.compact_suite_run(suite_root, "warmup-01", result)

            debug = suite_root / "debug" / "warmup-01"
            self.assertTrue((debug / "failed-command.json").is_file())
            self.assertEqual(
                (debug / "failed-process.log").read_text(),
                "receiver summary evidence\ncount mismatch\n",
            )
            self.assertTrue((debug / "resource-snapshot.json").is_file())
            self.assertEqual(
                (debug / "pipeline-worker.log").read_text(),
                "registered input DADA ring with CUDA\n"
                "cannot configure staged GPU pipeline: fixture failure\n",
            )

    def test_pass_compaction_fails_closed_on_incomplete_process_ledger(self):
        with tempfile.TemporaryDirectory() as directory:
            suite_root = pathlib.Path(directory) / "suite"
            run_dir = suite_root / "measured-01"
            run_dir.mkdir(parents=True)
            (run_dir / "manifest.json").write_text(json.dumps({
                "plan": {
                    "pipeline_stage": "gpu",
                    "config_id": "a" * 64,
                    "nant": 2,
                },
                "config": {"binary_sha": {"qths1:pipeline_worker": "b" * 64}},
            }))
            result = {
                "TEST_RESULT": "PASS",
                "run_id": "measured-01",
                "cleanup": {"CLEANUP_RESULT": "PASS"},
            }

            compact = MODULE.compact_suite_run(
                suite_root, "measured-01", result
            )

            self.assertEqual(compact["TEST_RESULT"], "HARNESS_FAIL")
            self.assertEqual(
                compact["failure"]["stage"], "ARTIFACT_COMPACTION"
            )
            self.assertIn(
                "missing required role", compact["failure"]["stderr"]
            )
            self.assertTrue(
                (suite_root / "debug" / "measured-01" /
                 "failed-command.json").is_file()
            )

    def test_pass_compaction_expects_two_host_sharded_senders_for_four_stations(self):
        with tempfile.TemporaryDirectory() as directory:
            suite_root = pathlib.Path(directory) / "suite"
            run_dir = suite_root / "warmup-01"
            run_dir.mkdir(parents=True)
            (run_dir / "manifest.json").write_text(json.dumps({
                "plan": {
                    "pipeline_stage": "unpack",
                    "config_id": "a" * 64,
                    "nant": 4,
                },
                "config": {"binary_sha": {"qths1:rdma2dada": "b" * 64}},
            }))
            result = {
                "TEST_RESULT": "PASS",
                "run_id": "warmup-01",
                "cleanup": {"CLEANUP_RESULT": "PASS"},
            }

            with mock.patch.object(
                MODULE.task8c_artifacts, "validate_process_ledger"
            ) as validate:
                MODULE.compact_suite_run(suite_root, "warmup-01", result)

            self.assertEqual(validate.call_args.args[2], {"sender": 2})

    def test_repeated_runs_share_the_suite_observation_identity(self):
        suite = pathlib.Path("/results/full-30Gbps-30s")
        self.assertEqual(
            MODULE.observation_id_for_run_directory(suite / "warmup-01"),
            "full-30Gbps-30s",
        )
        self.assertEqual(
            MODULE.observation_id_for_run_directory(suite / "measured-03"),
            "full-30Gbps-30s",
        )
        self.assertEqual(
            MODULE.observation_id_for_run_directory(suite / "diagnostic"),
            "diagnostic",
        )

    def test_acceptance_sequence_fails_when_any_run_cleanup_fails(self):
        class CleanupFailedBackend(FakeBackend):
            def cleanup(self, resources, run_dir):
                result = super().cleanup(resources, run_dir)
                result.update(
                    {
                        "CLEANUP_RESULT": "FAIL",
                        "errors": ["compute ring still exists"],
                    }
                )
                return result

        with tempfile.TemporaryDirectory() as directory:
            summary = MODULE.run_rate_sequence(
                make_plan(1.0, 10.0),
                CleanupFailedBackend,
                pathlib.Path(directory),
                warmup_runs=0,
                measured_runs=1,
                suite_id="cleanup-failed",
            )
        self.assertEqual(summary["TEST_RESULT"], "HARNESS_FAIL")
        self.assertEqual(summary["runs"][0]["TEST_RESULT"], "PASS")
        self.assertEqual(summary["runs"][0]["CLEANUP_RESULT"], "FAIL")

    def test_request_sequence_classifies_cleanup_failure_as_harness_failure(self):
        class CleanupFailedBackend(FakeBackend):
            def cleanup(self, resources, run_dir):
                return {
                    "CLEANUP_RESULT": "FAIL",
                    "rings_destroyed": [],
                    "capability_removed": False,
                    "errors": ["ring remains"],
                }

        with tempfile.TemporaryDirectory() as directory:
            original_compile = MODULE.compile_rate_plan
            MODULE.compile_rate_plan = lambda request, *_args: make_plan(
                request.aggregate_gbps,
                request.duration_seconds,
                request.batch_packets,
                request.compute_consumer,
            )
            try:
                summary = MODULE.run_rate_request_sequence(
                    MODULE.RateRequest(0.1, 10.0),
                    pathlib.Path("observation.json"),
                    pathlib.Path("observation_config_compile"),
                    CleanupFailedBackend,
                    pathlib.Path(directory),
                    warmup_runs=0,
                    measured_runs=3,
                    suite_id="cleanup-failure",
                )
            finally:
                MODULE.compile_rate_plan = original_compile
        self.assertEqual(summary["TEST_RESULT"], "HARNESS_FAIL")
        self.assertEqual(len(summary["runs"]), 1)
        self.assertEqual(summary["runs"][0]["TEST_RESULT"], "PASS")
        self.assertEqual(summary["runs"][0]["CLEANUP_RESULT"], "FAIL")

    def test_characterization_sequence_completes_performance_failure_repetitions(self):
        class PerformanceFailedBackend(FakeBackend):
            def collect(self, plan, run_dir):
                statistics = super().collect(plan, run_dir)
                statistics["receiver"]["accepted"] -= 20
                statistics["receiver"]["published"] -= 20
                statistics["unpack"].update({
                    "records": statistics["receiver"]["accepted"],
                    "accepted": statistics["receiver"]["accepted"],
                    "complete_groups": plan.group_count - 10,
                    "incomplete_groups": 10,
                    "fully_missing_groups": 0,
                    "missing_station": 20,
                })
                statistics["compute"].update({
                    "consumer": "dada_dbnull",
                    "exit_code": 0,
                    "zero_copy": True,
                    "single_transfer": True,
                })
                return statistics

        with tempfile.TemporaryDirectory() as directory:
            with mock.patch.object(
                MODULE,
                "compile_rate_plan",
                side_effect=lambda request, *_args: dataclasses.replace(
                    make_plan(
                        request.aggregate_gbps,
                        request.duration_seconds,
                        compute_consumer="dbnull",
                        pipeline_stage="unpack",
                    ),
                    unpack_start_delay_seconds=1,
                ),
            ):
                summary = MODULE.run_rate_request_sequence(
                    MODULE.RateRequest(
                        30.0,
                        60.0,
                        compute_consumer="dbnull",
                        pipeline_stage="unpack",
                        worker_cpu_list="14,15,19",
                        unpack_start_delay_seconds=1,
                    ),
                    pathlib.Path("observation.json"),
                    pathlib.Path("observation_config_compile"),
                    PerformanceFailedBackend,
                    pathlib.Path(directory),
                    warmup_runs=1,
                    measured_runs=3,
                    suite_id="single-worker-characterization",
                    performance_characterization=True,
                )

        self.assertEqual(summary["TEST_RESULT"], "PERFORMANCE_FAIL")
        self.assertEqual(len(summary["runs"]), 4)
        self.assertEqual(
            [run["run_id"] for run in summary["runs"]],
            ["warmup-01", "measured-01", "measured-02", "measured-03"],
        )
        self.assertTrue(summary["performance_characterization"])
        loss = summary["unpack_loss_characterization"]
        self.assertEqual(loss["measured_repetitions"], 3)
        self.assertEqual(loss["sender_to_receiver_packet_deficit"]["median"], 20)
        self.assertEqual(loss["formal_unpack_record_deficit"]["median"], 20)
        self.assertEqual(loss["receiver_to_unpack_record_gap"]["median"], 0)
        self.assertEqual(loss["missing_station_records"]["median"], 20)
        self.assertEqual(loss["incomplete_groups"]["median"], 10)

    def test_characterization_sequence_still_stops_on_product_failure(self):
        class ProductFailedBackend(FakeBackend):
            def collect(self, plan, run_dir):
                raise MODULE.StageError(
                    "COLLECTING",
                    ["validate", "pipeline-statistics"],
                    1,
                    stderr="bad header",
                    classification="PRODUCT_FAIL",
                )

        with tempfile.TemporaryDirectory() as directory:
            with mock.patch.object(
                MODULE,
                "compile_rate_plan",
                side_effect=lambda request, *_args: make_plan(
                    request.aggregate_gbps,
                    request.duration_seconds,
                    compute_consumer="dbnull",
                    pipeline_stage="unpack",
                ),
            ):
                summary = MODULE.run_rate_request_sequence(
                    MODULE.RateRequest(
                        30.0,
                        60.0,
                        compute_consumer="dbnull",
                        pipeline_stage="unpack",
                        worker_cpu_list="14,15,19",
                    ),
                    pathlib.Path("observation.json"),
                    pathlib.Path("observation_config_compile"),
                    ProductFailedBackend,
                    pathlib.Path(directory),
                    warmup_runs=1,
                    measured_runs=3,
                    suite_id="product-failure",
                    performance_characterization=True,
                )

        self.assertEqual(summary["TEST_RESULT"], "PRODUCT_FAIL")
        self.assertEqual(len(summary["runs"]), 1)

    def test_cli_parses_explicit_performance_characterization_mode(self):
        args = MODULE._build_parser().parse_args([
            "--aggregate-gbps", "30.2505",
            "--pipeline-stage", "unpack",
            "--compute-consumer", "dbnull",
            "--performance-characterization",
            "--execute",
        ])

        self.assertTrue(args.performance_characterization)

    def test_every_run_persists_a_manifest_before_remote_work(self):
        with tempfile.TemporaryDirectory() as directory:
            controller = MODULE.RatePointController(
                FakeBackend(), pathlib.Path(directory), run_id="manifest"
            )
            controller.run(make_plan(1.0, 10.0))
            manifest = json.loads(
                (pathlib.Path(directory) / "manifest" / "manifest.json").read_text()
            )
        self.assertEqual(manifest["run_id"], "manifest")
        self.assertEqual(manifest["hosts"], ["HF", "qths1", "qtpulsar1", "qtpulsar2"])
        self.assertEqual(manifest["plan"]["aggregate_gbps"], 1.0)
        self.assertIn("controller_sha256", manifest)
        self.assertEqual(manifest["config"]["config_sha_match"], True)

    def test_test_host_manifest_does_not_execute_or_require_git(self):
        with tempfile.TemporaryDirectory() as directory:
            controller = MODULE.RatePointController(
                FakeBackend(), pathlib.Path(directory), run_id="without-git"
            )
            with mock.patch.object(
                MODULE.subprocess,
                "run",
                side_effect=FileNotFoundError("git executable is unavailable"),
            ) as git_probe:
                result = controller.run(make_plan(1.0, 10.0))
            manifest = json.loads(
                (pathlib.Path(directory) / "without-git" / "manifest.json").read_text()
            )
        self.assertEqual(result["TEST_RESULT"], "PASS")
        git_probe.assert_not_called()
        self.assertIsNone(manifest["git_commit"])
        self.assertFalse(manifest["git_required_on_test_host"])

    def test_cleanup_exception_still_persists_original_result(self):
        class CleanupRaisesBackend(FakeBackend):
            def cleanup(self, resources, run_dir):
                raise RuntimeError("cleanup transport disconnected")

        with tempfile.TemporaryDirectory() as directory:
            controller = MODULE.RatePointController(
                CleanupRaisesBackend(), pathlib.Path(directory), run_id="cleanup-raises"
            )
            result = controller.run(make_plan(1.0, 10.0))
            saved = json.loads(
                (pathlib.Path(directory) / "cleanup-raises" / "result.json").read_text()
            )
        self.assertEqual(result["TEST_RESULT"], "PASS")
        self.assertEqual(saved["TEST_RESULT"], "PASS")
        self.assertEqual(saved["cleanup"]["CLEANUP_RESULT"], "FAIL")
        self.assertIn("cleanup transport disconnected", saved["cleanup"]["errors"][0])


class Task5FullHostEntryTest(unittest.TestCase):
    """Regressions for the separate-host paper-profile test entry only."""

    def qths2_plan(self):
        plan = make_plan(30.2505, 60.0, compute_consumer="dbnull")
        source = plan.source
        source["receiver"].update(
            destination_ip="174.0.1.112", destination_mac="98:03:9b:aa:96:68"
        )
        resolved = dict(plan.resolved_plan, source_json=json.dumps(source))
        return dataclasses.replace(plan, resolved_plan=resolved, receiver_host="qths2")

    def test_qths2_routes_compiler_transfers_and_cleanup_to_actual_host(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            config = root / "observation.json"
            config.write_text("{}")
            transport = RecordingTransport()
            backend = MODULE.SshBackend(
                transport=transport, known_hosts=root / "known-hosts",
                receiver_host="qths2", start_lead_seconds=120,
                runtime_library_path="/usr/local/cuda-12.8/lib64:/home/user/psrdada/lib",
            )
            compiler = backend.observation_compiler(pathlib.Path("/exact/compiler"), root)
            compiler(config, None, 30.2505)
            compiler.close()
            commands = [call[2] for call in transport.calls]
            compiler_command = next(argv for argv in commands if "--config" in argv)
            self.assertEqual(compiler_command[compiler_command.index("--") + 1:][:3], [
                "env", "LD_LIBRARY_PATH=/usr/local/cuda-12.8/lib64:/home/user/psrdada/lib",
                "/exact/compiler",
            ])
            run_dir = root / "suite" / "measured-01"
            run_dir.mkdir(parents=True)
            plan = self.qths2_plan()
            preparation = backend.prepare(plan, run_dir)
            evidence = backend.prepare_configs(plan, run_dir, preparation)
            backend._rings_acquired = ["00d2", "00d4", "00d6"]
            backend._capability_added = True
            cleanup = backend.cleanup(MODULE.RunResources(), run_dir)
            commands = [call[2] for call in transport.calls]
            self.assertEqual(preparation["start_utc"], "2030-01-01-00:02:00")
            self.assertEqual(cleanup["CLEANUP_RESULT"], "PASS")
            self.assertTrue(any("qths2" in argv and "cleanup.sh" in " ".join(argv)
                                for argv in commands))
            self.assertFalse(any("qths1" in " ".join(argv) for argv in commands))
            self.assertIn("qths2:rdma2dada", evidence["binary_sha"])
            self.assertIn("qths2:ethtool", evidence["binary_sha"])
            self.assertFalse(any(key.startswith("qths1:") for key in evidence["binary_sha"]))
            self.assertIn("qths2:start.sh", evidence["config_sha"])
            manifest = MODULE.RatePointController(backend, root)._manifest(plan)
            self.assertEqual(manifest["hosts"], ["HF", "qths2", "qtpulsar1", "qtpulsar2"])
            process_dir = run_dir / "qths"
            process_dir.mkdir()
            (process_dir / "worker.process.json").write_text(json.dumps({"pid": 123}))
            manifest["config"] = evidence
            processes = MODULE._compact_processes(run_dir, manifest)
            worker = next(item for item in processes if item["role"] == "vdif_unpack_worker")
            self.assertEqual(worker["host"], "qths2")
            self.assertEqual(worker["binary_sha256"], "abc123")

    def test_qths2_cleanup_failure_is_independent_of_original_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            backend = MODULE.SshBackend(
                transport=CleanupFailureTransport(), receiver_host="qths2"
            )
            backend.remote_run_dir = "/tmp/task8c-qths2-cleanup-failure"
            backend._rings_acquired = ["00d2"]
            cleanup = backend.cleanup(MODULE.RunResources(), root)
        self.assertEqual(cleanup["CLEANUP_RESULT"], "FAIL")
        self.assertTrue(any("ring 00d4 still exists" in error for error in cleanup["errors"]))

    def test_full_paper_geometry_and_host_experiment_are_preserved(self):
        import generate_gpu_pressure_fixture as fixture
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            source = fixture.build_config(SCRIPT.parents[1], "/restored/weights.npy", "power", "59.99616")
            source["receiver"].update(destination_ip="174.0.1.112", destination_mac="98:03:9b:aa:96:68")
            source["blocks"]["window_blocks"] = 33
            template = root / "observation.json"
            template.write_text(json.dumps(source))
            profile_path = SCRIPT.parents[1] / "config/testing/profiles/qths1-unpack-30p2505gbps-60s-a469-v1.json"
            profile = MODULE.task8c_profiles.load_profile(profile_path)
            request = MODULE.task8c_profiles.apply_profile(MODULE.RateRequest(
                30.2505, 60.0, compute_consumer="dbnull", gpu_worker_cpu=21,
                receiver_host="qths2", experiment_name="paper-qths2-current-binary",
                baseline_profile_path=str(profile_path), start_lead_seconds=120,
            ), profile)
            plan = self.qths2_plan()
            derived = dict(plan.resolved_plan["resolved"], expected_groups=117180,
                           raw_block_bytes=50336832, compute_block_bytes=49946624,
                           output_block_bytes=582400, records_per_block=12194,
                           window_payload_bytes=1648238592)
            rings = dict(plan.ring_plan["rings"])
            for name, size, count in (("raw", 50336832, 16), ("compute", 49946624, 8), ("output", 582400, 8)):
                rings[name] = dict(rings[name], block_bytes=size, blocks=count)
            plan = dataclasses.replace(plan, group_count=117180, records_per_block=12194,
                resolved_plan=dict(plan.resolved_plan, resolved=derived, source_json=json.dumps(source)),
                ring_plan=dict(plan.ring_plan, rings=rings))
            with mock.patch.object(MODULE, "_run_observation_compiler"), mock.patch.object(
                MODULE.RatePlan, "from_artifact_directory", return_value=plan
            ):
                compiled = MODULE.compile_rate_plan(request, template, pathlib.Path("/compiler"), root / "run", object())
            rendered = json.loads((root / "run/observation.json").read_text())
            senders = [MODULE.build_sender_config(compiled, spec.station_ids, spec.source_ip, spec.source_port,
                        "2030-01-01-00:02:00") for spec in MODULE.sender_specs_for_plan(compiled, "paper")]
            bundle = MODULE.build_qths_bundle(compiled, str(root / "remote"))
            for name in ("prepare.sh", "start.sh", "finish.sh", "cleanup.sh"):
                script = root / name
                script.write_text(bundle[name])
                subprocess.run(["bash", "-n", str(script)], check=True)
        self.assertEqual(compiled.group_count, 117180)
        self.assertEqual(compiled.preparation_groups, 1953)
        self.assertEqual(compiled.packets_per_second, 1953)
        self.assertEqual(compiled.reorder_horizon_groups, 416)
        self.assertEqual(rendered["blocks"]["window_blocks"], 33)
        self.assertEqual(rendered["observation"]["duration_seconds"], "59.99616")
        self.assertEqual(rendered["processing"], source["processing"])
        self.assertEqual([len(sender["station"]["station_ids"]) for sender in senders], [235, 234])
        self.assertEqual([sender["source"]["port"] for sender in senders], [45871, 55871])
        self.assertEqual([sender["time"]["group_count"] for sender in senders], [119133, 119133])
        self.assertTrue(all(sender["destination"]["ip"] == "174.0.1.112" for sender in senders))
        self.assertEqual(compiled.profile_evidence["status"], "EXPERIMENT")
        self.assertEqual(compiled.profile_evidence["differences"], [
            {"field": "target_host", "baseline": "qths1", "effective": "qths2"}
        ])

    def test_qths2_endpoint_mismatch_rejected_before_remote_resources(self):
        with tempfile.TemporaryDirectory() as directory:
            transport = RecordingTransport()
            backend = MODULE.SshBackend(transport=transport, receiver_host="qths2")
            with self.assertRaisesRegex(ValueError, "endpoint.*qths2"):
                backend.prepare(make_plan(), pathlib.Path(directory))
            self.assertEqual(transport.calls, [])

    def test_expired_qths2_start_refreshes_by_120_seconds_without_sleep(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            backend = MODULE.SshBackend(
                transport=ExpiringStartTransport(), receiver_host="qths2",
                start_lead_seconds=120, known_hosts=root / "known-hosts",
            )
            backend.local_run_dir = root
            backend.remote_run_dir = "/tmp/task8c-qths2-refresh"
            backend.preparation = {"start_utc": "2030-01-01-00:02:00"}
            with mock.patch.object(MODULE.time, "sleep", side_effect=AssertionError("no extra lead sleep")):
                backend.start_senders(self.qths2_plan(), root)
            sender = json.loads((root / "bundle/sender101.json").read_text())
        self.assertEqual(sender["time"]["start_utc"], "2030-01-01-00:04:50")
        self.assertEqual(sender["destination"]["ip"], "174.0.1.112")

    def test_qths2_profile_requires_named_host_experiment(self):
        common = [
            "--aggregate-gbps", "30.2505", "--duration-seconds", "60",
            "--compute-consumer", "dbnull", "--pipeline-stage", "full",
            "--gpu-worker-cpu", "21", "--receiver-host", "qths2",
            "--start-lead-seconds", "120", "--baseline-profile",
            str(SCRIPT.parents[1] / "config/testing/profiles/qths1-unpack-30p2505gbps-60s-a469-v1.json"),
            "--dry-run",
        ]
        with mock.patch("sys.stderr", new_callable=io.StringIO):
            self.assertEqual(MODULE.main(common), 2)
        with mock.patch("sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(MODULE.main(common + ["--experiment-name", "paper-qths2-current-binary"]), 0)
        request = json.loads(output.getvalue())
        self.assertEqual(request["receiver_host"], "qths2")
        self.assertEqual(request["start_lead_seconds"], 120)
        self.assertEqual(request["unpack_start_delay_seconds"], 1)

    def test_runtime_library_path_reaches_actual_wrapper_child(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            bundle = MODULE.build_qths_bundle(make_plan(), str(root))
            (root / "prepare.sh").write_text(bundle["prepare.sh"])
            (root / "supervise.py").write_text(
                "import os,pathlib,sys\n"
                "pathlib.Path(sys.argv[1]+'.env').write_text(os.environ.get('LD_LIBRARY_PATH',''))\n"
            )
            backend = MODULE.SshBackend(runtime_library_path="/cuda/lib64:/psrdada/lib")
            backend.local_run_dir = root
            backend.remote_run_dir = str(root)
            backend._write_bundle(make_plan(), "2030-01-01-00:02:00")
            script = (root / "bundle/qths/prepare.sh").read_text()
            (root / "prepare.sh").write_text(script)
            subprocess.run(["bash", str(root / "prepare.sh")], capture_output=True, check=False)
            self.assertEqual((root / "raw-ring.exit.env").read_text(), "/cuda/lib64:/psrdada/lib")

    def test_zero_warmup_runs_exactly_three_measurements_without_suite_sleep(self):
        with tempfile.TemporaryDirectory() as directory, mock.patch.object(
            MODULE.time, "sleep", side_effect=AssertionError("no extra suite sleep")
        ):
            summary = MODULE.run_rate_sequence(
                make_plan(), FakeBackend, pathlib.Path(directory), 0, 3, "paper-profile"
            )
        self.assertEqual([run["run_id"] for run in summary["runs"]],
                         ["measured-01", "measured-02", "measured-03"])

    def test_selected_host_failure_stops_remaining_repetitions_after_cleanup(self):
        class FailedTransport(RecordingTransport):
            def run(self, argv, stage, check=True):
                if stage == "PIPELINE_READY" and any("start.sh" in item for item in argv):
                    self.calls.append(("run", stage, list(argv)))
                    raise MODULE.StageError(stage, argv, 23, "", "first failure")
                return super().run(argv, stage, check)
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            transport = FailedTransport()
            summary = MODULE.run_rate_sequence(
                self.qths2_plan(), lambda: MODULE.SshBackend(
                    transport=transport, receiver_host="qths2", known_hosts=root / "known-hosts"
                ), root, 0, 3, "failure"
            )
            result = json.loads((root / "failure/runs/measured-01.json").read_text())
        self.assertEqual(len(summary["runs"]), 1)
        self.assertEqual(summary["TEST_RESULT"], "PRODUCT_FAIL")
        self.assertEqual(result["cleanup"]["CLEANUP_RESULT"], "PASS")
        self.assertEqual(result["failure"]["stderr"], "first failure")
        self.assertTrue(any("qths2" in call[2] and "cleanup.sh" in " ".join(call[2])
                            for call in transport.calls))

    def test_partial_qths2_prepare_runs_scoped_cleanup_without_claiming_candidate_keys(self):
        class PartialPrepareTransport(RecordingTransport):
            def run(self, argv, stage, check=True):
                if stage == "RINGS_READY" and any("prepare.sh" in item for item in argv):
                    self.calls.append(("run", stage, list(argv)))
                    raise MODULE.StageError(stage, argv, 23, "raw owner started", "output allocation failed")
                return super().run(argv, stage, check)
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            transport = PartialPrepareTransport()
            summary = MODULE.run_rate_sequence(self.qths2_plan(), lambda: MODULE.SshBackend(
                transport=transport, receiver_host="qths2", known_hosts=root / "known-hosts"
            ), root, 0, 3, "partial-prepare")
            result = json.loads((root / "partial-prepare/runs/measured-01.json").read_text())
        cleanup_commands = [call[2] for call in transport.calls if call[1] == "CLEANUP"]
        self.assertEqual(len(summary["runs"]), 1)
        self.assertEqual(result["TEST_RESULT"], "ENV_BLOCKED")
        self.assertEqual(result["cleanup"]["CLEANUP_RESULT"], "PASS")
        self.assertEqual(result["cleanup"]["rings_destroyed"], [])
        self.assertTrue(any("qths2" in argv and any(item.endswith("/cleanup.sh") for item in argv)
                            for argv in cleanup_commands))
        self.assertFalse(any("qths1" in " ".join(argv) for argv in cleanup_commands))

    def test_failed_partial_prepare_cleanup_retains_ownership_directory_and_stops(self):
        class FailedPartialCleanupTransport(RecordingTransport):
            def run(self, argv, stage, check=True):
                if "StrictHostKeyChecking=accept-new" in argv:
                    host_file = next(item.split("=", 1)[1] for item in argv
                                     if item.startswith("UserKnownHostsFile="))
                    pathlib.Path(host_file).write_text("fixture-host-key\n")
                if stage == "RINGS_READY" and any(item.endswith("/prepare.sh") for item in argv):
                    self.calls.append(("run", stage, list(argv)))
                    raise MODULE.StageError(stage, argv, 23, "raw owner started", "output allocation failed")
                if stage == "CLEANUP" and any(item.endswith("/cleanup.sh") for item in argv):
                    self.calls.append(("run", stage, list(argv)))
                    return MODULE.subprocess.CompletedProcess(argv, 24, "", "owned raw ring remains")
                return super().run(argv, stage, check)
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            transport = FailedPartialCleanupTransport()
            backends = []
            def backend_factory():
                backend = MODULE.SshBackend(transport=transport, receiver_host="qths2",
                                            known_hosts=root / "known-hosts")
                backends.append(backend)
                return backend
            summary = MODULE.run_rate_sequence(self.qths2_plan(), backend_factory, root, 0, 3, "partial-failed")
            result = json.loads((root / "partial-failed/runs/measured-01.json").read_text())
            self.assertTrue(backends[0].known_hosts.exists())
        cleanup_commands = [call[2] for call in transport.calls if call[1] == "CLEANUP"]
        self.assertEqual(len(summary["runs"]), 1)
        self.assertEqual(result["TEST_RESULT"], "ENV_BLOCKED")
        self.assertEqual(result["cleanup"]["CLEANUP_RESULT"], "FAIL")
        self.assertEqual(result["cleanup"]["rings_destroyed"], [])
        self.assertFalse(result["cleanup"]["capability_removed"])
        self.assertEqual(result["cleanup"]["retained_remote_run_dir"], backends[0].remote_run_dir)
        self.assertTrue(any("owned raw ring remains" in error for error in result["cleanup"]["errors"]))
        self.assertFalse(any("rm" in argv and "-rf" in argv for argv in cleanup_commands))

    def test_failed_allocator_marker_never_deletes_foreign_key(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            allocator = root / "fake-dada-db"
            allocator.write_text(
                "#!/bin/sh\n"
                "if [ \"$1\" = -d ]; then printf '%s\\n' \"$3\" >> \"$(dirname \"$0\")/destroyed\"; exit 0; fi\n"
                "if [ \"$2\" = 00d6 ]; then echo 'foreign output key already exists' >&2; exit 19; fi\n"
                "exec /bin/sleep 30\n"
            )
            allocator.chmod(0o755)
            bundle = MODULE.build_qths_bundle(make_plan(), str(root), dada_db_path=str(allocator))
            (root / "prepare.sh").write_text(bundle["prepare.sh"])
            (root / "cleanup.sh").write_text(bundle["cleanup.sh"])
            (root / "supervise.py").write_text(
                "import os,sys\nos.execv(sys.argv[2], sys.argv[2:])\n"
            )
            try:
                prepared = subprocess.run(["bash", str(root / "prepare.sh")], text=True,
                                          capture_output=True, timeout=5, check=False)
                self.assertNotEqual(prepared.returncode, 0)
                self.assertTrue((root / "raw-ring.created").exists())
                self.assertTrue((root / "compute-ring.created").exists())
                self.assertFalse((root / "output-ring.created").exists())
                self.assertTrue((root / "output-ring.attempted").exists())
                cleaned = subprocess.run(["bash", str(root / "cleanup.sh")], text=True,
                                         capture_output=True, timeout=5, check=False)
                self.assertNotEqual(cleaned.returncode, 0)
                self.assertIn("ownership is uncertain", cleaned.stderr)
                self.assertEqual((root / "destroyed").read_text().splitlines(), ["00d2", "00d4"])
                self.assertTrue((root / "output-ring.attempted").exists())
            finally:
                for name in ("raw", "compute", "output"):
                    path = root / (name + "-ring.pid")
                    if path.exists():
                        try:
                            os.kill(int(path.read_text()), 15)
                        except ProcessLookupError:
                            pass


class DirectComputeRatePointTests(unittest.TestCase):
    def test_copy_compaction_classifies_nonobject_json_and_retains_originals(self):
        plan=self.plan(unpack_copy_mode="non-temporal")
        final=self.worker_result(plan)
        total=plan.group_count*plan.nant*plan.payload_bytes
        final["payload_copy"]={"requested_mode":"non-temporal","effective_mode":"non-temporal",
            "nt_bytes":total,"cached_bytes":0,"store_fence_count":1}
        ready={"payload_copy":dict(final["payload_copy"],nt_bytes=0,cached_bytes=0,store_fence_count=0)}
        for target in ("ready","final","storage"):
            for invalid in (None,[]):
                with self.subTest(target=target,invalid=invalid),tempfile.TemporaryDirectory() as directory:
                    root=pathlib.Path(directory); run=root/"measured-01"; qths=run/"qths"; qths.mkdir(parents=True)
                    (run/"manifest.json").write_text(json.dumps({"plan":plan.as_dict()}))
                    malformed_final=json.loads(json.dumps(final))
                    if target=="storage": malformed_final["storage"]=invalid
                    originals={
                        "worker.ready":json.dumps(invalid if target=="ready" else ready),
                        "worker-result.json":json.dumps(invalid if target=="final" else malformed_final),
                        "worker-argv.json":json.dumps(["worker","--copy-mode","non-temporal"]),
                    }
                    for name,raw in originals.items(): (qths/name).write_text(raw)
                    compact=MODULE.compact_suite_run(root,"measured-01",{"TEST_RESULT":"PASS"})
                    self.assertEqual(compact["TEST_RESULT"],"HARNESS_FAIL")
                    self.assertEqual(compact["failure"]["stage"],"ARTIFACT_COMPACTION")
                    artifacts={item["source"]:item for item in compact["payload_copy_artifacts"]}
                    for name,raw in originals.items():
                        artifact=artifacts["qths/"+name]
                        self.assertEqual(artifact["raw_content"],raw)
                        self.assertEqual(artifact["sha256"],hashlib.sha256(raw.encode()).hexdigest())
                    saved=json.loads((root/"runs/measured-01.json").read_text())
                    self.assertEqual(saved["TEST_RESULT"],"HARNESS_FAIL")
                    self.assertEqual(saved["payload_copy_artifacts"],compact["payload_copy_artifacts"])

    def test_copy_compaction_preserves_and_requires_ready_argv_final_chain(self):
        plan=self.plan(unpack_copy_mode="non-temporal")
        value=self.worker_result(plan)
        total=plan.group_count*plan.nant*plan.payload_bytes
        value["payload_copy"]={"requested_mode":"non-temporal","effective_mode":"non-temporal",
            "nt_bytes":total,"cached_bytes":0,"store_fence_count":1}
        for missing in (None,"worker.ready","worker-argv.json","worker-result.json","all-cached","wrong-argv","wrong-ready"):
            with self.subTest(missing=missing),tempfile.TemporaryDirectory() as directory:
                root=pathlib.Path(directory); run=root/"measured-01"; qths=run/"qths"; qths.mkdir(parents=True)
                (run/"manifest.json").write_text(json.dumps({"plan":plan.as_dict()}))
                ready={"payload_copy":dict(value["payload_copy"],nt_bytes=0,cached_bytes=0,store_fence_count=0)}
                for name,content in (("worker.ready",ready),("worker-argv.json",["worker","--copy-mode","non-temporal"]),
                                     ("worker-result.json",value)):
                    if name!=missing: (qths/name).write_text(json.dumps(content))
                if missing=="all-cached":
                    changed=json.loads(json.dumps(value)); changed["payload_copy"].update(nt_bytes=0,cached_bytes=total,store_fence_count=0)
                    (qths/"worker-result.json").write_text(json.dumps(changed))
                if missing=="wrong-argv": (qths/"worker-argv.json").write_text(json.dumps(["worker","--copy-mode","memcpy"]))
                if missing=="wrong-ready":
                    ready["payload_copy"]["effective_mode"]="memcpy"
                    (qths/"worker.ready").write_text(json.dumps(ready))
                compact=MODULE.compact_suite_run(root,"measured-01",{"TEST_RESULT":"PASS"})
                self.assertEqual(compact["TEST_RESULT"],"PASS" if missing is None else "HARNESS_FAIL")
                if missing is None:
                    self.assertEqual(len(compact["payload_copy_artifacts"]),3)

    def test_variable_payload_copy_evidence_allows_cached_edges_and_tiny_no_fence(self):
        for size,nt,cached,fences in ((72,64,8,1),(8,0,8,0)):
            MODULE._validate_payload_copy({"requested_mode":"non-temporal","effective_mode":"non-temporal",
                "nt_bytes":nt,"cached_bytes":cached,"store_fence_count":fences},"non-temporal",size,size)

    def test_copy_mode_default_scope_and_launch(self):
        self.assertEqual(MODULE.RateRequest(1,1).unpack_copy_mode, "memcpy")
        with self.assertRaisesRegex(ValueError, "non-temporal"):
            MODULE.RateRequest(1,1,unpack_copy_mode="non-temporal").validate()
        with self.assertRaises(ValueError):
            MODULE.RateRequest(1,1,unpack_copy_mode="typo").validate()
        plan=self.plan(unpack_copy_mode="non-temporal")
        MODULE.RateRequest(1,1,pipeline_stage="unpack",compute_consumer="dbnull",
            unpack_payload_storage="direct-compute-ring",unpack_copy_mode="non-temporal").validate()
        bundle=MODULE.build_qths_bundle(plan,"/tmp/nt",source_root=str(SCRIPT.parents[1]))
        argv=json.loads(bundle["worker-argv.json"])
        self.assertEqual(argv[argv.index("--copy-mode")+1],"non-temporal")
        self.assertEqual(plan.as_dict()["unpack_copy_mode"],"non-temporal")

    def test_copy_result_requires_typed_closed_bytes_and_matching_mode(self):
        plan=self.plan(unpack_copy_mode="non-temporal")
        value=self.worker_result(plan)
        total=plan.group_count*plan.nant*plan.payload_bytes
        good={"requested_mode":"non-temporal","effective_mode":"non-temporal",
              "nt_bytes":total,"cached_bytes":0,"store_fence_count":3}
        value["payload_copy"]=good
        statistics=self.parse(plan,json.dumps(value))
        MODULE._validate_statistics(statistics,plan,"")
        self.assertEqual(statistics["unpack"]["payload_copy"],good)
        for field,wrong in (("requested_mode","memcpy"),("effective_mode","memcpy"),
                            ("nt_bytes",True),("cached_bytes",-1),("store_fence_count",0),
                            ("nt_bytes",total-1),("nt_bytes",1.0),("store_fence_count",total)):
            bad=dict(value,payload_copy=dict(good,**{field:wrong}))
            with self.subTest(field=field,wrong=wrong),self.assertRaises(MODULE.StageError):
                MODULE._validate_statistics(self.parse(plan,json.dumps(bad)),plan,"")
        del value["payload_copy"]
        with self.assertRaises(MODULE.StageError):
            MODULE._validate_statistics(self.parse(plan,json.dumps(value)),plan,"")
        # Historical default results remain replayable with unavailable telemetry.
        legacy=self.parse(self.plan(),json.dumps(self.worker_result(self.plan())))
        self.assertIsNone(legacy["unpack"]["payload_copy"])

    def test_copy_ready_rejects_missing_stale_and_nonzero_initial_evidence(self):
        plan=self.plan(unpack_copy_mode="non-temporal")
        bundle=MODULE.build_qths_bundle(plan,"/tmp/nt-ready",source_root=str(SCRIPT.parents[1]))
        with tempfile.TemporaryDirectory() as directory:
            root=pathlib.Path(directory)
            validator=root/"validate.py"; validator.write_text(bundle["validate_worker_ready.py"])
            path=root/"ready.json"
            ready={"schema_version":1,"pid":123,"config_id":plan.config_id,"geometry_id":plan.geometry_id,
                "window_bytes":0,"window_groups":2048,"payload_storage":"direct-compute-ring",
                "storage":{"private_payload_bytes":0},"payload_copy":{
                "requested_mode":"non-temporal","effective_mode":"non-temporal","nt_bytes":0,
                "cached_bytes":0,"store_fence_count":0}}
            argv=[sys.executable,str(validator),str(path),plan.config_id,plan.geometry_id,
                  "0","direct-compute-ring","2048","non-temporal"]
            for mutation in (None,"absent","effective_mode","nt_bytes"):
                value=json.loads(json.dumps(ready))
                if mutation=="absent": del value["payload_copy"]
                elif mutation=="effective_mode": value["payload_copy"][mutation]="memcpy"
                elif mutation=="nt_bytes": value["payload_copy"][mutation]=True
                path.write_text(json.dumps(value))
                result=subprocess.run(argv,capture_output=True,text=True)
                self.assertEqual(result.returncode==0,mutation is None,result.stderr)

    def plan(self, **changes):
        return dataclasses.replace(
            make_plan(compute_consumer="dbnull", pipeline_stage="unpack",
                      compute_ring_blocks=48),
            unpack_payload_storage="direct-compute-ring", **changes,
        )

    def worker_result(self, plan):
        packets = plan.group_count * plan.nant
        blocks = math.ceil(plan.group_count / (plan.records_per_block // plan.nant))
        return {
            "schema_version": 1, "pid": 123,
            "config_id": plan.config_id, "geometry_id": plan.geometry_id,
            "input_key": int(plan.raw_key, 16),
            "output_key": int(plan.compute_key, 16),
            "payload_storage": "direct-compute-ring", "ok": True,
            "expected_groups": plan.group_count,
            "emitted_bytes": packets * plan.payload_bytes,
            "input_eod": True, "eod": True,
            "station_ids": plan.source["observation"]["station_ids"],
            "station_accepted_packets": [plan.group_count] * plan.nant,
            "station_highest_ordinals": [plan.group_count - 1] * plan.nant,
            "timing_diagnostics": {"enabled": False},
            "storage": {
                "payload_storage": "direct-compute-ring",
                "private_payload_bytes": 0,
                "payload_copy_bytes": packets * plan.payload_bytes,
                "direct_reserved_blocks": blocks, "direct_published_blocks": blocks,
                "direct_active_reservations": 0,
                "direct_adapter_active_reservations": 0,
                "direct_reservations_high_watermark": 2,
                "direct_ownership_uncertain": False,
                "fail_stop_owner_cleanup_required": False,
                "received_records": packets, "accepted_packets": packets,
                "duplicate_packets": 0, "late_packets": 0,
                "missing_station_packets": 0, "expected_station_packets": packets,
                "emitted_blocks": blocks, "emitted_bytes": packets * plan.payload_bytes,
                "raw_block_service_samples": blocks, "raw_block_service_ns_total": 10 * blocks,
                "raw_block_service_ns_p50": 10, "raw_block_service_ns_p95": 12,
            },
        }

    def parse(self, plan, value):
        received = plan.group_count * plan.nant
        return MODULE.parse_qths_statistics(
            f"Receive summary: accepted={received}, wrong_length=0, published={received}, "
            "blocks=10, partial_blocks=1, cq_tail_records=0",
            "direct close has no legacy summary\n",
            {"consumer": "dada_dbnull", "exit_code": 0,
             "zero_copy": True, "single_transfer": True},
            expect_pipeline_worker=False, unpack_payload_storage=plan.unpack_payload_storage,
            worker_result_text=value,
        )

    def test_selector_defaults_and_scope(self):
        self.assertEqual(MODULE.RateRequest(1, 1).unpack_payload_storage, "window-copy")
        self.assertEqual(make_plan().unpack_payload_storage, "window-copy")
        MODULE.RateRequest(1, 1, pipeline_stage="unpack", compute_consumer="dbnull",
                           unpack_payload_storage="direct-compute-ring").validate()
        for stage, consumer in (("full", "dbnull"), ("gpu", "dbnull"),
                                ("receive", "dbnull"), ("unpack", "dbdisk")):
            with self.subTest(stage=stage, consumer=consumer), self.assertRaises(ValueError):
                MODULE.RateRequest(1, 1, pipeline_stage=stage, compute_consumer=consumer,
                                   unpack_payload_storage="direct-compute-ring").validate()
        with self.assertRaises(ValueError):
            MODULE.RateRequest(1, 1, unpack_payload_storage="typo").validate()

    def test_cli_preserves_explicit_direct_and_zero_warmup(self):
        with mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
            code = MODULE.main([
                "--aggregate-gbps", "30.2505", "--duration-seconds", "60",
                "--receiver-host", "qths2", "--pipeline-stage", "unpack",
                "--compute-consumer", "dbnull", "--unpack-payload-storage", "direct-compute-ring",
                "--unpack-copy-mode", "non-temporal",
                "--warmup-runs", "0", "--measured-runs", "3", "--dry-run",
            ])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(stdout.getvalue())["unpack_payload_storage"], "direct-compute-ring")
        self.assertEqual(json.loads(stdout.getvalue())["unpack_copy_mode"], "non-temporal")

    def test_compile_direct48_preserves_a469_window33_horizon416(self):
        request = MODULE.RateRequest(30.2505, 60.0, pipeline_stage="unpack",
                                     compute_consumer="dbnull", unpack_start_delay_seconds=1,
                                     unpack_payload_storage="direct-compute-ring")
        base = self.plan()
        resolved = dict(base.resolved_plan)
        source = json.loads(PRODUCTION_MULTI_STATION_CONFIG.read_text())
        resolved["source_json"] = json.dumps(source)
        groups = MODULE._fixed_packets_per_second(30.2505, 469, 4128) * 60
        compiled = dataclasses.replace(base, resolved_plan=resolved,
                                       records_per_block=469 * 26, group_count=groups)
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            with mock.patch.object(MODULE, "_run_observation_compiler"), \
                    mock.patch.object(MODULE.RatePlan, "from_artifact_directory", return_value=compiled):
                plan = MODULE.compile_rate_plan(request, PRODUCTION_MULTI_STATION_CONFIG,
                                                pathlib.Path("/tmp/compiler"), root,
                                                compiler_executor=object())
            for name in ("observation.bootstrap.json", "observation.json"):
                observation = json.loads((root / name).read_text())
                self.assertEqual(observation["blocks"]["compute_ring_blocks"], 48)
            self.assertEqual(observation["blocks"]["window_blocks"], 33)
            self.assertEqual(observation["blocks"]["raw_ring_blocks"], 16)
            self.assertEqual(observation["processing"]["modules"], [])
        self.assertEqual(plan.reorder_horizon_groups, 416)
        self.assertEqual(plan.unpack_payload_storage, "direct-compute-ring")
        self.assertEqual(plan.preparation_groups * 60, plan.group_count)

    def test_ready_requires_direct_mode_private_zero_and_logical_window(self):
        plan = self.plan()
        bundle = MODULE.build_qths_bundle(plan, "/tmp/direct-ready", source_root=str(SCRIPT.parents[1]))
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            validator = root / "validate.py"
            validator.write_text(bundle["validate_worker_ready.py"])
            ready_path = root / "ready.json"
            ready = {"schema_version": 1, "pid": 123, "config_id": plan.config_id,
                     "geometry_id": plan.geometry_id, "window_bytes": 0,
                     "payload_storage": "direct-compute-ring", "window_groups": 2048,
                     "storage": {"private_payload_bytes": 0}}
            argv = [sys.executable, str(validator), str(ready_path), plan.config_id,
                    plan.geometry_id, "0", "direct-compute-ring", "2048"]
            for field, wrong in ((None, None), ("payload_storage", "window-copy"),
                                 ("window_bytes", plan.window_bytes), ("window_groups", 48)):
                value = dict(ready)
                if field:
                    value[field] = wrong
                ready_path.write_text(json.dumps(value))
                result = subprocess.run(argv, capture_output=True, text=True, check=False)
                self.assertEqual(result.returncode == 0, field is None, result.stderr)
        self.assertIn(f"{plan.geometry_id} 0 direct-compute-ring 2048", bundle["start.sh"])

    def test_executed_worker_argv_equals_ledger(self):
        plan = self.plan(worker_cpu_list="14,15,16,17,18,19", numa_node=1,
                         unpack_start_delay_seconds=1, packets_per_second=42,
                         unpack_missing_per_second=True, unpack_timing_diagnostics=True)
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            bundle = MODULE.build_qths_bundle(plan, str(root), source_root=str(SCRIPT.parents[1]))
            (root / "supervise.py").write_text(
                "import json,pathlib,sys\n"
                "pathlib.Path(sys.argv[1]).with_name('actual.json').write_text(json.dumps(sys.argv[2:]))\n")
            launch = next(line for line in bundle["start.sh"].splitlines()
                          if '"$run_dir/worker.exit"' in line)
            result = subprocess.run(["bash", "-c", f'run_dir={root}\nproject=/home/user/wy/rdma_dada/build-linux\n{launch}\nwait\n'],
                                    text=True, capture_output=True, check=False)
            self.assertEqual(result.returncode, 0, result.stderr)
            actual = json.loads((root / "actual.json").read_text())
        self.assertEqual(actual, json.loads(bundle["worker-argv.json"]))
        self.assertIn("--payload-storage", actual)
        self.assertEqual(actual[actual.index("--payload-storage") + 1], "direct-compute-ring")
        self.assertEqual(actual[actual.index("--result-json") + 1], f"{root}/worker-result.json")

    def test_direct_success_has_real_metrics_and_no_legacy_zeros(self):
        plan = self.plan(unpack_start_delay_seconds=1, preparation_groups=100)
        value = self.worker_result(plan)
        statistics = self.parse(plan, json.dumps(value))
        MODULE._validate_statistics(statistics, plan, "")
        MODULE._annotate_unpack_performance(statistics["unpack"], plan)
        self.assertEqual(statistics["unpack"]["payload_copy_bytes"],
                         plan.group_count * plan.nant * plan.payload_bytes)
        for name in ("bad_header", "incomplete_groups", "fully_missing_groups", "writer_queue_capacity"):
            self.assertNotIn(name, statistics["unpack"])
        self.assertIsNone(statistics["unpack"]["performance"]["writer_queue_high_watermark_ratio"])
        self.assertEqual(statistics["unpack"]["worker_result"], value)

    def test_missing_invalid_direct_result_fails_closed(self):
        plan = self.plan()
        for text in (None, "", "{invalid", "[]", "{}"):
            with self.subTest(text=text), self.assertRaises(MODULE.StageError):
                self.parse(plan, text)

    def test_direct_closure_rejects_deficits_identity_eod_and_ownership(self):
        plan = self.plan()
        mutations = [
            ("storage", "payload_copy_bytes", plan.group_count * plan.nant * plan.record_bytes),
            ("storage", "accepted_packets", 1), ("storage", "received_records", 1),
            ("storage", "expected_station_packets", 1), ("storage", "private_payload_bytes", 1),
            ("storage", "direct_reserved_blocks", 1), ("storage", "direct_published_blocks", 1),
            ("storage", "emitted_blocks", 1), ("storage", "emitted_bytes", 1),
            ("storage", "direct_active_reservations", 1),
            ("storage", "direct_adapter_active_reservations", 1),
            ("storage", "direct_ownership_uncertain", True),
            ("storage", "fail_stop_owner_cleanup_required", True),
            ("storage", "duplicate_packets", 1), ("storage", "late_packets", 1),
            ("storage", "missing_station_packets", 1),
            (None, "config_id", "wrong"), (None, "geometry_id", "wrong"),
            (None, "input_key", 1), (None, "output_key", 1),
            (None, "expected_groups", 1), (None, "emitted_bytes", 1),
            (None, "station_ids", [102, 101]), (None, "station_accepted_packets", [1, 1]),
            (None, "station_highest_ordinals", [0, 0]),
            (None, "input_eod", False), (None, "eod", False), (None, "ok", False),
        ]
        for section, name, wrong in mutations:
            with self.subTest(section=section, field=name), self.assertRaises(MODULE.StageError):
                value = self.worker_result(plan)
                (value[section] if section else value)[name] = wrong
                statistics = self.parse(plan, json.dumps(value))
                MODULE._validate_statistics(statistics, plan, "")

    def test_compaction_preserves_original_result_on_success_and_first_failure(self):
        for outcome in ("PASS", "PRODUCT_FAIL"):
            with self.subTest(outcome=outcome), tempfile.TemporaryDirectory() as directory:
                suite = pathlib.Path(directory)
                run = suite / "measured-01"
                cleanup = run / "qths-cleanup"
                cleanup.mkdir(parents=True)
                original = '{"ok":false,"storage":{"direct_active_reservations":3}}\n'
                (cleanup / "worker-result.json").write_text(original)
                (run / "qths").mkdir()
                earlier = '{ "ok": false, "storage": {} }\n\n'
                (run / "qths/worker-result.json").write_text(earlier)
                result = {"TEST_RESULT": outcome, "cleanup": {"CLEANUP_RESULT": "PASS"}}
                if outcome != "PASS":
                    result["failure"] = {"stage": "COLLECTING", "argv": ["finish.sh"],
                                         "exit_code": 1, "stderr": "first failure"}
                compact = MODULE.compact_suite_run(suite, "measured-01", result)
                artifact = compact["worker_result_artifacts"][1]
                self.assertEqual(artifact["raw_content"], original)
                self.assertEqual(artifact["encoding"], "utf-8")
                self.assertEqual(artifact["sha256"], hashlib.sha256(original.encode()).hexdigest())
                saved = json.loads((suite / "runs/measured-01.json").read_text())
                self.assertEqual(saved["worker_result_artifacts"], compact["worker_result_artifacts"])
                for item, expected in zip(saved["worker_result_artifacts"], (earlier, original)):
                    self.assertEqual(item["raw_content"].encode("utf-8"), expected.encode("utf-8"))
                    self.assertEqual(hashlib.sha256(item["raw_content"].encode("utf-8")).hexdigest(),
                                     item["sha256"])
                self.assertEqual({path.name for path in (suite / "runs").iterdir()},
                                 {"measured-01.json", "measured-01.evidence.log"})
                self.assertEqual(compact["TEST_RESULT"], outcome)
                self.assertIn(original.strip(), (suite / "runs/measured-01.evidence.log").read_text())
                self.assertFalse(run.exists())
                if outcome != "PASS":
                    self.assertEqual(compact["failure"]["stderr"], "first failure")

    def test_collection_cleanup_and_compaction_preserve_direct_result(self):
        plan = self.plan()
        test_case = self

        class ArtifactTransport(RecordingTransport):
            result_text = None
            post_cleanup_text = None
            pre_cleanup_text = None
            cleanup_ran = False

            def run(self, argv, stage, check=True):
                if stage == "CLEANUP" and any(item.endswith("/cleanup.sh") for item in argv):
                    self.cleanup_ran = True
                    self.result_text = self.post_cleanup_text
                if argv[0] == "scp":
                    name = pathlib.PurePosixPath(argv[-2]).name
                    result_text = (self.pre_cleanup_text if stage == "CLEANUP" and not self.cleanup_ran
                                   else self.result_text)
                    if name == "worker-result.json" and result_text is None:
                        self.calls.append(("run", stage, list(argv)))
                        if check:
                            raise MODULE.StageError(stage, argv, 1, "", "worker result missing")
                        return MODULE.subprocess.CompletedProcess(argv, 1, "", "worker result missing")
                    if name == "worker-result.json":
                        text = result_text
                    elif name == "worker.log":
                        text = "direct lifecycle close\n"
                    elif name == "receiver.log":
                        packets = plan.group_count * plan.nant
                        text = (f"Receive summary: accepted={packets}, wrong_length=0, published={packets}, "
                                "blocks=10, partial_blocks=1, cq_tail_records=0\n")
                    elif name == "compute-summary.json":
                        text = json.dumps({"consumer": "dada_dbnull", "exit_code": 0,
                                           "zero_copy": True, "single_transfer": True})
                    elif name == "worker.process.json":
                        text = json.dumps({"elapsed_ns": 10, "user_cpu_ns": 2,
                                           "system_cpu_ns": 1, "cpu_time_ns": 3,
                                           "returncode": 0, "pid": 123})
                    elif name == "direct-ring-cleanup.json":
                        text = json.dumps({"schema_version": 1, "state": "CONFIRMED",
                                           "removed_keys": [plan.raw_key, plan.compute_key], "errors": []})
                    else:
                        text = "{}"
                    pathlib.Path(argv[-1]).write_text(text)
                return super().run(argv, stage, check)

        initial = json.dumps(self.worker_result(plan)) + "\n"
        final = initial + "\n"
        for payload, post in ((initial, final), ("{broken\n", final), (None, final), (None, None)):
            with self.subTest(payload=payload is not None), tempfile.TemporaryDirectory() as directory:
                root = pathlib.Path(directory)
                transport = ArtifactTransport()
                transport.result_text = payload
                transport.post_cleanup_text = post
                transport.pre_cleanup_text = payload + " \n" if payload is not None else None
                live = MODULE.SshBackend(transport=transport, project_root=root,
                                         known_hosts=root / "known-hosts")
                live.remote_run_dir = "/tmp/direct-collection-fixture"
                live._pipeline_stage = "unpack"
                live._compute_consumer = "dbnull"
                live._unpack_payload_storage = "direct-compute-ring"

                class Backend(FakeBackend):
                    def collect(self, selected, run_dir):
                        return live.collect(selected, run_dir)

                    def cleanup(self, resources, run_dir):
                        return live.cleanup(resources, run_dir)

                with mock.patch.object(MODULE, "nic_counter_evidence", return_value={}):
                    result = MODULE.RatePointController(Backend(), root, "measured-01").run(plan)
                valid = payload is not None and payload.startswith('{"schema_version"')
                test_case.assertEqual(result["TEST_RESULT"], "PASS" if valid else "HARNESS_FAIL")
                test_case.assertEqual(result["cleanup"]["CLEANUP_RESULT"], "PASS")
                failure = result.get("failure")
                compact = MODULE.compact_suite_run(root, "measured-01", result)
                test_case.assertEqual(compact.get("failure"), failure)
                if payload is not None:
                    originals = compact["worker_result_artifacts"]
                    test_case.assertEqual({item["source"] for item in originals},
                                          {"qths/worker-result.json", "qths-cleanup/worker-result.json",
                                           "qths-cleanup/worker-result-post-cleanup.json"})
                    for item in originals:
                        expected = (post if "post-cleanup" in item["source"] else
                                    transport.pre_cleanup_text if item["source"].startswith("qths-cleanup/")
                                    else payload)
                        test_case.assertEqual(item["raw_content"], expected)
                        test_case.assertEqual(hashlib.sha256(item["raw_content"].encode()).hexdigest(),
                                              hashlib.sha256(expected.encode()).hexdigest())
                    test_case.assertIn("direct_ring_artifacts", compact)
                elif post is not None:
                    artifact, = compact["worker_result_artifacts"]
                    test_case.assertEqual(artifact["source"], "qths-cleanup/worker-result-post-cleanup.json")
                    test_case.assertEqual(artifact["raw_content"], post)
                    test_case.assertEqual(artifact["sha256"], hashlib.sha256(post.encode()).hexdigest())
                    test_case.assertIn("worker result missing", compact["failure"]["stderr"])
                    test_case.assertIsNone(compact["cleanup"]["retained_remote_run_dir"])
                else:
                    test_case.assertIn("worker result missing", compact["failure"]["stderr"])
                    test_case.assertNotIn("worker_result_artifacts", compact)
                    test_case.assertEqual(compact["cleanup"]["retained_remote_run_dir"],
                                          live.remote_run_dir)
                    test_case.assertFalse(any("rm" in call[2] and "-rf" in call[2]
                                              and live.receiver_host in call[2]
                                              for call in transport.calls))


class DirectRingOwnershipTests(unittest.TestCase):
    @contextmanager
    def owner_fixture(self, *, exit_code=0, delay=0, incomplete=False):
        from scripts.multiserver.pipeline_runtime import LinuxPlatform, ring_footprint
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            allocator = root / "fake-dada-db"
            allocator.write_text(f"#!{sys.executable}\nimport time\ntime.sleep({delay})\nraise SystemExit({exit_code})\n")
            allocator.chmod(0o755)
            bundle = MODULE.build_qths_bundle(
                DirectComputeRatePointTests().plan(), str(root), dada_db_path=str(allocator),
                source_root=str(SCRIPT.parents[1]),
            )
            (root / "supervise.py").write_text(bundle["supervise.py"])
            namespace = {"__name__": "direct_owner_test"}
            exec(compile(bundle["direct_ring_owner.py"], "direct_ring_owner.py", "exec"), namespace)
            config = json.loads(bundle["direct-ring-config.json"])
            (root / "direct-ring-config.json").write_text(bundle["direct-ring-config.json"])
            ipc = dict(max_readers=8, header_buffers=8, exclusive_create=True)
            rows, made, removals = {}, set(), []
            platform = LinuxPlatform({})

            def objects():
                for role, ring in config["rings"].items():
                    record_path = root / f"{role}-ring.process.json"
                    if role in made or not record_path.exists():
                        continue
                    record = json.loads(record_path.read_text())
                    if record["state"] != "EXITED" or record["returncode"] != 0:
                        continue
                    made.add(role)
                    family = ring_footprint(ring, ipc)
                    partial = incomplete is True or incomplete == role
                    for index, item in enumerate(family[:-1] if partial else family):
                        row = dict(key=item["key"], uid=os.getuid(), cuid=os.getuid(), ctime=123,
                                   perms=0o2666 if item["kind"] == "shm" else 0o666)
                        if item["kind"] == "shm":
                            row.update(shmid=1000 + len(rows), size=item["size"],
                                       cpid=record["pid"], nattch=0)
                        else:
                            row.update(semid=1000 + len(rows), nsems=item["nsems"])
                        rows[(item["kind"], item["key"])] = row
                return copy.deepcopy(rows)

            def remove(kind, identifier, command, *args):
                self.assertEqual(command, 0)
                matches = [key for key, row in rows.items()
                           if key[0] == kind and row[kind + "id"] == identifier]
                self.assertEqual(len(matches), 1)
                removals.append((kind, identifier))
                del rows[matches[0]]
                return 0

            with mock.patch.object(platform, "_objects", side_effect=objects), \
                    mock.patch.object(platform.libc, "shmctl", side_effect=lambda *a: remove("shm", *a)), \
                    mock.patch.object(platform.libc, "semctl", side_effect=lambda *a: remove("sem", *a)):
                yield root, bundle, namespace, config, platform, ipc, rows, removals

    def test_delayed_failed_allocator_never_gets_token_or_deletes_foreign(self):
        with self.owner_fixture(exit_code=19, delay=1.1) as fixture:
            root, bundle, helper, config, platform, ipc, rows, removals = fixture
            prepared = helper["prepare"](root, config, platform, ipc)
            self.assertEqual(prepared["state"], "UNKNOWN")
            self.assertTrue((root / "raw-ring.attempted").exists())
            self.assertFalse((root / "raw-ring.objects.json").exists())
            record = json.loads((root / "raw-ring.process.json").read_text())
            self.assertEqual(record["returncode"], 19)
            self.assertEqual(record["state"], "EXITED")
            self.assertGreaterEqual(record["elapsed_ns"], 1_100_000_000)
            cleaned = helper["cleanup"](root, config, platform)
            self.assertEqual(cleaned["state"], "UNKNOWN")
            self.assertEqual(removals, [])
            self.assertNotIn(" -d ", bundle["cleanup.sh"])
            for command in config["commands"].values():
                self.assertNotIn("-w", command)
                self.assertIn("-p", command)
                self.assertIn("-l", command)

    def test_incomplete_capture_stays_unknown_and_removes_nothing(self):
        for partial in (True, "compute"):
            with self.subTest(partial=partial), self.owner_fixture(incomplete=partial) as fixture:
                root, bundle, helper, config, platform, ipc, rows, removals = fixture
                self.assertEqual(helper["prepare"](root, config, platform, ipc)["state"], "UNKNOWN")
                self.assertEqual((root / "raw-ring.objects.json").exists(), partial == "compute")
                self.assertFalse((root / "compute-ring.objects.json").exists())
                cleaned = helper["cleanup"](root, config, platform)
                self.assertEqual(cleaned["state"], "UNKNOWN")
                if partial is True:
                    self.assertEqual(removals, [])
                else:
                    self.assertEqual(cleaned["removed_keys"], ["00d2"])
                    protected = {(kind, row[kind + "id"]) for (kind, _), row in rows.items()}
                    self.assertFalse(protected.intersection(removals))

    def test_success_keeps_creator_token_and_cleans_only_captured_ids(self):
        with self.owner_fixture() as fixture:
            root, bundle, helper, config, platform, ipc, rows, removals = fixture
            prepared = helper["prepare"](root, config, platform, ipc)
            self.assertEqual(prepared["state"], "CONFIRMED")
            originals = {}
            for role in ("raw", "compute"):
                path = root / f"{role}-ring.objects.json"
                originals[role] = path.read_bytes()
                token = json.loads(originals[role])
                process = json.loads((root / f"{role}-ring.process.json").read_text())
                self.assertEqual(token["identity"]["pid"], process["pid"])
                self.assertEqual(process["returncode"], 0)
                self.assertNotIn("-w", process["argv"])
            ids = {(kind, row[kind + "id"]) for (kind, _), row in rows.items()}
            cleaned = helper["cleanup"](root, config, platform)
            self.assertEqual(cleaned["state"], "CONFIRMED")
            self.assertEqual(set(cleaned["removed_keys"]), {"00d2", "00d4"})
            self.assertEqual(set(removals), ids)
            self.assertEqual(rows, {})
            for role, original in originals.items():
                self.assertEqual((root / f"{role}-ring.objects.json").read_bytes(), original)
            self.assertEqual(helper["cleanup"](root, config, platform)["state"], "CONFIRMED")
            suite = root / "compact"
            snapshot = suite / "measured-01/qths-cleanup"
            snapshot.mkdir(parents=True)
            for role, original in originals.items():
                (snapshot / f"{role}-ring.objects.json").write_bytes(original)
            (snapshot / "direct-ring-cleanup.json").write_bytes((root / "direct-ring-cleanup.json").read_bytes())
            compact = MODULE.compact_suite_run(suite, "measured-01", {"TEST_RESULT": "PASS"})
            preserved = {item["source"]: item for item in compact["direct_ring_artifacts"]}
            for role, original in originals.items():
                item = preserved[f"qths-cleanup/{role}-ring.objects.json"]
                self.assertEqual(item["raw_content"].encode(), original)
                self.assertEqual(item["sha256"], hashlib.sha256(original).hexdigest())

    def test_changed_fingerprint_refuses_that_ring(self):
        with self.owner_fixture() as fixture:
            root, bundle, helper, config, platform, ipc, rows, removals = fixture
            self.assertEqual(helper["prepare"](root, config, platform, ipc)["state"], "CONFIRMED")
            self.assertEqual(helper["cleanup"](root, config, platform, stop_status=1)["state"], "UNKNOWN")
            self.assertEqual(removals, [])
            token = json.loads((root / "compute-ring.objects.json").read_text())
            protected_ids = {(item["kind"], item["metadata"][item["kind"] + "id"])
                             for item in token["objects"]}
            first = token["objects"][0]
            rows[(first["kind"], first["metadata"]["key"])]["ctime"] += 1
            self.assertEqual(helper["cleanup"](root, config, platform)["state"], "UNKNOWN")
            self.assertFalse(protected_ids.intersection(removals))

    def test_cli_uses_explicit_source_root_and_probe_before_allocation(self):
        from scripts.multiserver import pipeline_runtime
        for changed in (False, True):
            with self.subTest(invalid_abi=changed), self.owner_fixture() as fixture:
                root, bundle, helper, config, platform, ipc, rows, removals = fixture
                layout = dict(readers=8, transfers=8, key_bytes=4,
                              sync_bytes=pipeline_runtime._sync_bytes(ipc) + (8 if changed else 0))
                probe = root / "fake-layout-probe"
                probe.write_text(f"#!{sys.executable}\nprint({json.dumps(layout)!r})\n")
                probe.chmod(0o755)
                config["probe"] = str(probe)
                (root / "direct-ring-config.json").write_text(json.dumps(config))
                with mock.patch.object(pipeline_runtime, "LinuxPlatform", return_value=platform), \
                        mock.patch.object(sys, "platform", "linux"), \
                        mock.patch("sys.stdout", new_callable=io.StringIO):
                    code = helper["main"](["prepare", str(root)])
                self.assertEqual(code, 1 if changed else 0)
                if changed:
                    self.assertFalse((root / "raw-ring.attempted").exists())
                    self.assertEqual(removals, [])
                else:
                    native = json.loads((root / "ipc-layout.json").read_text())
                    self.assertEqual(native["layout"], layout)
                    self.assertEqual(native["probe_sha256"], hashlib.sha256(probe.read_bytes()).hexdigest())
                    self.assertEqual(helper["cleanup"](root, config, platform)["state"], "CONFIRMED")


class DirectStopGateTests(unittest.TestCase):
    @contextmanager
    def fixture(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            binary = root / "bin"
            binary.mkdir()
            bundle = MODULE.build_qths_bundle(
                DirectComputeRatePointTests().plan(), str(root), qths_binary_dir=str(binary),
                dbnull_path=str(binary / "dada_dbnull"), source_root=str(SCRIPT.parents[1]),
            )
            config = json.loads(bundle["direct-ring-config.json"])
            for name in ("supervise.py", "cleanup.sh"):
                (root / name).write_text(bundle[name])
            journal = {"tokens": {}}
            for role, ring in config["rings"].items():
                token_path = root / f"{role}-ring.objects.json"
                token_path.write_text(json.dumps({"ring": ring, "identity": {"pid": 42}, "objects": []}))
                (root / f"{role}-ring.attempted").touch()
                journal["tokens"][role] = {"pid": 42, "sha256": hashlib.sha256(token_path.read_bytes()).hexdigest()}
            (root / "direct-ring-prepare.json").write_text(json.dumps(journal))
            helper = {"__name__": "stop_gate_test"}
            exec(compile(bundle["direct_ring_owner.py"], "direct_ring_owner.py", "exec"), helper)
            yield root, binary, bundle, config, helper

    def test_generated_cleanup_requires_child_exit_after_wrapper_disappears(self):
        for transition in ("already_gone", "forced_kill", "normal_exit"):
            with self.subTest(transition=transition), self.fixture() as fixture:
                root, binary, bundle, config, helper = fixture
                # These are executable fake product children; the unchanged
                # versioned supervisor writes their real wait4 lifecycle.
                (binary / "vdif_unpack_worker").write_text(
                    f"#!{sys.executable}\nimport pathlib,signal,time\n"
                    + ("signal.signal(signal.SIGTERM,signal.SIG_IGN)\n" if transition != "normal_exit" else "")
                    + f"pathlib.Path({str(root / 'child.ready')!r}).touch()\ntime.sleep(30)\n")
                for name in ("rdma2dada", "dada_dbnull"):
                    (binary / name).write_text(f"#!{sys.executable}\nraise SystemExit(0)\n")
                for path in binary.iterdir():
                    path.chmod(0o755)
                receiver = [str(binary / "rdma2dada"), "--plan", str(root / "resolved_observation.json"),
                            "--poll-batch", "32", "--recv-wr-num", "1024"]
                commands = {"worker": json.loads(bundle["worker-argv.json"]), "receiver": receiver,
                            "reader": [str(binary / "dada_dbnull"), "-k", "00d4", "-s", "-z", "-q"]}
                self.assertEqual(config["process_commands"], commands)
                config["process_commands"] = commands
                (root / "direct-ring-config.json").write_text(json.dumps(config))
                (root / "pipeline-start.attempted").touch()
                owner_path = SCRIPT.with_name("task8c_direct_ring_owner.py")
                # Replace only the IPC boundary. The generated shell invokes
                # the real ownership adapter; no libc IPC operation is possible.
                (root / "direct_ring_owner.py").write_text(
                    "import importlib.util,json,pathlib,sys\n"
                    f"spec=importlib.util.spec_from_file_location('owner',{str(owner_path)!r})\n"
                    "owner=importlib.util.module_from_spec(spec);spec.loader.exec_module(owner)\n"
                    "root=pathlib.Path(sys.argv[2])\n"
                    "class Platform:\n"
                    " def remove_ring(self,token):\n"
                    "  with (root/'removed').open('a') as out: out.write(token['ring']['key']+'\\n')\n"
                    "  return True\n"
                    "result=owner.cleanup(root,json.loads((root/'direct-ring-config.json').read_text()),Platform(),int(sys.argv[3]))\n"
                    "raise SystemExit(0 if result['state']=='CONFIRMED' else 1)\n")
                processes, logs, child_pid = {}, [], None
                try:
                    for role in ("receiver", "reader", "worker"):
                        log = (root / f"{role}.log").open("w")
                        logs.append(log)
                        process = subprocess.Popen([sys.executable, str(root / "supervise.py"),
                                                    str(root / f"{role}.exit"), *commands[role]],
                                                   stdout=log, stderr=subprocess.STDOUT)
                        processes[role] = process
                        (root / f"{role}.pid").write_text(str(process.pid))
                    for role in ("receiver", "reader"):
                        self.assertEqual(processes[role].wait(timeout=5), 0)
                    deadline = time.monotonic() + 5
                    while not (root / "child.ready").exists() or not (root / "worker.process.json").exists():
                        self.assertLess(time.monotonic(), deadline)
                        time.sleep(0.01)
                    child_pid = int((root / "worker.child.pid").read_text())
                    worker = processes["worker"]
                    reaper = threading.Thread(target=worker.wait)
                    reaper.start()
                    if transition == "already_gone":
                        worker.kill()
                        reaper.join(timeout=5)
                        self.assertFalse(reaper.is_alive())
                    environment = dict(os.environ, TASK8C_WAIT_ATTEMPTS="2" if transition != "normal_exit" else "100",
                                       TASK8C_WAIT_SLEEP="0.02")
                    completed = subprocess.run(["bash", str(root / "cleanup.sh")], env=environment,
                                               text=True, capture_output=True, timeout=10, check=False)
                    reaper.join(timeout=5)
                    self.assertFalse(reaper.is_alive())
                    final = json.loads((root / "direct-ring-cleanup.json").read_text())
                    proof = json.loads((root / "direct-stop-proof.json").read_text())
                    self.assertEqual(final["stop_proof_sha256"],
                                     hashlib.sha256((root / "direct-stop-proof.json").read_bytes()).hexdigest())
                    if transition == "normal_exit":
                        self.assertEqual(completed.returncode, 0, completed.stderr)
                        self.assertEqual(final["state"], "CONFIRMED")
                        self.assertTrue((root / "removed").exists())
                        self.assertEqual(json.loads((root / "worker.process.json").read_text())["state"], "EXITED")
                    else:
                        self.assertIsNotNone(worker.poll())  # wrapper gone
                        os.kill(child_pid, 0)  # real fake child still alive, not attached to IPC
                        self.assertEqual(json.loads((root / "worker.process.json").read_text())["state"], "RUNNING")
                        self.assertNotEqual(completed.returncode, 0)
                        self.assertEqual(final["state"], "UNKNOWN")
                        self.assertFalse((root / "removed").exists())
                        self.assertEqual(worker.returncode, -9)
                        self.assertEqual(proof["supervisor_stop_status"], 1 if transition == "forced_kill" else 0)
                finally:
                    if child_pid is not None and (processes["worker"].poll() is None or
                            json.loads((root / "worker.process.json").read_text())["state"] != "EXITED"):
                        try:
                            os.kill(child_pid, 9)
                        except ProcessLookupError:
                            pass
                    for process in processes.values():
                        if process.poll() is None:
                            process.kill()
                        process.wait(timeout=5)
                    for log in logs:
                        log.close()

    def test_missing_or_mismatched_final_lifecycle_never_authorizes_removal(self):
        for changed in ("missing", "state", "pid", "supervisor_pid", "role", "argv", "exit"):
            with self.subTest(changed=changed), self.fixture() as fixture:
                root, binary, bundle, config, helper = fixture
                config["process_commands"] = {role: [role, "fixed-argv"] for role in ("reader", "worker", "receiver")}
                (root / "pipeline-start.attempted").touch()
                for index, (role, argv) in enumerate(config["process_commands"].items()):
                    child, supervisor = 41000 + index, 42000 + index
                    (root / f"{role}.pid").write_text(str(supervisor))
                    (root / f"{role}.child.pid").write_text(str(child))
                    (root / f"{role}.exit").write_text("0\n")
                    record = dict(schema_version=1, role=role, pid=child, supervisor_pid=supervisor, argv=argv,
                                  state="EXITED", returncode=0, started_utc="2030-01-01T00:00:00+00:00",
                                  ended_utc="2030-01-01T00:00:01+00:00", elapsed_ns=1_000_000_000)
                    (root / f"{role}.process.json").write_text(json.dumps(record))
                target = root / "worker.process.json"
                record = json.loads(target.read_text())
                if changed == "missing":
                    target.unlink()
                elif changed == "exit":
                    (root / "worker.exit").write_text("1")
                else:
                    record[changed] = {"state": "RUNNING", "pid": 1, "supervisor_pid": 1,
                                       "role": "other", "argv": ["other"]}[changed]
                    target.write_text(json.dumps(record))
                platform = mock.Mock()
                result = helper["cleanup"](root, config, platform)
                self.assertEqual(result["state"], "UNKNOWN")
                platform.remove_ring.assert_not_called()

    def test_generated_argv_and_launch_intent_match_stop_bindings(self):
        plan = DirectComputeRatePointTests().plan(
            receiver_poll_cpu=13, worker_cpu_list="14,15,16,17,18,19", sink_cpu_list="20", numa_node=1,
            unpack_start_delay_seconds=1, packets_per_second=1953,
        )
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            bundle = MODULE.build_qths_bundle(plan, str(root), source_root=str(SCRIPT.parents[1]))
            (root / "supervise.py").write_text(
                "import json,pathlib,sys\n"
                "pathlib.Path(sys.argv[1]).with_suffix('.actual.json').write_text(json.dumps(sys.argv[2:]))\n")
            start = bundle["start.sh"]
            self.assertLess(start.index('touch "$run_dir/pipeline-start.attempted"'),
                            start.index('"$run_dir/reader.exit"'))
            for role in ("receiver", "worker", "reader"):
                launch = next(line for line in start.splitlines() if f'"$run_dir/{role}.exit"' in line)
                completed = subprocess.run(
                    ["bash", "-c", f'run_dir={root}\nproject=/home/user/wy/rdma_dada/build-linux\n{launch}\nwait\n'],
                    text=True, capture_output=True, check=False)
                self.assertEqual(completed.returncode, 0, completed.stderr)
            actual = {role: json.loads((root / f"{role}.actual.json").read_text())
                      for role in ("receiver", "worker", "reader")}
            self.assertEqual(actual, json.loads(bundle["direct-ring-config.json"])["process_commands"])


class FixedCadenceGpuTests(unittest.TestCase):
    """Catch source/GPU accounting confusion without requiring CUDA or SSH."""

    def plan(self, mode="SYNCHRONOUS_DIRECT"):
        plan = dataclasses.replace(make_plan(
            0.067108864, 2.0, compute_consumer="dbnull", pipeline_stage="gpu",
            cuda_pipeline_mode=mode, cuda_inflight_blocks=3 if mode == "STAGED_PIPELINE" else 1,
        ), gpu_writer_mode="drop-on-full")
        artifacts = dict(plan.artifact_files)
        artifacts["output.header"] += b"FILE_SIZE 0\n"
        return dataclasses.replace(plan, artifact_files=artifacts)

    def statistics(self, plan, published=2, drops=0, missed=0, late=0):
        total = published + 2
        writer = dict(schema_version=1, writer_mode="drop-on-full", blocks_per_second=1,
                      planned_blocks=2, offered_blocks=2, attempted_blocks=published+drops,
                      published_blocks=published, ring_full_dropped_blocks=drops,
                      missed_deadline_blocks=missed, late_commit_blocks=late,
                      block_bytes=8388608, published_bytes=published*8388608,
                      active_elapsed_ns=2000000000, rate_window_ns=2000000000,
                      actual_payload_gbps=published*0.033554432,
                      offered_payload_gbps=0.067108864,
                      attempted_payload_gbps=(published+drops)*0.033554432,
                      priming_blocks=2, priming_requested_blocks=2,
                      priming_output_ready_threshold=1, priming_output_ready_blocks=1,
                      total_published_blocks=total, total_published_bytes=total*8388608,
                      setup_elapsed_ns=100, initialization_elapsed_ns=20,
                      priming_elapsed_ns=30, drain_elapsed_ns=40,
                      eod_sent=True, source_failed=False, source_error="none",
                      supervisor_cleanup_required=False, accounting_valid=True)
        staged = json.loads(plan.resolved_plan["source_json"])["processing"].get("cuda_pipeline", {}).get("mode") == "STAGED_PIPELINE"
        metrics = dict(execution_mode="STAGED_PIPELINE" if staged else "SYNCHRONOUS_DIRECT",
                       inflight_blocks=3 if staged else 1, blocks=total,
                       input_bytes=total*8388608, output_bytes=total*33554432,
                       submitted_blocks=total if staged else 0,
                       completed_blocks=total if staged else 0,
                       published_blocks=total if staged else 0,
                       transfer_elapsed_ns=2000000000, input_payload_gbps=0.134217728)
        if staged:
            metrics.update(max_inflight=3, cuda_h2d_stream_count=1,
                           cuda_compute_stream_count=3, cuda_d2h_stream_count=3,
                           cuda_submission_policy="ONE_BLOCK_H2D_LOOKAHEAD",
                           h2d_lookahead_submission_count=total-1, h2d_lookahead_eod_flush_count=1,
                           h2d_compute_overlap_sample_count=total-1,
                           h2d_compute_overlap_ns_total=100, h2d_compute_overlap_ns_max=100,
                           input_staging_bytes=0, input_staging_copy_ns_total=0,
                           input_staging_copy_ns_max=0, input_ring_cuda_registered=True,
                           registered_ring_blocks=8, registered_ring_bytes=67108864,
                           input_ring_registration_ns=100, output_staging_bytes=total*33554432,
                           active_elapsed_ns=2000000000, active_input_payload_gbps=0.134217728)
        return dict(input_writer=writer, gpu=dict(completed=True, metrics=metrics),
                    output=dict(consumer="dada_dbnull", exit_code=0, zero_copy=True, single_transfer=True))

    def test_cli_mode_default_and_gpu_only_guard(self):
        parser = MODULE._build_parser()
        args = parser.parse_args(["--aggregate-gbps", "1", "--dry-run"])
        self.assertEqual(args.gpu_writer_mode, "blocking")
        for stage in ("full", "receive", "unpack"):
            with self.subTest(stage=stage), self.assertRaisesRegex(ValueError, "gpu_writer_mode"):
                MODULE.RateRequest(1.0, 2.0, pipeline_stage=stage,
                                   gpu_writer_mode="drop-on-full").validate()
        MODULE.RateRequest(1.0, 2.0, pipeline_stage="gpu", gpu_writer_mode="drop-on-full").validate()
        output = io.StringIO()
        with mock.patch("sys.stdout", output):
            self.assertEqual(MODULE.main(["--aggregate-gbps", "1", "--pipeline-stage", "gpu",
                                          "--gpu-writer-mode", "drop-on-full", "--dry-run"]), 0)
        self.assertEqual(json.loads(output.getvalue())["gpu_writer_mode"], "drop-on-full")

    def test_compile_retains_runtime_mode_without_adding_observation_schema(self):
        for finite in (False, True):
            with self.subTest(finite=finite), tempfile.TemporaryDirectory() as directory:
                root = pathlib.Path(directory)
                plan = self.plan()
                observation = json.loads(plan.resolved_plan["source_json"])
                observation["wire"]["profile"] = "/tmp/wire-profile.json"
                observation["blocks"] = {"window_blocks": 2}
                template = root / "observation.json"
                template.write_text(json.dumps(observation))
                if finite:
                    plan = dataclasses.replace(plan, artifact_files=dict(plan.artifact_files,
                        **{"output.header": b"FILE_SIZE 134217728\n"}))
                request = MODULE.RateRequest(.067108864, 2.0, pipeline_stage="gpu",
                                             compute_consumer="dbnull", gpu_writer_mode="drop-on-full")
                with mock.patch.object(MODULE, "_run_observation_compiler"), mock.patch.object(
                        MODULE.RatePlan, "from_artifact_directory", return_value=plan):
                    if finite:
                        with self.assertRaises(MODULE.StageError) as raised:
                            MODULE.compile_rate_plan(request, template, pathlib.Path("/compiler"), root / "run", object())
                        self.assertEqual(raised.exception.stage, "CONFIG_READY")
                    else:
                        compiled = MODULE.compile_rate_plan(request, template, pathlib.Path("/compiler"), root / "run", object())
                        self.assertEqual(compiled.gpu_writer_mode, "drop-on-full")
                        rendered = json.loads((root / "run/observation.json").read_text())
                        self.assertNotIn("gpu_writer_mode", rendered)
                        self.assertEqual(rendered["processing"], observation["processing"])
                        self.assertEqual(compiled.artifact_files["output.header"], plan.artifact_files["output.header"])

    def test_runtime_plan_separates_priming_and_unchanged_header(self):
        plan = self.plan()
        pressure = plan.as_dict()["gpu_input"]
        self.assertEqual(plan.as_dict()["gpu_writer_mode"], "drop-on-full")
        self.assertEqual(pressure["block_count"], 2)
        self.assertEqual(pressure["priming_blocks"], 2)
        self.assertEqual(pressure["expected_total_blocks"], 4)
        self.assertEqual(pressure["setup_timeout_ms"], 30000)
        self.assertEqual(pressure["drain_timeout_ms"], 10000)
        self.assertGreater(pressure["finish_timeout_seconds"], 42)
        self.assertEqual(pressure["gpu_timing_scope"], "active_and_priming_blocks")
        self.assertEqual(pressure["compiled_output_file_size"], 0)
        bundle = MODULE.build_qths_bundle(plan, "/tmp/cadence-contract")
        self.assertEqual(bundle["unpacked.header"], plan.artifact_files["unpacked.header"])

    def test_zero_loss_direct_and_staged_close_with_priming(self):
        for mode in ("SYNCHRONOUS_DIRECT", "STAGED_PIPELINE"):
            plan = self.plan(mode)
            statistics = self.statistics(plan)
            MODULE._validate_statistics(statistics, plan, "")
            statistics["gpu"]["metrics"]["blocks"] = 2
            with self.assertRaises(MODULE.StageError) as raised:
                MODULE._validate_statistics(statistics, plan, "")
            self.assertEqual(raised.exception.classification, "PRODUCT_FAIL")

    def test_capacity_drops_are_performance_not_correctness_failure(self):
        for mode in ("SYNCHRONOUS_DIRECT", "STAGED_PIPELINE"):
            plan = self.plan(mode)
            with self.assertRaises(MODULE.StageError) as raised:
                MODULE._validate_statistics(self.statistics(plan, published=1, drops=1), plan, "")
            self.assertEqual(raised.exception.classification, "PERFORMANCE_FAIL")
            self.assertIn("ring_full_dropped_blocks", raised.exception.stderr)

    def test_source_missed_or_late_is_not_a_gpu_capacity_boundary(self):
        for kwargs in (dict(published=1, missed=1), dict(late=1)):
            plan = self.plan()
            with self.assertRaises(MODULE.StageError) as raised:
                MODULE._validate_statistics(self.statistics(plan, **kwargs), plan, "")
            self.assertEqual(raised.exception.classification, "HARNESS_FAIL")

    def test_source_window_tolerance_is_unchanged_and_not_finish_grace(self):
        for elapsed, accepted in ((2040000000, True), (2040000001, False),
                                   (1970000000, True), (1950000000, False)):
            with self.subTest(elapsed=elapsed):
                plan = self.plan()
                statistics = self.statistics(plan)
                writer = statistics["input_writer"]
                writer["active_elapsed_ns"] = writer["rate_window_ns"] = elapsed
                # Active numerator is 16MiB, not 32MiB including preparation.
                for name in ("actual_payload_gbps", "offered_payload_gbps", "attempted_payload_gbps"):
                    writer[name] = 16777216*8/elapsed
                if accepted:
                    MODULE._validate_statistics(statistics, plan, "")
                else:
                    with self.assertRaises(MODULE.StageError) as raised:
                        MODULE._validate_statistics(statistics, plan, "")
                    self.assertEqual(raised.exception.classification, "HARNESS_FAIL")

    def test_source_accounting_and_priming_are_required(self):
        for name, value in (("blocks_per_second", True), ("blocks_per_second", 2),
                            ("offered_blocks", 1), ("attempted_blocks", 3),
                            ("priming_blocks", 0), ("priming_output_ready_blocks", 0),
                            ("rate_window_ns", 1), ("published_bytes", 1),
                            ("source_failed", True), ("accounting_valid", False),
                            ("actual_payload_gbps", float("nan"))):
            with self.subTest(name=name):
                plan = self.plan()
                statistics = self.statistics(plan)
                statistics["input_writer"][name] = value
                with self.assertRaises(MODULE.StageError) as raised:
                    MODULE._validate_statistics(statistics, plan, "")
                self.assertEqual(raised.exception.classification, "HARNESS_FAIL")

    def test_disk_sink_closure_counts_preparation_output_bytes(self):
        plan = dataclasses.replace(self.plan(), compute_consumer="dbdisk")
        statistics = self.statistics(plan)
        statistics["output"] = dict(consumer="dada_dbdisk", exit_code=0, file_count=1,
                                    data_bytes=134217728)
        MODULE._validate_statistics(statistics, plan, "")
        statistics["output"]["data_bytes"] = 67108864
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE._validate_statistics(statistics, plan, "")
        self.assertEqual(raised.exception.classification, "PRODUCT_FAIL")

    def test_measured_zero_only_for_valid_explicit_drop_source(self):
        plan = self.plan()
        result = dict(plan=plan.as_dict(), statistics=self.statistics(plan, published=0, drops=2))
        self.assertEqual(MODULE._actual_result_payload_gbps(result), 0.0)
        for name, value in (("blocks_per_second", 2), ("offered_blocks", 0), ("writer_mode", "blocking")):
            broken = copy.deepcopy(result)
            broken["statistics"]["input_writer"][name] = value
            with self.assertRaises(ValueError):
                MODULE._actual_result_payload_gbps(broken)
        broken = copy.deepcopy(result)
        del broken["plan"]["compute_block_bytes"]
        with self.assertRaises(ValueError):
            MODULE._actual_result_payload_gbps(broken)

    def test_legacy_blocking_source_rate_mismatch_keeps_product_classification(self):
        plan = dataclasses.replace(self.plan(), gpu_writer_mode="blocking")
        statistics = GpuOnlyFakeBackend().collect(plan, pathlib.Path("/unused"))
        MODULE._validate_statistics(statistics, plan, "")
        statistics["input_writer"]["blocks_per_second"] = 2
        with self.assertRaises(MODULE.StageError) as raised:
            MODULE._validate_statistics(statistics, plan, "")
        self.assertEqual(raised.exception.classification, "PRODUCT_FAIL")
        self.assertIn("input_writer.blocks_per_second", raised.exception.stderr)

    def test_drop_mode_rejects_consumer_finite_file_size_without_rewriting(self):
        for header in (b"FILE_SIZE 134217728\n", b"HDR_SIZE 4096\n", b"FILE_SIZE 0\nFILE_SIZE 1\n"):
            plan = self.plan()
            artifacts = dict(plan.artifact_files, **{"output.header": header})
            with self.assertRaisesRegex(ValueError, "FILE_SIZE"):
                MODULE.build_qths_bundle(dataclasses.replace(plan, artifact_files=artifacts), "/tmp/drop")

    def test_start_launches_native_source_with_bounded_priming_contract(self):
        # Execute the generated launch command, recording native argv at the boundary.
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            (root / "supervise.py").write_text("import os,sys\nos.execv(sys.argv[2],sys.argv[2:])\n")
            native = root / "gpu_pressure_writer"
            native.write_text(f"#!{sys.executable}\nimport json,pathlib,sys\npathlib.Path({str(root / 'argv.json')!r}).write_text(json.dumps(sys.argv[1:]))\n")
            native.chmod(0o755)
            plan = self.plan()
            bundle = MODULE.build_qths_bundle(plan, str(root), qths_binary_dir=str(root))
            launch = next(line for line in bundle["start.sh"].splitlines() if '"$run_dir/input-writer.exit"' in line)
            completed = subprocess.run(["bash", "-c", f"run_dir={shlex.quote(str(root))}\nproject={shlex.quote(str(root))}\n{launch}\nwait\n"], capture_output=True, text=True, timeout=3)
            self.assertEqual(completed.returncode, 0, completed.stderr)
            argv = json.loads((root / "argv.json").read_text())
            for flag, expected in (("--mode", "drop-on-full"), ("--output-key", "00d6"),
                                   ("--priming-blocks", "2"), ("--setup-timeout-ms", "30000"),
                                   ("--drain-timeout-ms", "10000"), ("--block-count", "2")):
                self.assertIn(flag, argv)
                self.assertEqual(argv[argv.index(flag)+1], expected)

    def test_gpu_finish_waits_for_controlled_completion_and_has_real_timeout(self):
        for completes in (True, False):
            with self.subTest(completes=completes), tempfile.TemporaryDirectory() as directory:
                root = pathlib.Path(directory)
                bundle = MODULE.build_qths_bundle(self.plan(), str(root))
                for name, content in bundle.items():
                    if isinstance(content, str):
                        (root / name).write_text(content)
                process = subprocess.Popen([sys.executable, "-c", "import time;time.sleep(.15 if " + str(completes) + " else 30)"])
                def reap():
                    code = process.wait()
                    (root / "input-writer.exit").write_text(str(code))
                reaper = threading.Thread(target=reap)
                reaper.start()
                for name in ("input-writer", "pipeline-worker", "reader"):
                    (root / f"{name}.pid").write_text(str(process.pid))
                    if name != "input-writer":
                        (root / f"{name}.exit").write_text("0")
                env = dict(os.environ, TASK8C_WAIT_SLEEP="0.01")
                if not completes:
                    env["TASK8C_FINISH_TIMEOUT_SECONDS"] = "0.5"
                started = time.monotonic()
                try:
                    finished = subprocess.run(["bash", str(root / "finish.sh")], capture_output=True, text=True, timeout=3, env=env)
                    self.assertLess(time.monotonic()-started, 2)
                    self.assertEqual(finished.returncode, 0 if completes else 1, finished.stderr)
                    finish_result = json.loads((root / "gpu-finish-result.json").read_text())
                    self.assertEqual(finish_result["timeout_seconds"], 62 if completes else .5)
                    if not completes:
                        self.assertGreaterEqual(time.monotonic()-started, .45)
                        self.assertIn("did not exit", finished.stderr)
                finally:
                    if process.poll() is None:
                        process.terminate()
                    reaper.join(timeout=3)

    def test_failed_finish_retains_first_error_and_raw_metrics_before_after_reap(self):
        test_case = self
        # SSH/scp is an external boundary. Real collection, cleanup, controller,
        # atomic local capture and compaction remain in use.
        class MetricTransport(RecordingTransport):
            def __init__(self, missing_post):
                super().__init__()
                self.reaped = False
                self.missing_post = missing_post
            def run(self, argv, stage, check=True):
                if stage == "COLLECTING" and any(item.endswith("/finish.sh") for item in argv):
                    raise MODULE.StageError(stage, argv, 1, "", "ORIGINAL FINISH TIMEOUT", "HARNESS_FAIL")
                if stage == "CLEANUP" and any(item.endswith("/cleanup.sh") for item in argv):
                    self.reaped = True
                if argv[0] == "scp":
                    name = pathlib.PurePosixPath(argv[-2]).name
                    if name in ("gpu-pressure-writer-metrics.json", "pipeline-worker-metrics.json"):
                        if self.reaped and self.missing_post:
                            # A failed scp may leave a truncated partial: it must
                            # not replace an original or count as evidence.
                            pathlib.Path(argv[-1]).write_text("TRUNCATED")
                            return subprocess.CompletedProcess(argv, 1, "", "metrics unavailable")
                        phase = "post" if self.reaped else "collect" if stage == "COLLECTING" else "pre"
                        text = f"{{broken-{name}-{phase}\n"  # preserve bytes even if malformed
                    else:
                        text = "{}"
                    pathlib.Path(argv[-1]).write_text(text)
                return super().run(argv, stage, check)

        for missing in (False, True):
            with self.subTest(missing=missing), tempfile.TemporaryDirectory() as directory:
                root = pathlib.Path(directory)
                transport = MetricTransport(missing)
                live = MODULE.SshBackend(transport=transport, project_root=root, known_hosts=root / "known")
                live.remote_run_dir = "/tmp/gpu-cadence-evidence-fixture"
                live._pipeline_stage = "gpu"
                live._compute_consumer = "dbnull"
                class Backend(GpuOnlyFakeBackend):
                    def collect(self, plan, run_dir):
                        return live.collect(plan, run_dir)
                    def cleanup(self, resources, run_dir):
                        return live.cleanup(resources, run_dir)
                result = MODULE.RatePointController(Backend(), root, "measured-01").run(self.plan())
                self.assertEqual(result["failure"]["stderr"], "ORIGINAL FINISH TIMEOUT")
                self.assertEqual(result["TEST_RESULT"], "HARNESS_FAIL")
                compact = MODULE.compact_suite_run(root, "measured-01", result)
                self.assertEqual(compact["failure"], result["failure"])
                artifacts = compact.get("gpu_metric_artifacts", [])
                self.assertEqual(len(artifacts), 4 if missing else 6)
                finish_artifacts = compact.get("gpu_finish_artifacts", [])
                self.assertTrue(any(item["source"] == "qths/gpu-finish-result.json"
                                    for item in finish_artifacts))
                for artifact in artifacts:
                    name = pathlib.PurePosixPath(artifact["source"]).name.replace("-post-cleanup", "")
                    phase = "post" if "post-cleanup" in artifact["source"] else "pre" if "qths-cleanup" in artifact["source"] else "collect"
                    expected = f"{{broken-{name}-{phase}\n"
                    test_case.assertEqual(artifact["raw_content"], expected)
                    test_case.assertEqual(artifact["sha256"], hashlib.sha256(expected.encode()).hexdigest())
                self.assertEqual(compact["cleanup"]["retained_remote_run_dir"], live.remote_run_dir if missing else None)
                removed = any("rm" in call[2] and "-rf" in call[2] for call in transport.calls)
                self.assertEqual(removed, not missing)

    def test_failed_finish_keeps_first_error_when_local_snapshot_directory_is_unwritable(self):
        class FinishFailure(RecordingTransport):
            def run(self, argv, stage, check=True):
                raise MODULE.StageError(stage, argv, 1, "", "FIRST FINISH ERROR", "HARNESS_FAIL")
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            (root / "qths").write_text("not a directory")
            backend = MODULE.SshBackend(transport=FinishFailure())
            backend.remote_run_dir = "/tmp/finish-error"
            with self.assertRaises(MODULE.StageError) as raised:
                backend.collect(self.plan(), root)
            self.assertEqual(raised.exception.stderr, "FIRST FINISH ERROR")


if __name__ == "__main__":
    unittest.main()
