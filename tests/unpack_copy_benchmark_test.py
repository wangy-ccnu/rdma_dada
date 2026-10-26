"""Contract tests: malformed proc data, invented CPU coverage, and partial suites fail."""
import importlib.util
import pathlib
import json
import os
import sys
import subprocess
import tempfile
import time
import unittest
from unittest import mock

SCRIPT = pathlib.Path(__file__).resolve().parents[1] / "scripts/unpack_copy_benchmark.py"
sys.path.insert(0, str(SCRIPT.parent))
SPEC = importlib.util.spec_from_file_location("copy_benchmark", SCRIPT)
bench = importlib.util.module_from_spec(SPEC)
if SCRIPT.exists():
    SPEC.loader.exec_module(bench)


def native_result(mode="A"):
    result = dict(mode=mode, correctness=True, blocks=96, payload_bytes=4794875904,
                  measured_ns=1000000000, initialization_ns=1000000,
                  header_regeneration_ns=1000, batch_lifecycle_ns=1000,
                  engine_copy_bytes=4794875904, writer_copy_bytes=0, missing_packets=0, zero_bytes=0,
                  engine_copy_phase_wall_ns=100000000, engine_parse_phase_wall_ns=100000,
                  worker_copy_sum_ns=4000000, engine_service_ns=200000000, lease_wait_ns=0,
                  writer_copy_ns=0, writer_commit_ns=0, writer_acquire_wait_ns=0,
                  enqueue_wait_ns=0, queue_high_watermark=0, queue_capacity=0, release_count=96,
                  wrap_views=0, engine_copy_GBps=47.94875904, writer_copy_GBps=0, payload_GBps=4.794875904,
                  geometry=dict(A=469, F=4, P=1, packet_samples=512, record_bytes=4128,
                                groups_per_block=26, raw_block_bytes=50336832, raw_blocks=16,
                                window_bytes=1648238592, window_groups=858, compute_block_bytes=49946624,
                                compute_blocks=8, numa_requested_node=1, B_first_slot_offset=1),
                  workers=[dict(cpu=cpu, copy_bytes=count, copy_ns=1000000, parse_ns=1000000,
                                copy_samples=96, parse_samples=96)
                           for cpu, count in ((15, 1198522368), (16, 1198915584),
                                              (17, 1198522368), (18, 1198915584))])
    if mode != "A":
        result.update(writer_copy_bytes=4794875904, writer_copy_ns=100000000,
                      writer_copy_GBps=47.94875904, writer_commit_ns=1000, writer_acquire_wait_ns=1000)
    if mode == "B":
        result.update(workers=[], engine_copy_bytes=0, engine_copy_phase_wall_ns=0, engine_copy_GBps=0,
                      engine_parse_phase_wall_ns=0, worker_copy_sum_ns=0, engine_service_ns=0,
                      header_regeneration_ns=0, release_count=0, wrap_views=2)
    if mode == "C":
        result.update(queue_capacity=33, queue_high_watermark=2, enqueue_wait_ns=1000)
    return result


class MonitorTest(unittest.TestCase):
    def test_stat_comm_can_contain_spaces_and_parentheses(self):
        fields = ["S"] + ["0"] * 21
        fields[11], fields[12], fields[19] = "120", "30", "456"
        got = bench.parse_task_stat("72 (copy ) worker (x)) " + " ".join(fields))
        self.assertEqual((got["tid"], got["utime"], got["stime"], got["starttime"]),
                         (72, 120, 30, 456))
        with self.assertRaises(ValueError):
            bench.parse_task_stat("72 (truncated) S 1")

    def test_cpu_excludes_guest_and_iowait_from_busy(self):
        # guest counters duplicate user/nice; 100 real ticks, 30 busy, 20 iowait.
        self.assertEqual(bench.cpu_delta([0] * 10, [20, 0, 10, 50, 20, 0, 0, 0, 20, 0]),
                         {"total_ticks": 100, "busy_percent": 30.0, "iowait_percent": 20.0})
        with self.assertRaises(ValueError):
            bench.cpu_delta([2] * 10, [1] * 10)

    def test_roles_require_exact_single_cpu_affinity(self):
        self.assertEqual(bench.role_for([15], "C"), "worker_0")
        self.assertEqual(bench.role_for([19], "B"), "writer")
        self.assertEqual(bench.role_for([14, 15], "C"), "unknown")
        self.assertEqual(bench.parse_cpu_list("14-16,19"), [14, 15, 16, 19])

    def test_thread_endpoint_loss_does_not_invent_zero_cpu(self):
        task = {"tid": 72, "starttime": 9, "utime": 10, "stime": 0,
                "affinity": [15], "role": "worker_0"}
        first = {"monotonic_ns": 0, "tasks": {"72": task}}
        last = {"monotonic_ns": 1000000000, "tasks": {}}
        got = bench.thread_coverage([first, last], 100)
        self.assertEqual(got[0]["coverage"], "partial")
        self.assertIsNone(got[0]["cpu_percent"])
        task2 = dict(task, utime=110)
        last["tasks"]["72"] = task2
        self.assertEqual(bench.thread_coverage([first, last], 100)[0]["cpu_percent"], 100.0)
        last["tasks"]["72"]["starttime"] = 10
        self.assertTrue(all(x["coverage"] == "partial"
                            for x in bench.thread_coverage([first, last], 100)))

    def test_suite_requires_each_mode_exactly_three_times(self):
        runs = [{"mode": mode, "repetition": rep, "exit_code": 0,
                 "result": {"correctness": True}} for mode in "ABC" for rep in (1, 2, 3)]
        bench.validate_suite(runs)
        for broken in (runs[:-1], runs + [runs[0]], [dict(runs[0], mode="X")] + runs[1:]):
            with self.assertRaises(ValueError):
                bench.validate_suite(broken)
        runs[0]["result"]["correctness"] = False
        with self.assertRaises(ValueError):
            bench.validate_suite(runs)

    def test_native_result_rejects_missing_or_inconsistent_accounting(self):
        with self.assertRaises(ValueError):
            bench.validate_result({"correctness": True}, "A")

    def test_nonfinite_rate_and_wrong_copy_timer_are_malformed(self):
        good = native_result()
        bench.validate_result(good, "A")
        for change in ({"engine_copy_GBps": float("nan")},
                       {"engine_copy_phase_wall_ns": 0}, {"blocks": 95}):
            with self.assertRaises(ValueError):
                bench.validate_result(dict(good, **change), "A")

    def test_native_diagnostic_contract_rejects_missing_and_inconsistent_details(self):
        for mode in "ABC":
            bench.validate_result(native_result(mode), mode)
        for field in ("geometry", "workers", "release_count", "wrap_views", "lease_wait_ns", "queue_capacity"):
            broken = native_result()
            del broken[field]
            with self.assertRaises(ValueError):
                bench.validate_result(broken, "A")
        partial = native_result()
        partial.update(blocks=1, payload_bytes=49946624, engine_copy_bytes=49946624,
                       engine_copy_GBps=0.49946624, payload_GBps=0.049946624, release_count=1)
        for worker in partial["workers"]:
            worker.update(copy_bytes=worker["copy_bytes"] // 96, copy_samples=1, parse_samples=1)
        with self.assertRaises(ValueError):
            bench.validate_result(partial, "A")
        mutations = [dict(release_count=95), dict(wrap_views=1)]
        for change in mutations:
            with self.assertRaises(ValueError):
                bench.validate_result(dict(native_result(), **change), "A")
        for mode, mutate in (("C", lambda r: r.update(queue_capacity=8)),
                             ("B", lambda r: r.update(wrap_views=0)),
                             ("A", lambda r: r["geometry"].update(A=468)),
                             ("A", lambda r: r["workers"][0].update(copy_bytes=1)),
                             ("A", lambda r: r["workers"][0].update(copy_samples=95))):
            broken = native_result(mode)
            mutate(broken)
            with self.assertRaises(ValueError):
                bench.validate_result(broken, mode)

    def test_numa_maps_reports_actual_node_pages_and_policies(self):
        got = bench.parse_numa_maps("100 bind:1 file=/SYSV00000000 dirty=3 N1=3 kernelpagesize_kB=4\n"
                                    "200 default heap anon=2 N0=1 N1=1 kernelpagesize_kB=4\n")
        self.assertEqual(got["node_pages"], {"N0": 1, "N1": 4})
        self.assertEqual(got["policy_mappings"], {"bind:1": 1, "default": 1})


def perf_csv(kind):
    # Actual perf -a -A -x ';' layout observed on both target servers.
    if kind == "core":
        events = ("cycles", "instructions", "mem_load_retired.l3_miss",
                  "dtlb_load_misses.walk_completed", "cycle_activity.stalls_mem_any")
        return "\n".join("CPU%d;%d;;%s;1000000000;100.00;;" % (cpu, count, event)
                         for cpu in range(14, 20)
                         for event, count in zip(events, (1000, 2000, 30, 4, 500))) + "\n"
    return "\n".join("CPU%d;%s;MiB;uncore_imc_%d/cas_count_%s/;1000000000;100.00;;" %
                     (cpu, "1.50" if direction == "read" else "0.00", channel, direction)
                     for cpu in (0, 12) for channel in range(6)
                     for direction in ("read", "write")) + "\n"


class PerfParserTest(unittest.TestCase):
    def collector_module(self):
        self.assertTrue((SCRIPT.parent / "unpack_copy_perf.py").exists(), "PMU helper is missing")
        import unpack_copy_perf
        return unpack_copy_perf

    def test_imc_scaled_mib_is_converted_once_and_six_channels_per_socket(self):
        perf = self.collector_module()
        rows = perf.parse_stat(perf_csv("imc"), "imc", "A")
        got = perf.summarize(rows, "imc", 2.0, 1073741824)
        self.assertEqual(len(rows), 24)
        self.assertEqual(rows[0]["raw_count"], "1.50")
        self.assertEqual(rows[0]["runtime_ns"], 1000000000)
        self.assertEqual(rows[0]["running_percent"], 100.0)
        self.assertEqual(rows[0]["bytes"], 1572864)
        self.assertEqual(got["sockets"]["1"]["read_bytes"], 9437184)
        self.assertEqual(got["sockets"]["0"]["read_Bps"], 4718592)
        self.assertEqual(got["sockets"]["1"]["write_bytes"], 0)

    def test_tuple_cardinality_duplicates_unknown_units_nan_runtime_and_coverage_fail(self):
        perf = self.collector_module()
        text = perf_csv("imc")
        for bad in ("\n".join(text.splitlines()[:-1]), text + text.splitlines()[0] + "\n",
                    text.replace("1.50;MiB", "nan;MiB", 1), text.replace("1.50;MiB", "inf;MiB", 1),
                    text.replace("1.50;MiB", "1.50;bytes", 1),
                    text.replace(";1000000000;", ";0;", 1), text.replace(";100.00;", ";89.99;", 1),
                    text.replace("1.50;MiB", "<not supported>;MiB", 1)):
            with self.subTest(bad=bad[:60]), self.assertRaises(ValueError):
                perf.parse_stat(bad, "imc", "A")

    def test_core_scope_ratios_and_inactive_not_counted_are_not_zero(self):
        perf = self.collector_module()
        text = perf_csv("core").replace("CPU19;1000;;cycles;1000000000", "CPU19;<not counted>;;cycles;0")
        rows = perf.parse_stat("Events disabled\nEvents enabled\n" + text, "core", "A")
        unavailable = next(row for row in rows if row["cpu"] == 19 and row["event"] == "cycles")
        self.assertIsNone(unavailable["count"])
        self.assertFalse(unavailable["available"])
        got = perf.summarize(rows, "core", 1.0, 1073741824)
        self.assertEqual(got["cpus"]["14"]["ipc"], 2.0)
        self.assertEqual(got["cpus"]["14"]["l3_misses_per_GiB"], 30)
        self.assertEqual(got["cpus"]["14"]["l3_misses_per_kinstruction"], 15)
        self.assertEqual(got["cpus"]["14"]["stalls_mem_fraction_of_cycles"], 0.5)
        for mode in ("B", "C"):
            with self.assertRaises(ValueError):
                perf.parse_stat(text, "core", mode)
        with self.assertRaises(ValueError):
            perf.parse_stat(perf_csv("core").replace(";100.00;", ";80.00;", 1), "core", "A")


class PerfLifecycleTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = pathlib.Path(self.temp.name)
        self.assertTrue((SCRIPT.parent / "unpack_copy_perf.py").exists(), "PMU helper is missing")
        import unpack_copy_perf
        self.perf = unpack_copy_perf
        self.trace = self.path / "trace"
        self.peer = self.path / "fake_perf.py"
        self.peer.write_text(
            "import json,os,select,sys,time\n"
            "cfg=json.loads(sys.argv[1]); args=sys.argv[2:]\n"
            "ctl,ack=args[args.index('--control')+1][5:].split(',')\n"
            "kind='core' if 'cycles' in args[args.index('-e')+1] else 'imc'\n"
            "def trace(s):\n"
            " with open(cfg['trace'],'a') as f: f.write(kind+':'+s+'\\n')\n"
            "trace('start'); c=os.open(ctl,os.O_RDWR|os.O_NONBLOCK); a=os.open(ack,os.O_RDWR|os.O_NONBLOCK)\n"
            "end=time.monotonic()+float(args[args.index('--timeout')+1])/1000; buf=b''; begin=None; stop=None\n"
            "if cfg.get('early')==kind: sys.exit(3)\n"
            "while time.monotonic()<end:\n"
            " if select.select([c],[],[],0.005)[0]:\n"
            "  buf+=os.read(c,4096)\n"
            "  while b'\\n' in buf:\n"
            "   cmd,buf=buf.split(b'\\n',1); cmd=cmd.decode(); trace(cmd)\n"
            "   if cmd=='enable': begin=time.monotonic_ns()\n"
            "   elif cmd=='disable': stop=time.monotonic_ns()\n"
            "   else: sys.exit(4)\n"
            "   if cfg.get('missing_ack')!=kind: os.write(a,b'ack\\n\\0')\n"
            "text=cfg[kind]\n"
            "if begin and stop: text=text.replace('1000000000',str(stop-begin))\n"
            "sys.stderr.write(text); trace('exit'); os.close(c); os.close(a)\n")

    def fake_launch(self, **changes):
        real = subprocess.Popen
        config = dict(trace=str(self.trace), core=perf_csv("core"), imc=perf_csv("imc"))
        config.update(changes)
        calls = []
        def launch(argv, **kwargs):
            calls.append(argv)
            kind = "core" if "cycles" in argv[argv.index("-e") + 1] else "imc"
            previous = self.trace.read_text().count(kind + ":start") if self.trace.exists() else 0
            child = real([sys.executable, "-B", str(self.peer), json.dumps(config)] + argv[4:], **kwargs)
            deadline = time.monotonic() + 0.3
            while not self.trace.exists() or self.trace.read_text().count(kind + ":start") <= previous:
                self.assertLess(time.monotonic(), deadline, "fake sampler did not start")
                time.sleep(0.002)
            return child
        return mock.patch.object(self.perf, "Popen", side_effect=launch), calls

    def new_collector(self):
        self.assertTrue(hasattr(self.perf, "PerfCollector"), "bounded collector is missing")
        return self.perf.PerfCollector(self.path, "A1", "A")

    def fast_limits(self):
        return mock.patch.multiple(self.perf, PERF_TIMEOUT_MS=400, REAP_ALLOWANCE_SECONDS=0.3,
                                   ACK_TIMEOUT_SECONDS=0.15)

    def test_two_sampler_ack_nul_repeated_commands_and_hashes(self):
        self.assertTrue(hasattr(self.perf, "PerfCollector"), "bounded collector is missing")
        launch, calls = self.fake_launch()
        with self.fast_limits(), launch:
            collector = self.new_collector()
            collector.start()
            deadline = time.monotonic() + 0.15
            while (not self.trace.exists() or self.trace.read_text().count(":start") != 2):
                self.assertLess(time.monotonic(), deadline, "fake samplers did not start")
                time.sleep(0.002)
            fifo_dir = pathlib.Path(collector.record["fifo_directory"]["path"])
            self.assertEqual(fifo_dir.stat().st_mode & 0o777, 0o700)
            collector.command("enable")
            time.sleep(0.08)
            collector.command("disable")
            elapsed = collector.record["samplers"][0]["window"]["midpoint_ns"]
            record = collector.finish(dict(measured_ns=elapsed, payload_bytes=1073741824))
        self.assertEqual(record["status"], "PASS", record)
        self.assertEqual(record["cleanup"], "reaped; FIFOs removed")
        self.assertFalse(fifo_dir.exists())
        self.assertEqual(len(calls), 2)
        for item in record["samplers"]:
            self.assertEqual(item["exit_code"], 0)
            self.assertEqual([action["command"] for action in item["actions"]], ["enable", "disable"])
            self.assertEqual(item["raw_sha256"], bench.sha256(self.path / item["raw_artifact"]))
            self.assertGreater(item["window"]["uncertainty_ns"], 0)
        self.assertEqual(calls[0][:4], ["/usr/bin/sudo", "-n", "/usr/bin/perf", "stat"])
        self.assertIn("14,15,16,17,18,19", calls[0])
        self.assertIn("0,12", calls[1])
        self.assertNotIn("-o", calls[0])
        self.assertIn("-a", calls[0])
        self.assertIn("-A", calls[0])
        self.assertEqual(calls[0][calls[0].index("-D") + 1], "-1")
        self.assertEqual(calls[0][calls[0].index("--timeout") + 1], "400")
        self.assertEqual(calls[0][calls[0].index("-e") + 1],
                         "cycles,instructions,mem_load_retired.l3_miss,dtlb_load_misses.walk_completed,cycle_activity.stalls_mem_any")

    def test_missing_ack_and_early_sampler_exit_fail_and_reap_without_signals(self):
        self.assertTrue(hasattr(self.perf, "PerfCollector"), "bounded collector is missing")
        for failure in (dict(missing_ack="imc"), dict(early="core")):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as temp:
                self.path = pathlib.Path(temp)
                launch, _ = self.fake_launch(**failure)
                with self.fast_limits(), launch, mock.patch.object(os, "kill") as kill, \
                        mock.patch.object(os, "killpg") as killpg:
                    collector = self.new_collector()
                    collector.start()
                    with self.assertRaises((TimeoutError, RuntimeError)):
                        collector.command("enable")
                    record = collector.finish(None)
                    kill.assert_not_called()
                    killpg.assert_not_called()
                self.assertEqual(record["status"], "FAIL")
                self.assertEqual(record["cleanup"], "reaped; FIFOs removed")

    def test_runner_enables_before_go_disables_before_ack_and_preserves_native_correctness(self):
        self.assertIn("perf_stat", bench.run_one.__code__.co_varnames, "runner PMU opt-in is missing")
        native = self.path / "native"
        native.write_text(
            "#!/usr/bin/env python3\nimport json,sys,time\n"
            "trace=" + repr(str(self.trace)) + "\n"
            "def mark(s):\n with open(trace,'a') as f: f.write('native:'+s+'\\n')\n"
            "print(json.dumps({'event':'ready'}),flush=True)\n"
            "assert sys.stdin.readline()=='go\\n'; mark('go')\n"
            "start=time.monotonic_ns(); time.sleep(0.5); elapsed=time.monotonic_ns()-start\n"
            "print(json.dumps({'event':'measure_end'}),flush=True)\n"
            "assert sys.stdin.readline()=='ack\\n'; mark('ack')\n"
            "r=" + repr(native_result()) + "\n"
            "r.update(measured_ns=elapsed,payload_GBps=r['payload_bytes']/elapsed)\n"
            "print(json.dumps({'event':'result','result':r}),flush=True)\n")
        native.chmod(0o700)
        launch, _ = self.fake_launch()
        def point(pid, mode, phase):
            return dict(pid=pid, phase=phase, monotonic_ns=time.monotonic_ns(), cores={}, tasks={})
        with mock.patch.multiple(self.perf, PERF_TIMEOUT_MS=1000, REAP_ALLOWANCE_SECONDS=0.3,
                                 ACK_TIMEOUT_SECONDS=0.2), launch, \
                mock.patch.object(bench, "snapshot", side_effect=point), \
                mock.patch.object(bench, "numa_summary", return_value={"node_pages": {"N1": 4}}):
            got = bench.run_one(native, "A", 1, self.path, 3, 1, {}, launch_prefix=(), perf_stat=True)
        trace = self.trace.read_text().splitlines()
        for kind in ("core", "imc"):
            self.assertLess(trace.index(kind + ":enable"), trace.index("native:go"))
            self.assertLess(trace.index(kind + ":disable"), trace.index("native:ack"))
        self.assertEqual(got["perf"]["status"], "PASS")
        self.assertEqual(got["native_status"], "PASS")

    def test_runner_monitor_failure_is_separate_from_successful_native(self):
        self.assertIn("perf_stat", bench.run_one.__code__.co_varnames, "runner PMU opt-in is missing")
        native = self.path / "native"
        native.write_text(
            "#!/usr/bin/env python3\nimport json,sys,time\n"
            "print(json.dumps({'event':'ready'}),flush=True); sys.stdin.readline()\n"
            "start=time.monotonic_ns(); time.sleep(0.1); elapsed=time.monotonic_ns()-start\n"
            "print(json.dumps({'event':'measure_end'}),flush=True); sys.stdin.readline()\n"
            "r=" + repr(native_result()) + "\n"
            "r.update(measured_ns=elapsed,payload_GBps=r['payload_bytes']/elapsed)\n"
            "print(json.dumps({'event':'result','result':r}),flush=True)\n")
        native.chmod(0o700)
        launch, _ = self.fake_launch(core="bad CSV\n")
        def point(pid, mode, phase):
            return dict(pid=pid, phase=phase, monotonic_ns=time.monotonic_ns(), cores={}, tasks={})
        with self.fast_limits(), launch, \
                mock.patch.object(bench, "snapshot", side_effect=point), \
                mock.patch.object(bench, "numa_summary", return_value={}):
            with self.assertRaisesRegex(RuntimeError, "monitoring"):
                bench.run_one(native, "A", 1, self.path, 3, 1, {}, launch_prefix=(), perf_stat=True)
        record = json.loads((self.path / "A1.json").read_text())
        self.assertEqual(record["native_status"], "PASS")
        self.assertTrue(record["result"]["correctness"])
        self.assertEqual(record["perf"]["status"], "FAIL")
        self.assertIn("malformed perf CSV", record["perf"]["samplers"][0]["error"])
        self.assertEqual(record["perf"]["samplers"][1]["status"], "PASS")

    def test_native_early_exit_during_enable_aborts_and_reaps_samplers(self):
        native = self.path / "native"
        native.write_text("#!/usr/bin/env python3\nimport json\nprint(json.dumps({'event':'ready'}),flush=True)\n")
        native.chmod(0o700)
        launch, _ = self.fake_launch()
        def point(pid, mode, phase):
            return dict(pid=pid, phase=phase, monotonic_ns=time.monotonic_ns(), cores={}, tasks={})
        with self.fast_limits(), launch, mock.patch.object(bench, "snapshot", side_effect=point), \
                mock.patch.object(bench, "numa_summary", return_value={}):
            with self.assertRaisesRegex(RuntimeError, "native exited"):
                bench.run_one(native, "A", 1, self.path, 3, 1, {}, launch_prefix=(), perf_stat=True)
        record = json.loads((self.path / "A1.json").read_text())
        self.assertEqual(record["perf"]["status"], "FAIL")
        self.assertEqual(record["perf"]["cleanup"], "reaped; FIFOs removed")
        self.assertTrue(all(item["exit_code"] == 0 for item in record["perf"]["samplers"]))

    def test_partial_startup_reaps_first_sampler_and_removes_only_owned_fifos(self):
        self.assertTrue(hasattr(self.perf, "PerfCollector"), "bounded collector is missing")
        launch, calls = self.fake_launch()
        with self.fast_limits(), launch as patched:
            successful_launch = patched.side_effect
            def fail_second(argv, **kwargs):
                if len(calls) == 1:
                    raise PermissionError("second sampler denied")
                return successful_launch(argv, **kwargs)
            patched.side_effect = fail_second
            collector = self.new_collector()
            with self.assertRaises(PermissionError):
                collector.start()
            record = collector.finish(None)
        self.assertEqual(record["status"], "FAIL")
        self.assertEqual(record["cleanup"], "reaped; FIFOs removed")
        self.assertEqual(record["samplers"][0]["exit_code"], 0)

    def test_unconfirmed_reap_preserves_fifo_and_does_not_claim_cleanup(self):
        self.assertTrue(hasattr(self.perf, "PerfCollector"), "bounded collector is missing")
        launch, _ = self.fake_launch()
        with self.fast_limits(), launch:
            collector = self.new_collector()
            collector.start()
            # Simulate inability to confirm wait, without creating an actual root orphan.
            with mock.patch.object(collector.children[0], "wait", side_effect=subprocess.TimeoutExpired("perf", 0)):
                record = collector.finish(None)
            self.assertEqual(record["status"], "FAIL")
            self.assertEqual(record["cleanup"], "unconfirmed; FIFOs retained")
            self.assertTrue(pathlib.Path(record["fifo_directory"]["path"]).exists())
            collector.children[0].wait(timeout=1)

    def test_window_mismatch_and_malformed_csv_are_monitoring_failures(self):
        self.assertTrue(hasattr(self.perf, "PerfCollector"), "bounded collector is missing")
        for data in (dict(), dict(core="malformed\n")):
            with self.subTest(data=data), tempfile.TemporaryDirectory() as temp:
                self.path = pathlib.Path(temp)
                launch, _ = self.fake_launch(**data)
                with self.fast_limits(), launch:
                    collector = self.new_collector()
                    collector.start()
                    collector.command("enable")
                    time.sleep(0.04)
                    collector.command("disable")
                    measured = collector.record["samplers"][0]["window"]["midpoint_ns"] if data else 1000000000
                    record = collector.finish(dict(measured_ns=measured, payload_bytes=1073741824))
                self.assertEqual(record["status"], "FAIL")
                self.assertEqual(record["cleanup"], "reaped; FIFOs removed")
                self.assertIn("malformed perf CSV" if data else "enabled-window envelope",
                              record["samplers"][0]["error"])

    def test_finish_continues_independent_cleanup_after_each_io_failure(self):
        launch, _ = self.fake_launch()
        with self.fast_limits(), launch:
            collector = self.new_collector()
            collector.start()
            owned_dir = pathlib.Path(collector.record["fifo_directory"]["path"])
            first_fd, first_path, first_log = collector.fds[0], collector.paths[0], collector.logs[0]
            real_close, real_unlink, real_rmdir = os.close, pathlib.Path.unlink, pathlib.Path.rmdir
            def close(fd):
                if fd == first_fd:
                    raise OSError("injected FD close")
                return real_close(fd)
            def unlink(path, *args, **kwargs):
                if path == first_path:
                    raise OSError("injected FIFO unlink")
                return real_unlink(path, *args, **kwargs)
            def rmdir(path):
                if path == owned_dir:
                    raise OSError("injected directory removal")
                return real_rmdir(path)
            try:
                with mock.patch.object(first_log, "close", side_effect=OSError("injected log close")), \
                        mock.patch.object(os, "close", side_effect=close), \
                        mock.patch.object(pathlib.Path, "unlink", new=unlink), \
                        mock.patch.object(pathlib.Path, "rmdir", new=rmdir):
                    record = collector.finish(None)
                self.assertEqual(record["status"], "FAIL")
                self.assertEqual(record["cleanup"], "reaped; partial I/O cleanup")
                self.assertEqual(len(record["cleanup_io"]["errors"]), 4)
                self.assertTrue(all(item["exit_code"] == 0 and item["pid"] and item["argv"]
                                    and item["raw_sha256"] for item in record["samplers"]))
                self.assertTrue(collector.logs[1].closed)
                self.assertTrue(first_path.exists())
                self.assertTrue(all(not path.exists() for path in collector.paths[1:]))
                for fd in collector.fds[1:]:
                    with self.assertRaises(OSError):
                        os.fstat(fd)
            finally:
                first_log.close()
                real_close(first_fd)

    def test_raw_hash_failure_keeps_cleanup_evidence_and_other_sampler_hash(self):
        launch, _ = self.fake_launch()
        with self.fast_limits(), launch:
            collector = self.new_collector()
            collector.start()
            broken = self.path / "A1.core.perf.log"
            read_bytes = pathlib.Path.read_bytes
            def read(path):
                if path == broken:
                    raise OSError("injected hash read")
                return read_bytes(path)
            with mock.patch.object(pathlib.Path, "read_bytes", new=read):
                record = collector.finish(None)
        self.assertEqual(record["status"], "FAIL")
        self.assertEqual(record["cleanup"], "reaped; FIFOs removed")
        self.assertIsNone(record["samplers"][0]["raw_sha256"])
        self.assertIn("injected hash read", record["samplers"][0]["error"])
        self.assertEqual(record["samplers"][1]["raw_sha256"], bench.sha256(self.path / "A1.imc.perf.log"))

    def test_runner_persists_collector_record_after_unexpected_finish_exception(self):
        native = self.path / "native"
        native.write_text(
            "#!/usr/bin/env python3\nimport json,sys\n"
            "print(json.dumps({'event':'ready'}),flush=True); sys.stdin.readline()\n"
            "print(json.dumps({'event':'measure_end'}),flush=True); sys.stdin.readline()\n"
            "print(json.dumps({'event':'result','result':" + repr(native_result()) + "}),flush=True)\n")
        native.chmod(0o700)
        launch, _ = self.fake_launch()
        finish = self.perf.PerfCollector.finish
        def fail(collector, result):
            finish(collector, result)
            raise OSError("unexpected finalizer failure")
        def point(pid, mode, phase):
            return dict(pid=pid, phase=phase, monotonic_ns=time.monotonic_ns(), cores={}, tasks={})
        with self.fast_limits(), launch, mock.patch.object(self.perf.PerfCollector, "finish", new=fail), \
                mock.patch.object(bench, "snapshot", side_effect=point), \
                mock.patch.object(bench, "numa_summary", return_value={}):
            with self.assertRaises(RuntimeError):
                bench.run_one(native, "A", 1, self.path, 3, 1, {}, launch_prefix=(), perf_stat=True)
        record = json.loads((self.path / "A1.json").read_text())
        self.assertEqual(record["native_status"], "PASS")
        self.assertTrue(record["result"]["correctness"])
        self.assertEqual(record["perf"]["status"], "FAIL")
        self.assertIn("unexpected finalizer failure", record["perf"]["finalization_error"])
        self.assertTrue(all(item["pid"] and item["argv"] and item["exit_code"] == 0
                            for item in record["perf"]["samplers"]))


class ProcessContractTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = pathlib.Path(self.temp.name)
        self.binary = self.path / "peer"
        self.result = native_result()

    def run_peer(self, suffix="", timeout=10):
        source = ("#!/usr/bin/env python3\nimport json,sys,time\n"
                  "print(json.dumps({'event':'ready'}),flush=True)\nsys.stdin.readline()\n"
                  "print(json.dumps({'event':'measure_end'}),flush=True)\nsys.stdin.readline()\n"
                  "print(json.dumps({'event':'result','result':" + repr(self.result) + "}),flush=True)\n" + suffix)
        self.binary.write_text(source)
        self.binary.chmod(0o700)
        def point(pid, mode, phase):
            return dict(pid=pid, phase=phase, monotonic_ns=time.monotonic_ns(), cores={}, tasks={})
        with mock.patch.object(bench, "snapshot", side_effect=point), \
                mock.patch.object(bench, "numa_summary", return_value={"node_pages": {"N1": 4}}):
            return bench.run_one(self.binary, "A", 1, self.path, timeout, 1, {}, launch_prefix=())

    def test_real_child_protocol_persists_one_result_and_reaps_process(self):
        with mock.patch.object(bench.os, "killpg", wraps=bench.os.killpg) as kill:
            got = self.run_peer()
            kill.assert_not_called()  # A completed/reaped child must never be signalled.
        self.assertEqual(got["exit_code"], 0)
        self.assertEqual(got["numa_at_ready"]["node_pages"], {"N1": 4})
        self.assertNotIn("perf", got)
        self.assertEqual(list(self.path.glob("*.perf.log")), [])
        self.assertEqual(json.loads((self.path / "A1.json").read_text())["result"], self.result)

    def test_duplicate_native_result_fails(self):
        with self.assertRaisesRegex(RuntimeError, "duplicate"):
            self.run_peer("print(json.dumps({'event':'result'}),flush=True)\n")
        self.assertIn("error", json.loads((self.path / "A1.json").read_text()))

    def test_missing_and_malformed_results_fail(self):
        self.result.pop("engine_copy_bytes")
        with self.assertRaisesRegex(RuntimeError, "missing native result"):
            self.run_peer()

    def test_timeout_kills_only_owned_process_group(self):
        sentinel = subprocess.Popen(["/bin/sleep", "10"])
        try:
            with self.assertRaisesRegex(RuntimeError, "wall timeout"):
                self.run_peer("time.sleep(10)\n", timeout=0.2)
            self.assertIsNone(sentinel.poll())
            record = json.loads((self.path / "A1.json").read_text())
            self.assertLess(record["exit_code"], 0)
            self.assertIn("reaped", record["cleanup"])
        finally:
            sentinel.terminate()
            sentinel.wait()


if __name__ == "__main__":
    unittest.main()
