#!/usr/bin/env python3
"""Tests for the compact Chapter 3 numerical module suite."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import textwrap
import unittest
from typing import Optional


ROOT = pathlib.Path(__file__).resolve().parents[1]
RUNNER = ROOT / "scripts" / "module_numerical_suite.py"
RUNNER_SPEC = importlib.util.spec_from_file_location(
    "module_numerical_suite", str(RUNNER)
)
RUNNER_MODULE = importlib.util.module_from_spec(RUNNER_SPEC)
RUNNER_SPEC.loader.exec_module(RUNNER_MODULE)


MODULE_BACKENDS = [
    ("complex_convert", "CPU_REFERENCE"),
    ("complex_convert", "CUDA"),
    ("beamform", "CPU_REFERENCE"),
    ("beamform", "CUDA"),
    ("power", "CPU_REFERENCE"),
    ("power", "CUDA"),
    ("stokes", "CPU_REFERENCE"),
    ("stokes", "CUDA"),
    ("time_integrate", "CPU_REFERENCE"),
    ("time_integrate", "CUDA"),
]


def sha256_file(path: pathlib.Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_executable(path: pathlib.Path, body: str) -> None:
    path.write_text(body)
    path.chmod(0o755)


def make_fixture(root: pathlib.Path, fail_test: Optional[str] = None):
    project = root / "project"
    build = root / "build"
    result_root = root / "results"
    project.mkdir()
    build.mkdir()
    (project / "config" / "testing").mkdir(parents=True)
    source = project / "source.txt"
    source.write_text("fixture source\n")
    manifest = project / "config" / "testing" / "source.sha256"
    manifest.write_text(f"{sha256_file(source)}  ./source.txt\n")

    tests = []
    ctest_rows = []
    for index, (module, backend) in enumerate(MODULE_BACKENDS):
        name = f"{module}_{backend.lower()}_evidence"
        executable = build / name
        should_fail = name == fail_test
        evidence = {
            "schema_version": 1,
            "module": module,
            "backend": backend,
            "cases": [{
                "case_id": "known-values",
                "input": {
                    "order": "TFPB",
                    "sample_format": "CF32",
                    "shape": [2, 2, 2, 2],
                    "bytes": 128,
                },
                "output": {
                    "order": "TFPB",
                    "sample_format": "F32",
                    "shape": [2, 2, 2, 2],
                    "bytes": 64,
                },
                "absolute_tolerance": 1e-5,
                "relative_tolerance": 1e-5,
                "max_absolute": 0.0 if not should_fail else 1.0,
                "max_relative": 0.0,
                "nan_count": 0,
                "inf_count": 0,
            }],
            "test_result": "PASS",
        }
        if module == "time_integrate":
            mean_case = evidence["cases"][0]
            mean_case["integration"] = {"operation": "MEAN", "length": 2}
            sum_case = json.loads(json.dumps(mean_case))
            sum_case["case_id"] = "known-sum-values"
            sum_case["integration"] = {"operation": "SUM", "length": 2}
            evidence["cases"].append(sum_case)
        if module == "stokes":
            case = evidence["cases"][0]
            case["output"]["products"] = [
                "AA", "BB", "AB_REAL", "AB_IMAG",
            ]
            case["derived_reference"] = {
                "products": ["I", "Q", "U", "V"],
                "shape": [2, 2, 2, 4],
                "errors": {
                    "max_absolute": 0.0,
                    "max_relative": 0.0,
                    "nan_count": 0,
                    "inf_count": 0,
                },
            }
        body = textwrap.dedent(
            f"""\
            #!{sys.executable}
            import json
            import pathlib
            import sys
            if '--result-json' not in sys.argv:
                raise SystemExit(2)
            output = pathlib.Path(sys.argv[sys.argv.index('--result-json') + 1])
            output.write_text(json.dumps({evidence!r}, sort_keys=True) + '\\n')
            """
        )
        write_executable(executable, body)
        tests.append({
            "ctest_name": name,
            "module": module,
            "backend": backend,
        })
        ctest_rows.append({
            "name": name,
            "command": [str(executable)],
            "properties": [],
            "backtrace": index,
        })

    suite_config = project / "config" / "testing" / "module-suite.json"
    suite_config.write_text(json.dumps({
        "schema_version": 1,
        "repetitions": 3,
        "tests": tests,
    }) + "\n")
    fake_ctest = root / "ctest"
    ctest_document = {"kind": "ctestInfo", "version": {"major": 1},
                      "tests": ctest_rows}
    write_executable(fake_ctest, textwrap.dedent(
        f"""\
        #!{sys.executable}
        import json
        print(json.dumps({ctest_document!r}))
        """
    ))
    return project, build, result_root, manifest, suite_config, fake_ctest


class ModuleNumericalSuiteTest(unittest.TestCase):
    def run_cli(self, *args, check=True):
        completed = subprocess.run(
            [sys.executable, str(RUNNER), *map(str, args)],
            cwd=str(ROOT), text=True, capture_output=True,
        )
        if check and completed.returncode != 0:
            self.fail(
                f"command failed ({completed.returncode}): "
                f"{completed.stdout}\n{completed.stderr}"
            )
        return completed

    def test_run_writes_three_complete_compact_repetitions(self):
        with tempfile.TemporaryDirectory() as directory:
            base = pathlib.Path(directory)
            project, build, results, manifest, config, ctest = make_fixture(base)
            suite_id = "module-numerical-fixture"
            self.run_cli(
                "run", "--ctest", ctest, "--build-dir", build,
                "--suite-config", config, "--source-manifest", manifest,
                "--result-root", results, "--suite-id", suite_id,
            )
            suite = results / suite_id
            summary = json.loads((suite / "summary.json").read_text())
            run = json.loads((suite / "runs" / "measured-01.json").read_text())
            self.assertEqual(summary["required_repetitions"], 3)
            self.assertEqual(summary["completed_repetitions"], 3)
            self.assertEqual(summary["TEST_RESULT"], "PASS")
            self.assertEqual(run["source_manifest_sha256"], sha256_file(manifest))
            self.assertEqual(len(run["tests"]), 10)
            self.assertIn("binary_sha256", run["tests"][0])
            self.assertEqual(run["cleanup"]["CLEANUP_RESULT"], "PASS")
            self.assertTrue((suite / "MANIFEST.sha256").is_file())
            self.run_cli("validate", "--suite", suite)

    def test_run_stops_after_first_numerical_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            base = pathlib.Path(directory)
            failing = "power_cuda_evidence"
            project, build, results, manifest, config, ctest = make_fixture(
                base, fail_test=failing
            )
            completed = self.run_cli(
                "run", "--ctest", ctest, "--build-dir", build,
                "--suite-config", config, "--source-manifest", manifest,
                "--result-root", results, "--suite-id", "failed-suite",
                check=False,
            )
            self.assertEqual(completed.returncode, 1)
            suite = results / "failed-suite"
            summary = json.loads((suite / "summary.json").read_text())
            self.assertEqual(summary["TEST_RESULT"], "PRODUCT_FAIL")
            self.assertEqual(summary["completed_repetitions"], 1)
            self.assertEqual(len(list((suite / "runs").glob("*.json"))), 1)
            self.assertEqual(summary["cleanup"]["CLEANUP_RESULT"], "PASS")

    def test_evidence_rejects_nonfinite_and_out_of_tolerance_results(self):
        evidence = {
            "schema_version": 1,
            "module": "power",
            "backend": "CUDA",
            "test_result": "PASS",
            "cases": [{
                "case_id": "invalid",
                "input": {
                    "order": "TFPB", "sample_format": "CF32",
                    "shape": [1], "bytes": 8,
                },
                "output": {
                    "order": "TFPB", "sample_format": "F32",
                    "shape": [1], "bytes": 4,
                },
                "absolute_tolerance": 1e-5,
                "relative_tolerance": 1e-5,
                "max_absolute": 1e-4,
                "max_relative": 0.0,
                "nan_count": 0,
                "inf_count": 0,
            }],
        }
        with self.assertRaisesRegex(ValueError, "exceeds tolerance"):
            RUNNER_MODULE.validate_evidence(evidence, "power", "CUDA")
        evidence["cases"][0]["max_absolute"] = float("nan")
        with self.assertRaisesRegex(ValueError, "invalid max_absolute"):
            RUNNER_MODULE.validate_evidence(evidence, "power", "CUDA")

    def test_config_rejects_incomplete_module_backend_coverage(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "suite.json"
            path.write_text(json.dumps({
                "schema_version": 1,
                "repetitions": 3,
                "tests": [{
                    "ctest_name": "power_cpu",
                    "module": "power",
                    "backend": "CPU_REFERENCE",
                }],
            }))
            with self.assertRaisesRegex(ValueError, "ten module/backend"):
                RUNNER_MODULE.load_suite_config(path)

    def test_evidence_rejects_incomplete_module_specific_contract(self):
        with tempfile.TemporaryDirectory() as directory:
            base = pathlib.Path(directory)
            _, _, results, manifest, config, ctest = make_fixture(base)
            suite_config = json.loads(config.read_text())
            time_test = next(
                item for item in suite_config["tests"]
                if item["module"] == "time_integrate"
                and item["backend"] == "CPU_REFERENCE"
            )
            executable = pathlib.Path(
                next(
                    row["command"][0]
                    for row in json.loads(
                        subprocess.run(
                            [str(ctest)], text=True, capture_output=True, check=True
                        ).stdout
                    )["tests"]
                    if row["name"] == time_test["ctest_name"]
                )
            )
            text = executable.read_text()
            executable.write_text(text.replace(
                "'operation': 'SUM'", "'operation': 'MEAN'"
            ))
            executable.chmod(0o755)
            completed = self.run_cli(
                "run", "--ctest", ctest,
                "--build-dir", base / "build",
                "--suite-config", config,
                "--source-manifest", manifest,
                "--result-root", results,
                "--suite-id", "incomplete-contract",
                check=False,
            )
            self.assertEqual(completed.returncode, 1)
            summary = json.loads(
                (results / "incomplete-contract" / "summary.json").read_text()
            )
            self.assertEqual(summary["TEST_RESULT"], "PRODUCT_FAIL")

    def test_import_query_and_promote_are_idempotent(self):
        with tempfile.TemporaryDirectory() as directory:
            base = pathlib.Path(directory)
            project, build, results, manifest, config, ctest = make_fixture(base)
            self.run_cli(
                "run", "--ctest", ctest, "--build-dir", build,
                "--suite-config", config, "--source-manifest", manifest,
                "--result-root", results, "--suite-id", "accepted-suite",
            )
            source = results / "accepted-suite"
            catalog = base / "catalog"
            accepted = base / "accepted-module-results.json"
            for _ in range(2):
                self.run_cli(
                    "import", "--suite", source, "--results-root", catalog,
                    "--source-host", "qths1",
                    "--remote-suite-root", "/remote/accepted-suite",
                )
                self.run_cli(
                    "promote", "--suite",
                    catalog / "module-suites" / source.name,
                    "--accepted-index", accepted,
                )
            query = self.run_cli(
                "query", "--results-root", catalog,
                "--suite-id", "accepted-suite", "--format", "json",
            )
            value = json.loads(query.stdout)
            index = json.loads(accepted.read_text())
            self.assertEqual(value["suite_id"], "accepted-suite")
            self.assertEqual(value["module_backend_count"], 10)
            self.assertEqual(len(index["results"]), 1)
            self.assertIn("promoted_utc", index["results"][0])


if __name__ == "__main__":
    unittest.main()
