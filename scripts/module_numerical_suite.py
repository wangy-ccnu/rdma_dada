#!/usr/bin/env python3
"""Run, validate, catalog, and promote compact numerical module suites."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import pathlib
import platform
import re
import shutil
import socket
import subprocess
import tempfile
from datetime import datetime, timezone


HEX64 = re.compile(r"^[0-9a-f]{64}$")
SAFE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
EXPECTED_COVERAGE = {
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
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def atomic_write_json(path, value):
    path = pathlib.Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(
        prefix=".%s." % path.name, dir=str(path.parent)
    )
    try:
        with os.fdopen(descriptor, "w") as stream:
            json.dump(value, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, str(path))
    except Exception:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def write_manifest(root):
    root = pathlib.Path(root)
    lines = []
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root).as_posix()
        if (
            not path.is_file()
            or relative in {"MANIFEST.sha256", "origin.json"}
        ):
            continue
        lines.append("%s  %s\n" % (sha256_file(path), relative))
    (root / "MANIFEST.sha256").write_text("".join(lines))


def parse_manifest(root):
    root = pathlib.Path(root).resolve()
    manifest = root / "MANIFEST.sha256"
    if not manifest.is_file() or manifest.is_symlink():
        raise ValueError("suite manifest is missing or unsafe")
    entries = {}
    for line_number, line in enumerate(manifest.read_text().splitlines(), 1):
        if not line:
            continue
        match = re.fullmatch(r"([0-9a-f]{64})  (.+)", line)
        if not match:
            raise ValueError("malformed manifest line %d" % line_number)
        digest, relative_text = match.groups()
        relative = pathlib.PurePosixPath(relative_text)
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("unsafe manifest path: %s" % relative_text)
        if relative_text in entries or relative_text == "MANIFEST.sha256":
            raise ValueError("duplicate manifest path: %s" % relative_text)
        path = root.joinpath(*relative.parts)
        if not path.is_file() or path.is_symlink():
            raise ValueError("manifest path is missing or unsafe: %s" % relative_text)
        if sha256_file(path) != digest:
            raise ValueError("manifest SHA256 mismatch: %s" % relative_text)
        entries[relative_text] = digest
    actual = {
        path.relative_to(root).as_posix()
        for path in root.rglob("*")
        if path.is_file()
        and path.relative_to(root).as_posix()
        not in {"MANIFEST.sha256", "origin.json"}
    }
    if actual != set(entries):
        raise ValueError("manifest file set mismatch")
    return entries


def load_object(path):
    value = json.loads(pathlib.Path(path).read_text())
    if not isinstance(value, dict):
        raise ValueError("JSON artifact must contain an object: %s" % path)
    return value


def _source_manifest_entries(path):
    entries = {}
    for line_number, line in enumerate(pathlib.Path(path).read_text().splitlines(), 1):
        if not line:
            continue
        match = re.fullmatch(r"([0-9a-f]{64})  \./(.+)", line)
        if not match:
            raise ValueError("malformed source manifest line %d" % line_number)
        digest, relative = match.groups()
        if ".." in pathlib.PurePosixPath(relative).parts or relative in entries:
            raise ValueError("unsafe source manifest path: %s" % relative)
        entries[relative] = digest
    if not entries:
        raise ValueError("source manifest has no entries")
    return entries


def verify_source_manifest(path):
    path = pathlib.Path(path).resolve()
    entries = _source_manifest_entries(path)
    candidates = [pathlib.Path.cwd().resolve()]
    candidates.extend(parent.resolve() for parent in path.parents)
    seen = set()
    for root in candidates:
        if root in seen:
            continue
        seen.add(root)
        if all((root / relative).is_file() for relative in entries):
            mismatches = [
                relative for relative, digest in entries.items()
                if sha256_file(root / relative) != digest
            ]
            if mismatches:
                continue
            return root, entries
    raise ValueError("source manifest cannot be verified against a project root")


def _command_output(argv):
    executable = shutil.which(argv[0]) if not pathlib.Path(argv[0]).is_absolute() else argv[0]
    if not executable or not pathlib.Path(executable).is_file():
        return None
    completed = subprocess.run(
        [executable] + list(argv[1:]), text=True, capture_output=True
    )
    text = (completed.stdout + completed.stderr).strip()
    return {"argv": [executable] + list(argv[1:]),
            "returncode": completed.returncode, "output": text}


def _cmake_cache_value(build_dir, name):
    cache = pathlib.Path(build_dir) / "CMakeCache.txt"
    if not cache.is_file():
        return None
    prefix = name + ":"
    for line in cache.read_text(errors="replace").splitlines():
        if line.startswith(prefix) and "=" in line:
            return line.split("=", 1)[1]
    return None


def load_suite_config(path):
    value = load_object(path)
    if value.get("schema_version") != 1 or value.get("repetitions") != 3:
        raise ValueError("module suite requires schema version 1 and three repetitions")
    tests = value.get("tests")
    if not isinstance(tests, list) or len(tests) != 10:
        raise ValueError("module suite must contain ten module/backend tests")
    observed = set()
    names = set()
    for item in tests:
        if not isinstance(item, dict):
            raise ValueError("module suite test must be an object")
        name = item.get("ctest_name")
        pair = (item.get("module"), item.get("backend"))
        if not isinstance(name, str) or not name or name in names:
            raise ValueError("invalid or duplicate CTest name")
        names.add(name)
        observed.add(pair)
    if observed != EXPECTED_COVERAGE:
        raise ValueError("module/backend coverage is incomplete or duplicated")
    return value


def resolve_ctest_commands(ctest, build_dir):
    completed = subprocess.run(
        [str(ctest), "--test-dir", str(build_dir), "--show-only=json-v1"],
        text=True, capture_output=True,
    )
    if completed.returncode != 0:
        raise ValueError("CTest discovery failed: %s" % completed.stderr.strip())
    document = json.loads(completed.stdout)
    rows = document.get("tests")
    if not isinstance(rows, list):
        raise ValueError("CTest discovery returned no tests")
    commands = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        name = row.get("name")
        command = row.get("command")
        if isinstance(name, str) and isinstance(command, list) and command:
            commands[name] = [str(item) for item in command]
    return commands


def validate_evidence(value, expected_module=None, expected_backend=None):
    if value.get("schema_version") != 1:
        raise ValueError("numerical evidence schema_version must be 1")
    module = value.get("module")
    backend = value.get("backend")
    if expected_module is not None and module != expected_module:
        raise ValueError("numerical evidence module mismatch")
    if expected_backend is not None and backend != expected_backend:
        raise ValueError("numerical evidence backend mismatch")
    if value.get("test_result") != "PASS":
        raise ValueError("numerical evidence did not pass")
    cases = value.get("cases")
    if not isinstance(cases, list) or not cases:
        raise ValueError("numerical evidence has no cases")
    for case in cases:
        if not isinstance(case, dict) or not isinstance(case.get("case_id"), str):
            raise ValueError("numerical evidence case is invalid")
        for tensor_name in ("input", "output"):
            tensor = case.get(tensor_name)
            if not isinstance(tensor, dict):
                raise ValueError("numerical case has no %s tensor" % tensor_name)
            shape = tensor.get("shape")
            if (
                not isinstance(tensor.get("order"), str)
                or not isinstance(tensor.get("sample_format"), str)
                or not isinstance(shape, list)
                or not shape
                or any(not isinstance(item, int) or item <= 0 for item in shape)
                or not isinstance(tensor.get("bytes"), int)
                or tensor["bytes"] <= 0
            ):
                raise ValueError("numerical tensor metadata is incomplete")
        for field in (
            "absolute_tolerance", "relative_tolerance", "max_absolute",
            "max_relative",
        ):
            number = case.get(field)
            if not isinstance(number, (int, float)) or not math.isfinite(number):
                raise ValueError("numerical case has invalid %s" % field)
        if case["absolute_tolerance"] <= 0 or case["relative_tolerance"] <= 0:
            raise ValueError("numerical tolerances must be positive")
        if case["max_absolute"] > case["absolute_tolerance"]:
            raise ValueError("maximum absolute error exceeds tolerance")
        if case["max_relative"] > case["relative_tolerance"]:
            raise ValueError("maximum relative error exceeds tolerance")
        if case.get("nan_count") != 0 or case.get("inf_count") != 0:
            raise ValueError("numerical evidence contains NaN or Inf")
        integration = case.get("integration")
        if integration is not None:
            if (
                not isinstance(integration, dict)
                or integration.get("operation") not in {"SUM", "MEAN"}
                or not isinstance(integration.get("length"), int)
                or integration["length"] <= 0
            ):
                raise ValueError("numerical integration evidence is invalid")
        derived = case.get("derived_reference")
        if derived is not None:
            if not isinstance(derived, dict) or not isinstance(
                derived.get("products"), list
            ):
                raise ValueError("derived numerical evidence is invalid")
            errors = derived.get("errors")
            if not isinstance(errors, dict):
                raise ValueError("derived numerical errors are missing")
            for field in ("max_absolute", "max_relative"):
                number = errors.get(field)
                if not isinstance(number, (int, float)) or not math.isfinite(number):
                    raise ValueError("derived numerical error is invalid")
            if errors["max_absolute"] > case["absolute_tolerance"]:
                raise ValueError("derived absolute error exceeds tolerance")
            if errors["max_relative"] > case["relative_tolerance"]:
                raise ValueError("derived relative error exceeds tolerance")
            if errors.get("nan_count") != 0 or errors.get("inf_count") != 0:
                raise ValueError("derived evidence contains NaN or Inf")
    if module == "time_integrate":
        operations = {
            case.get("integration", {}).get("operation")
            for case in cases
            if isinstance(case.get("integration"), dict)
        }
        if operations != {"SUM", "MEAN"}:
            raise ValueError("time integration evidence must cover SUM and MEAN")
    if module == "stokes":
        required_products = ["AA", "BB", "AB_REAL", "AB_IMAG"]
        required_derived = ["I", "Q", "U", "V"]
        if not any(
            case.get("output", {}).get("products") == required_products
            and case.get("derived_reference", {}).get("products")
            == required_derived
            for case in cases
        ):
            raise ValueError(
                "stokes evidence must cover coherency products and derived I/Q/U/V"
            )
    return value


def _preflight(ctest, build_dir, suite_config, suite_config_path, source_manifest):
    project_root, source_entries = verify_source_manifest(source_manifest)
    commands = resolve_ctest_commands(ctest, build_dir)
    required = suite_config["tests"]
    missing = [item["ctest_name"] for item in required
               if item["ctest_name"] not in commands]
    if missing:
        raise ValueError("required CTest registrations are missing: %s" % ", ".join(missing))
    command_rows = []
    for item in required:
        command = commands[item["ctest_name"]]
        executable = pathlib.Path(command[0])
        if not executable.is_file() or not os.access(str(executable), os.X_OK):
            raise ValueError("required test executable is missing: %s" % executable)
        command_rows.append({
            "ctest_name": item["ctest_name"],
            "module": item["module"],
            "backend": item["backend"],
            "argv": command,
            "binary_sha256": sha256_file(executable),
            "dynamic_libraries": _command_output(["ldd", str(executable)]),
        })
    cxx_compiler = _cmake_cache_value(build_dir, "CMAKE_CXX_COMPILER")
    cuda_compiler = _cmake_cache_value(build_dir, "CMAKE_CUDA_COMPILER")
    return {
        "schema_version": 1,
        "created_utc": utc_now(),
        "project_root": str(project_root),
        "source_manifest_path": str(pathlib.Path(source_manifest).resolve()),
        "source_manifest_sha256": sha256_file(source_manifest),
        "source_file_count": len(source_entries),
        "suite_config_path": str(pathlib.Path(suite_config_path).resolve()),
        "suite_config_sha256": sha256_file(suite_config_path),
        "ctest_path": str(pathlib.Path(ctest).resolve()),
        "ctest_sha256": sha256_file(ctest),
        "build_dir": str(pathlib.Path(build_dir).resolve()),
        "host": {
            "hostname": socket.gethostname(),
            "platform": platform.platform(),
            "python": platform.python_version(),
        },
        "toolchain": {
            "ctest": _command_output([str(ctest), "--version"]),
            "cxx_compiler": (
                _command_output([cxx_compiler, "--version"])
                if cxx_compiler else None
            ),
            "cuda_compiler": (
                _command_output([cuda_compiler, "--version"])
                if cuda_compiler else None
            ),
        },
        "cuda": {
            "nvcc": _command_output(["nvcc", "--version"]),
            "nvidia_smi": _command_output([
                "nvidia-smi", "--query-gpu=name,driver_version,pci.bus_id",
                "--format=csv,noheader",
            ]),
        },
        "tests": command_rows,
    }


def run_suite(args):
    suite_id = args.suite_id
    if not SAFE_ID.fullmatch(suite_id):
        raise ValueError("unsafe suite id")
    result_root = pathlib.Path(args.result_root).resolve()
    suite = result_root / suite_id
    if suite.exists():
        raise ValueError("destination suite already exists")
    suite_config_path = pathlib.Path(args.suite_config).resolve()
    config = load_suite_config(suite_config_path)
    preflight = _preflight(
        pathlib.Path(args.ctest).resolve(), pathlib.Path(args.build_dir).resolve(),
        config, suite_config_path, pathlib.Path(args.source_manifest).resolve(),
    )
    (suite / "runs").mkdir(parents=True)
    atomic_write_json(suite / "preflight.json", preflight)
    run_rows = []
    suite_result = "PASS"
    first_failure = None
    for repetition in range(1, config["repetitions"] + 1):
        run_id = "measured-%02d" % repetition
        started = utc_now()
        test_rows = []
        evidence_lines = []
        run_result = "PASS"
        run_failure = None
        with tempfile.TemporaryDirectory(prefix="module-numerical-") as temporary:
            temp_root = pathlib.Path(temporary)
            for spec, resolved in zip(config["tests"], preflight["tests"]):
                evidence_path = temp_root / (spec["ctest_name"] + ".json")
                argv = list(resolved["argv"]) + ["--result-json", str(evidence_path)]
                test_started = utc_now()
                completed = subprocess.run(
                    argv, cwd=str(pathlib.Path(args.build_dir).resolve()),
                    text=True, capture_output=True,
                )
                row = {
                    "ctest_name": spec["ctest_name"],
                    "module": spec["module"],
                    "backend": spec["backend"],
                    "argv": argv,
                    "binary_sha256": resolved["binary_sha256"],
                    "started_utc": test_started,
                    "ended_utc": utc_now(),
                    "returncode": completed.returncode,
                }
                try:
                    if completed.returncode != 0:
                        raise RuntimeError(
                            "test returned %d: %s" % (
                                completed.returncode,
                                (completed.stderr or completed.stdout).strip(),
                            )
                        )
                    if not evidence_path.is_file():
                        run_result = "HARNESS_FAIL"
                        raise ValueError("test did not write numerical evidence")
                    evidence = validate_evidence(
                        load_object(evidence_path), spec["module"], spec["backend"]
                    )
                    row["evidence"] = evidence
                    evidence_lines.append(canonical_json({
                        "ctest_name": spec["ctest_name"], "evidence": evidence,
                    }))
                except RuntimeError as error:
                    run_result = "PRODUCT_FAIL"
                    run_failure = {
                        "stage": "NUMERICAL_TEST", "classification": run_result,
                        "ctest_name": spec["ctest_name"], "message": str(error),
                    }
                except (ValueError, json.JSONDecodeError) as error:
                    if run_result == "PASS":
                        run_result = (
                            "PRODUCT_FAIL" if evidence_path.is_file()
                            else "HARNESS_FAIL"
                        )
                    run_failure = {
                        "stage": "EVIDENCE_VALIDATION",
                        "classification": run_result,
                        "ctest_name": spec["ctest_name"], "message": str(error),
                    }
                test_rows.append(row)
                if run_failure is not None:
                    break
        evidence_text = "\n".join(evidence_lines) + ("\n" if evidence_lines else "")
        evidence_path = suite / "runs" / (run_id + ".evidence.log")
        evidence_path.write_text(evidence_text)
        run = {
            "schema_version": 1,
            "run_id": run_id,
            "started_utc": started,
            "ended_utc": utc_now(),
            "source_manifest_sha256": preflight["source_manifest_sha256"],
            "tests": test_rows,
            "TEST_RESULT": run_result,
            "failure": run_failure,
            "evidence_file": evidence_path.name,
            "evidence_sha256": sha256_file(evidence_path),
            "cleanup": {"CLEANUP_RESULT": "PASS"},
        }
        atomic_write_json(suite / "runs" / (run_id + ".json"), run)
        run_rows.append({
            "run_id": run_id,
            "result_path": "runs/%s.json" % run_id,
            "TEST_RESULT": run_result,
            "CLEANUP_RESULT": "PASS",
        })
        if run_result != "PASS":
            suite_result = run_result
            first_failure = dict(run_failure)
            first_failure["run_id"] = run_id
            break
    summary = {
        "schema_version": 1,
        "suite_id": suite_id,
        "created_utc": preflight["created_utc"],
        "required_repetitions": config["repetitions"],
        "completed_repetitions": len(run_rows),
        "module_backend_count": len(EXPECTED_COVERAGE),
        "coverage": [
            {"module": module, "backend": backend}
            for module, backend in sorted(EXPECTED_COVERAGE)
        ],
        "source_manifest_sha256": preflight["source_manifest_sha256"],
        "runs": run_rows,
        "TEST_RESULT": suite_result,
        "first_failure": first_failure,
        "cleanup": {"CLEANUP_RESULT": "PASS"},
    }
    atomic_write_json(suite / "summary.json", summary)
    write_manifest(suite)
    validate_suite(suite)
    print(str(suite))
    return 0 if suite_result == "PASS" else 1


def validate_suite(path):
    suite = pathlib.Path(path).resolve()
    if not suite.is_dir() or suite.is_symlink() or not SAFE_ID.fullmatch(suite.name):
        raise ValueError("suite path is invalid")
    for required in ("preflight.json", "summary.json", "MANIFEST.sha256"):
        if not (suite / required).is_file():
            raise ValueError("suite is missing %s" % required)
    parse_manifest(suite)
    preflight = load_object(suite / "preflight.json")
    summary = load_object(suite / "summary.json")
    if summary.get("suite_id") != suite.name:
        raise ValueError("summary suite_id mismatch")
    if summary.get("source_manifest_sha256") != preflight.get("source_manifest_sha256"):
        raise ValueError("suite source identity mismatch")
    rows = summary.get("runs")
    if not isinstance(rows, list) or len(rows) != summary.get("completed_repetitions"):
        raise ValueError("summary repetition count mismatch")
    if summary.get("TEST_RESULT") == "PASS" and len(rows) != 3:
        raise ValueError("passing suite must contain three repetitions")
    for row in rows:
        run_id = row.get("run_id")
        if not isinstance(run_id, str) or not re.fullmatch(r"measured-0[1-3]", run_id):
            raise ValueError("invalid run id")
        run_path = suite / "runs" / (run_id + ".json")
        log_path = suite / "runs" / (run_id + ".evidence.log")
        run = load_object(run_path)
        if run.get("TEST_RESULT") != row.get("TEST_RESULT"):
            raise ValueError("run result mismatch")
        if run.get("cleanup", {}).get("CLEANUP_RESULT") != "PASS":
            raise ValueError("run cleanup did not pass")
        if sha256_file(log_path) != run.get("evidence_sha256"):
            raise ValueError("run evidence SHA256 mismatch")
        for test in run.get("tests", []):
            if "evidence" in test:
                validate_evidence(
                    test["evidence"], test.get("module"), test.get("backend")
                )
        if run.get("TEST_RESULT") == "PASS" and len(run.get("tests", [])) != 10:
            raise ValueError("passing repetition must contain ten tests")
    return summary


def catalog_entry(suite):
    suite = pathlib.Path(suite).resolve()
    summary = validate_suite(suite)
    preflight = load_object(suite / "preflight.json")
    binaries = {
        item["ctest_name"]: item["binary_sha256"]
        for item in preflight.get("tests", [])
    }
    return {
        "suite_id": summary["suite_id"],
        "test_result": summary["TEST_RESULT"],
        "cleanup_result": summary["cleanup"]["CLEANUP_RESULT"],
        "required_repetitions": summary["required_repetitions"],
        "completed_repetitions": summary["completed_repetitions"],
        "module_backend_count": summary["module_backend_count"],
        "coverage": summary["coverage"],
        "source_manifest_sha256": summary["source_manifest_sha256"],
        "binary_sha256": binaries,
        "summary_sha256": sha256_file(suite / "summary.json"),
        "suite_manifest_sha256": sha256_file(suite / "MANIFEST.sha256"),
        "result_path": "module-suites/%s" % suite.name,
    }


def rebuild_catalog(results_root):
    results_root = pathlib.Path(results_root).resolve()
    suites_root = results_root / "module-suites"
    suites = []
    if suites_root.is_dir():
        for path in sorted(suites_root.iterdir()):
            if path.is_dir():
                suites.append(catalog_entry(path))
    atomic_write_json(results_root / "module-catalog.json", {
        "schema_version": 1, "generated_utc": utc_now(),
        "suite_count": len(suites), "suites": suites,
    })


def import_suite(args):
    source = pathlib.Path(args.suite).resolve()
    validate_suite(source)
    results_root = pathlib.Path(args.results_root).resolve()
    target = results_root / "module-suites" / source.name
    if target.exists():
        if sha256_file(target / "MANIFEST.sha256") != sha256_file(source / "MANIFEST.sha256"):
            raise ValueError("conflicting suite id")
    else:
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary_root = target.parent / (".import-" + source.name)
        temporary = temporary_root / source.name
        if temporary_root.exists():
            shutil.rmtree(str(temporary_root))
        temporary_root.mkdir(parents=True)
        shutil.copytree(str(source), str(temporary))
        atomic_write_json(temporary / "origin.json", {
            "schema_version": 1, "suite_id": source.name,
            "source_host": args.source_host,
            "remote_suite_root": args.remote_suite_root,
            "imported_utc": utc_now(),
        })
        validate_suite(temporary)
        os.replace(str(temporary), str(target))
        temporary_root.rmdir()
    rebuild_catalog(results_root)
    print(str(target))
    return 0


def query_catalog(args):
    catalog = load_object(pathlib.Path(args.results_root) / "module-catalog.json")
    matches = [item for item in catalog.get("suites", [])
               if item.get("suite_id") == args.suite_id]
    if len(matches) != 1:
        raise ValueError("suite query did not resolve exactly one result")
    if args.format == "paths":
        print(str(pathlib.Path(args.results_root).resolve() /
                  "module-suites" / args.suite_id))
    else:
        print(json.dumps(matches[0], indent=2, sort_keys=True))
    return 0


def promote_suite(args):
    suite = pathlib.Path(args.suite).resolve()
    entry = catalog_entry(suite)
    if (
        entry["test_result"] != "PASS"
        or entry["cleanup_result"] != "PASS"
        or entry["required_repetitions"] != 3
        or entry["completed_repetitions"] != 3
    ):
        raise ValueError("only a complete three-repetition PASS may be promoted")
    index_path = pathlib.Path(args.accepted_index).resolve()
    if index_path.exists():
        index = load_object(index_path)
    else:
        index = {"schema_version": 1, "results": []}
    results = index.get("results")
    if index.get("schema_version") != 1 or not isinstance(results, list):
        raise ValueError("accepted module index is invalid")
    matches = [item for item in results if item.get("suite_id") == entry["suite_id"]]
    if matches:
        comparable = dict(matches[0])
        comparable.pop("promoted_utc", None)
        if comparable != entry:
            raise ValueError("accepted module index contains a conflicting suite")
    if not matches:
        accepted_entry = dict(entry)
        accepted_entry["promoted_utc"] = utc_now()
        results.append(accepted_entry)
        results.sort(key=lambda item: item["suite_id"])
    atomic_write_json(index_path, index)
    print(str(index_path))
    return 0


def make_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    run = subparsers.add_parser("run")
    run.add_argument("--ctest", type=pathlib.Path, required=True)
    run.add_argument("--build-dir", type=pathlib.Path, required=True)
    run.add_argument("--suite-config", type=pathlib.Path, required=True)
    run.add_argument("--source-manifest", type=pathlib.Path, required=True)
    run.add_argument("--result-root", type=pathlib.Path, required=True)
    run.add_argument("--suite-id", required=True)
    run.set_defaults(handler=run_suite)
    validate = subparsers.add_parser("validate")
    validate.add_argument("--suite", type=pathlib.Path, required=True)
    validate.set_defaults(handler=lambda args: (validate_suite(args.suite), 0)[1])
    importer = subparsers.add_parser("import")
    importer.add_argument("--suite", type=pathlib.Path, required=True)
    importer.add_argument("--results-root", type=pathlib.Path, required=True)
    importer.add_argument("--source-host", required=True)
    importer.add_argument("--remote-suite-root", required=True)
    importer.set_defaults(handler=import_suite)
    query = subparsers.add_parser("query")
    query.add_argument("--results-root", type=pathlib.Path, required=True)
    query.add_argument("--suite-id", required=True)
    query.add_argument("--format", choices=("json", "paths"), default="json")
    query.set_defaults(handler=query_catalog)
    promote = subparsers.add_parser("promote")
    promote.add_argument("--suite", type=pathlib.Path, required=True)
    promote.add_argument("--accepted-index", type=pathlib.Path, required=True)
    promote.set_defaults(handler=promote_suite)
    return parser


def main():
    args = make_parser().parse_args()
    try:
        return args.handler(args)
    except (OSError, ValueError, json.JSONDecodeError) as error:
        print("ERROR: %s" % error, file=os.sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
