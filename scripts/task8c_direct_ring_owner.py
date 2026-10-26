"""Direct-only Task 8C ownership adapter; reuse the installed Linux IPC boundary.

The bundle supplies an explicit mirrored source root and validated build probe.
Tests replace both IPC removal calls; this module never destroys by key.
"""
import hashlib
import json
from pathlib import Path
import subprocess
import sys


def write_json(path, value):
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')
    temporary.replace(path)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def prepare(directory, config, platform, ipc):
    from scripts.multiserver.pipeline_runtime import ring_footprint
    journal_path = directory / 'direct-ring-prepare.json'
    if journal_path.exists() or any(directory.glob('*-ring.attempted')):
        raise ValueError('fresh direct allocation directory required')
    journal = dict(schema_version=1, state='UNKNOWN', tokens={}, error=None)
    write_json(journal_path, journal)
    try:
        footprints = {role: ring_footprint(ring, ipc) for role, ring in config['rings'].items()}
        for footprint in footprints.values():
            platform.ensure_absent(footprint)
        for role, ring in config['rings'].items():
            platform.ensure_absent(footprints[role])
            write_json(directory / (role + '-ring.intent.json'),
                       dict(ring=ring, footprint=footprints[role]))
            (directory / (role + '-ring.attempted')).touch()
            command = config['commands'][role]
            with (directory / (role + '-ring.log')).open('xb') as log:
                process = subprocess.Popen(
                    [sys.executable, str(directory / 'supervise.py'),
                     str(directory / (role + '-ring.exit'))] + command,
                    stdout=log, stderr=subprocess.STDOUT)
                (directory / (role + '-ring.pid')).write_text(str(process.pid) + '\n')
                try:
                    code = process.wait(timeout=120)
                except BaseException:
                    process.terminate()  # The retained supervisor forwards to its exact child.
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        pass  # UNKNOWN; never infer creator ownership or destroy by key.
                    raise
            record = json.loads((directory / (role + '-ring.process.json')).read_text())
            if (code != 0 or record.get('state') != 'EXITED' or record.get('returncode') != 0
                    or type(record.get('pid')) is not int or record['pid'] <= 0
                    or record.get('argv') != command):
                raise ValueError(role + ' allocator did not authoritatively exit0')
            token = platform.capture_ring(
                ring, dict(state='EXITED', returncode=0, identity=dict(pid=record['pid'])),
                footprints[role])
            token_path = directory / (role + '-ring.objects.json')
            write_json(token_path, token)
            journal['tokens'][role] = dict(sha256=sha(token_path), pid=record['pid'])
            write_json(journal_path, journal)
        journal['state'] = 'CONFIRMED'
    except Exception as error:
        journal['error'] = str(error)
    write_json(journal_path, journal)
    return journal


def stop_evidence(directory, config, stop_status):
    roles = ('receiver', 'worker', 'reader')
    launched = (directory / 'pipeline-start.attempted').exists()
    proof = dict(schema_version=1, state='CONFIRMED', launch_attempted=launched,
                 supervisor_stop_status=stop_status, processes={}, errors=[])
    if stop_status:
        proof['errors'].append('supervisor stop failed or required SIGKILL')
    present = any((directory / (role + suffix)).exists()
                  for role in roles for suffix in ('.pid', '.child.pid', '.process.json', '.exit'))
    if not launched:
        if present:
            proof['errors'].append('pipeline lifecycle exists without this run launch intent')
    else:
        commands = config.get('process_commands', {})
        for role in roles:
            files = {}
            proof['processes'][role] = dict(files=files, expected_argv=commands.get(role))
            try:
                for suffix in ('.pid', '.child.pid', '.process.json', '.exit'):
                    files[role + suffix] = (directory / (role + suffix)).read_text()
                record = json.loads(files[role + '.process.json'])
                supervisor_pid = int(files[role + '.pid'])
                child_pid = int(files[role + '.child.pid'])
                exit_code = int(files[role + '.exit'])
                expected_argv = commands.get(role)
                if (not isinstance(record, dict) or type(record.get('schema_version')) is not int
                        or record['schema_version'] != 1 or record.get('role') != role
                        or record.get('state') != 'EXITED'
                        or type(record.get('pid')) is not int or record['pid'] != child_pid or child_pid <= 0
                        or type(record.get('supervisor_pid')) is not int
                        or record['supervisor_pid'] != supervisor_pid or supervisor_pid <= 0
                        or not isinstance(expected_argv, list) or not expected_argv
                        or record.get('argv') != expected_argv
                        or type(record.get('returncode')) is not int
                        or record['returncode'] != exit_code or not 0 <= exit_code <= 255
                        or type(record.get('elapsed_ns')) is not int or record['elapsed_ns'] <= 0
                        or not isinstance(record.get('started_utc'), str) or not record['started_utc']
                        or not isinstance(record.get('ended_utc'), str) or not record['ended_utc']):
                    raise ValueError('missing final wait4 evidence or inconsistent child binding')
            except (OSError, ValueError, TypeError, KeyError) as error:
                proof['errors'].append(role + ': ' + str(error))
    if proof['errors']:
        proof['state'] = 'UNKNOWN'
    write_json(directory / 'direct-stop-proof.json', proof)
    return proof


def cleanup(directory, config, platform, stop_status=0):
    result = dict(schema_version=1, state='CONFIRMED', removed_keys=[], errors=[])
    stopped = stop_evidence(directory, config, stop_status)
    result['stop_proof_sha256'] = sha(directory / 'direct-stop-proof.json')
    if stopped['state'] != 'CONFIRMED':
        result.update(state='UNKNOWN', errors=['pipeline child stop is unconfirmed'] + stopped['errors'])
    else:
        journal_path = directory / 'direct-ring-prepare.json'
        journal = json.loads(journal_path.read_text()) if journal_path.exists() else {}
        for role, ring in reversed(list(config['rings'].items())):
            attempted = (directory / (role + '-ring.attempted')).exists()
            token_path = directory / (role + '-ring.objects.json')
            if not attempted and not token_path.exists():
                continue
            try:
                proof = journal.get('tokens', {}).get(role)
                if not attempted or not proof or not token_path.is_file() or sha(token_path) != proof['sha256']:
                    raise ValueError('creator capture is incomplete')
                token = json.loads(token_path.read_text())
                if token['ring'] != ring or token['identity']['pid'] != proof['pid']:
                    raise ValueError('creator token binding mismatch')
                if not platform.remove_ring(token):
                    raise ValueError('captured object fingerprint changed or removal unconfirmed')
                result['removed_keys'].append(format(int(ring['key'], 16), '04x'))
            except Exception as error:
                result['state'] = 'UNKNOWN'
                result['errors'].append(role + ': ' + str(error))
    write_json(directory / 'direct-ring-cleanup.json', result)
    return result


def verify_layout(value):
    from scripts.multiserver.pipeline_runtime import _sync_bytes
    if (type(value) is not dict or set(value) != {'readers', 'transfers', 'sync_bytes', 'key_bytes'}
            or any(type(n) is not int or n <= 0 for n in value.values())
            or value['readers'] > 64 or value['transfers'] > 64):
        raise ValueError('ENV_BLOCKED: invalid native IPC ABI report')
    ipc = dict(max_readers=value['readers'], header_buffers=value['transfers'], exclusive_create=True)
    if value['key_bytes'] != 4 or value['sync_bytes'] != _sync_bytes(ipc):
        raise ValueError('ENV_BLOCKED: IPC ABI mismatch')
    return ipc


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    action, directory = argv[0], Path(argv[1])
    try:
        if action not in ('prepare', 'cleanup'):
            raise ValueError('unknown direct ownership action')
        config = json.loads((directory / 'direct-ring-config.json').read_text())
        source = Path(config['source_root']).resolve(strict=True)
        if not Path(config['source_root']).is_absolute() or sys.platform != 'linux':
            raise ValueError('ENV_BLOCKED: explicit mirrored Linux source root required')
        sys.path.insert(0, str(source))
        from scripts.multiserver import pipeline_runtime
        if Path(pipeline_runtime.__file__).resolve() != source / 'scripts/multiserver/pipeline_runtime.py':
            raise ValueError('ENV_BLOCKED: ownership runtime source root mismatch')
        layout_path = directory / 'ipc-layout.json'
        if action == 'prepare':
            probe = Path(config['probe']).resolve(strict=True)
            output = subprocess.check_output([str(probe)], timeout=5)
            native = json.loads(output)
            ipc = verify_layout(native)
            write_json(layout_path, dict(probe=str(probe), probe_sha256=sha(probe), layout=native))
            result = prepare(directory, config, pipeline_runtime.LinuxPlatform({}), ipc)
        else:
            if any(directory.glob('*-ring.attempted')):
                verify_layout(json.loads(layout_path.read_text())['layout'])
            result = cleanup(directory, config, pipeline_runtime.LinuxPlatform({}),
                             int(argv[2]) if len(argv) > 2 else 0)
    except Exception as error:
        result = dict(schema_version=1, state='UNKNOWN', error=str(error), removed_keys=[])
        name = 'direct-ring-cleanup.json' if action == 'cleanup' else 'direct-ring-prepare-error.json'
        write_json(directory / name, result)
    print(json.dumps(result, sort_keys=True))
    return 0 if result['state'] == 'CONFIRMED' else 1


if __name__ == '__main__':
    raise SystemExit(main())
