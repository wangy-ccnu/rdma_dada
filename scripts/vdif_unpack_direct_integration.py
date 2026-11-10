"""Small CPU/PSRDADA integration; explicit local executables, no remote access.

Only the server test owner runs live IPC. Portable fixture tests allocate none.
No key-based destruction: reuse creator-bound, fingerprinted object-ID cleanup.
"""
import argparse
import datetime
import hashlib
import json
import os
import re
from pathlib import Path
import secrets
import struct
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.unpack_direct_ipc import LinuxPlatform, ring_footprint, _sync_bytes


def select_worker_cpus(allowed):
    selected=sorted(set(allowed))
    if len(selected)<4:
        raise ValueError('ENV_BLOCKED: four allowed CPUs required for two parser workers')
    return selected[:4]


def payload(group, antenna, payload_bytes=8):
    return bytes((group*32+antenna*8+i) & 255 for i in range(payload_bytes))


def fixture(source, key, groups, case, payload_bytes=8):
    if payload_bytes < 8 or payload_bytes % 8:
        raise ValueError('payload_bytes must be a positive multiple of 8')
    samples=payload_bytes//4
    obs = {
        'schema_version': 1,
        'observation': dict(observation_id='direct-ipc-small', utc_start='2026-01-01-00:16:40',
            duration_seconds='{}.{:012d}'.format(groups*samples*1_000_000//10**12,groups*samples*1_000_000%10**12), station_ids=[10,11],
            first_channel_id=20, nchan=2, npol=1, sample_interval_ps=1_000_000),
        'metadata': dict(telescope='PFT_TEST', bandwidth_hz=2_000_000, center_frequency_hz=1_250_000_000),
        'wire': dict(profile=str(Path(source)/'config/packet_formats/frontend.example-v1.json'), samples_per_packet=samples),
        'blocks': dict(groups_per_block=26, raw_ring_blocks=16, compute_ring_blocks=48, window_blocks=33),
        'rings': dict(raw_key=hex(key), compute_key=hex(key+2), output_key=hex(key+4)),
        'storage': dict(enabled=True, blocks_per_file=2, direct_io=False),
        'receiver': dict(device='mlx5_0', destination_mac='98:03:9b:aa:99:d8', destination_ip='192.0.2.1', destination_port=1000),
        'processing': dict(backend='CUDA', cuda_device=0,
            run_once=case not in ('continuous','second-header-invalid'),
            conversion=dict(scale='0.0078125'), output=dict(sample_format='AUTO'), modules=[]),
    }
    pairs = [(g,a) for g in range(groups) for a in range(2) if not(case=='missing' and g==3)]
    if case=='reordered':
        pairs=[(g,a) for first in range(0,groups,26) for g in reversed(range(first,min(first+26,groups))) for a in (1,0)]
    if case in ('cancel','invalid'):
        pairs = [(g,0) for g in range(52)]
    records = bytearray()
    for g,a in pairs:
        elapsed=g*samples*1_000_000
        second=1000+elapsed//10**12
        frame=(elapsed%10**12)//(samples*1_000_000)
        words = [second,(52<<24)|frame,(31<<24)|((32+payload_bytes)//8),0x80000000|(7<<26)|(10+a),0xff010100,(20<<16)|(2<<8)|1,samples,0]
        records.extend(struct.pack('<8I',*words)+payload(g,a,payload_bytes))
    if case=='invalid':
        records.append(0xff)
    expected = bytearray()
    for first in range(0,groups,26):
        for a in range(2):
            for g in range(first,min(first+26,groups)):
                expected.extend(b'\0'*payload_bytes if case=='missing' and g==3 else payload(g,a,payload_bytes))
    return obs,bytes(records),bytes(expected)


def choose_keys(objects, ipc, candidates=None):
    if candidates is None:
        candidates = (0x100+2*secrets.randbelow(0x7000) for _ in range(100))
    for key in candidates:
        families = []
        for k,n in ((key,16),(key+2,48)):
            families += ring_footprint(dict(key=hex(k),blocks=n,block_bytes=416,header_bytes=4096),ipc)
        if all((r['kind'],r['key']) not in objects for r in families):
            return key
    raise ValueError('ENV_BLOCKED: no wholly absent IPC key family')


def verify_payload(content, expected):
    if len(content)<4096 or content[4096:]!=expected:
        raise ValueError('PRODUCT_FAIL: compact ATFP payload/length mismatch')


def invalid_second_header(header):
    """Keep geometry/capacity intact and break only the bound config identity."""
    match=re.search(br'(?m)^CONFIG_ID ([0-9a-f]{64})\n',header)
    if match is None:
        raise ValueError('HARNESS_FAIL: canonical CONFIG_ID header is required')
    start=match.start(1)
    return header[:start]+(b'0' if header[start:start+1]!=b'0' else b'1')+header[start+1:]


def verify_second_transfer_failure(proof):
    if any(proof.get(field) is not False for field in ('ok','input_eod','eod')):
        raise ValueError('PRODUCT_FAIL: failed second open reused prior transfer EOD')


def verify_copy_evidence(proof,mode,total,payload_bytes,initial=False):
    copy=proof.get('payload_copy')
    if not isinstance(copy,dict) or copy.get('requested_mode')!=mode or copy.get('effective_mode')!=mode:
        raise ValueError('PRODUCT_FAIL: payload_copy mode missing/stale')
    if any(type(copy.get(k)) is not int or not 0<=copy[k]<=2**64-1 for k in ('nt_bytes','cached_bytes','store_fence_count')):
        raise ValueError('PRODUCT_FAIL: payload_copy unsigned fields invalid')
    nt,cached,fences=(copy[k] for k in ('nt_bytes','cached_bytes','store_fence_count'))
    if nt+cached!=total or nt%64 or (nt==0)!=(fences==0) or fences>nt//64 or (mode=='memcpy' and nt):
        raise ValueError('PRODUCT_FAIL: payload_copy byte/fence mismatch')
    if not initial and mode=='non-temporal' and payload_bytes==4096 and (cached or not nt):
        raise ValueError('PRODUCT_FAIL: aligned4096 requires all NT')


def verify_missing_per_second(text, case, transfers):
    rows=[tuple(map(int,row)) for row in re.findall(
        r'VDIF missing per second: second_index=(\d+) vdif_seconds=(\d+) missing=(\d+)',text)]
    expected=[(0,1000,2 if case=='missing' else 0)]*transfers
    if rows!=expected:
        raise ValueError('PRODUCT_FAIL: missing-per-second diagnostics {} != {}'.format(rows,expected))
    return rows


def wait_for(predicate, timeout=20):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        if predicate(): return
        time.sleep(.01)
    raise ValueError('HARNESS_FAIL: scoped watchdog expired')


class Session:
    """Exact retained child handles and creator-bound SysV tokens."""
    def __init__(self,directory,platform,ipc):
        self.directory,self.platform,self.ipc=directory,platform,ipc
        self.processes,self.rings,self.commands=[],[],[]
        self.allocation_uncertain=False
        self.cleanup_errors=[]
        self.stop_events=[]

    def spawn(self,argv,name):
        argv=[str(a) for a in argv]
        log=(self.directory/(name+'.log')).open('xb')
        process=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT)
        self.processes.append((process,log))
        self.commands.append(dict(argv=argv,pid=process.pid,log=name+'.log'))
        return process

    def exited(self,process,expected=0):
        code=process.wait(timeout=20)
        if expected is not None and code!=expected:
            raise ValueError('HARNESS_OR_PRODUCT_FAIL: child exit {}'.format(code))
        return code

    def create_ring(self,binary,ring,name):
        footprint=ring_footprint(ring,self.ipc)
        self.platform.ensure_absent(footprint)
        (self.directory/(name+'.intent.json')).write_text(json.dumps(dict(ring=ring,footprint=footprint)))
        self.allocation_uncertain=True
        process=self.spawn([binary,'-k',format(int(ring['key'],16),'x'),'-b',ring['block_bytes'],
            '-n',ring['blocks'],'-a',ring['header_bytes'],'-r','1'],name)
        self.exited(process)
        report=dict(state='EXITED',returncode=0,identity=dict(pid=process.pid))
        token=self.platform.capture_ring(ring,report,footprint)
        self.rings.append(token)
        self.allocation_uncertain=False
        (self.directory/(name+'.objects.json')).write_text(json.dumps(token))

    def stop(self,process,timeout=3):
        forced=False
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                forced=True
                process.kill()
                process.wait(timeout=3)
        self.stop_events.append(dict(pid=process.pid,forced=forced,returncode=process.returncode))
        return process.returncode

    def cleanup(self):
        gone=True
        for process,log in reversed(self.processes):
            try: self.stop(process)
            except (OSError,subprocess.TimeoutExpired) as error:
                self.cleanup_errors.append(str(error));gone=False
            log.close()
        removed=gone and not self.allocation_uncertain
        if gone:
            for token in reversed(self.rings):
                try:
                    removed=self.platform.remove_ring(token) and removed
                except Exception as error:
                    self.cleanup_errors.append(str(error))
                    removed=False
        return 'CONFIRMED' if removed else 'UNKNOWN'


def run_case(args,root,ipc,mode,case,repetition,copy_mode='memcpy',payload_bytes=8):
    selected_cpus=select_worker_cpus(args.thread_cpus)
    directory=root/('{}-{}-{}-{}-{}'.format(mode,copy_mode,payload_bytes,case,repetition));directory.mkdir(mode=0o700)
    platform=LinuxPlatform({});session=Session(directory,platform,ipc)
    result=dict(case=case,payload_storage=mode,copy_mode=copy_mode,payload_bytes=payload_bytes,repetition=repetition,TEST_RESULT='FAIL',CLEANUP_RESULT='UNKNOWN',
        task='Unpack 48-block direct compute window',source_thread_id=args.source_thread_id,
        purpose='small IPC '+case,created_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        retention='retain input identities and original evidence',stage='preflight',
        thread_cpus=selected_cpus,worker_count=len(selected_cpus)-2)
    try:
        key=choose_keys(platform._objects(),ipc)
        groups=900 if case in ('cancel','invalid') else 64*26 if case=='stall' else 52 if case in ('full','continuous','second-header-invalid') else 27
        obs,records,expected=fixture(args.source,key,groups,case,payload_bytes)
        if case=='reject-plan': obs['blocks']['compute_ring_blocks']=8
        (directory/'observation.json').write_text(json.dumps(obs));(directory/'records.bin').write_bytes(records)
        result['inputs']=dict(observation_sha256=hashlib.sha256((directory/'observation.json').read_bytes()).hexdigest(),
            records_sha256=hashlib.sha256(records).hexdigest(),expected_payload_sha256=hashlib.sha256(expected).hexdigest(),
            key=key,groups=groups,configured_compute_blocks=obs['blocks']['compute_ring_blocks'])
        result['stage']='compile'
        session.exited(session.spawn([args.compiler,'--config',directory/'observation.json','--output-dir',directory/'artifacts'],'compile'))
        rings=json.loads((directory/'artifacts/ring_plan.json').read_text())['rings']
        result['resolved_plan_sha256']=hashlib.sha256((directory/'artifacts/resolved_observation.json').read_bytes()).hexdigest()
        if case=='reject-actual': rings['compute']['blocks']=8
        if case=='reject-plan': rings['compute']['blocks']=48
        result['stage']='exclusive-ring-create'
        for role in ('raw','compute'): session.create_ring(args.dada_db,rings[role],role)
        result['stage']='worker-ready'
        worker=session.spawn([args.worker,'--plan',directory/'artifacts/resolved_observation.json',
            '--payload-storage',mode,'--thread-cpus',','.join(str(c) for c in selected_cpus),
            '--copy-mode',copy_mode,
            '--reorder-horizon-groups','416','--diagnostics','timing','--diagnostics','missing-per-second',
            '--ready-file',directory/'ready.json','--result-json',directory/'worker-result.json'],'worker')
        if case.startswith('reject-'):
            if session.exited(worker,None)==0: raise ValueError('PRODUCT_FAIL: incompatible ring accepted')
            proof=json.loads((directory/'worker-result.json').read_text())
            if proof['ok'] or not proof['storage']['fail_stop_owner_cleanup_required']:
                raise ValueError('PRODUCT_FAIL: rejection reported success')
        else:
            wait_for(lambda:(directory/'ready.json').exists() or worker.poll() is not None)
            ready=json.loads((directory/'ready.json').read_text())
            if ready['payload_storage']!=mode or (mode=='direct-compute-ring' and ready['window_bytes']!=0):
                raise ValueError('PRODUCT_FAIL: incorrect storage/preparation report')
            verify_copy_evidence(ready,copy_mode,0,payload_bytes,initial=True)
            for transfer in range(2 if case in ('continuous','second-header-invalid') else 1):
                result['stage']='transfer-'+str(transfer)
                if case=='second-header-invalid' and transfer==1:
                    header=directory/'second-invalid.header'
                    header.write_bytes(invalid_second_header(
                        (directory/'artifacts/raw.header').read_bytes()))
                    result['second_header_sha256']=hashlib.sha256(header.read_bytes()).hexdigest()
                    sender=session.spawn([args.fixture,'write',format(key,'x'),header,
                        directory/'records.bin','eod'],'sender-second-invalid')
                    session.exited(sender)
                    if session.exited(worker,None)==0:
                        raise ValueError('PRODUCT_FAIL: incompatible second header accepted')
                    proof=json.loads((directory/'worker-result.json').read_text())
                    verify_second_transfer_failure(proof)
                    if 'raw header CONFIG_ID conflicts with configuration' not in (directory/'worker.log').read_text():
                        raise ValueError('PRODUCT_FAIL: second OpenTransfer rejection not observed')
                    result['second_transfer_failure']=dict(
                        ok=proof['ok'],input_eod=proof['input_eod'],eod=proof['eod'],
                        rejected_header=True)
                    continue
                if case not in ('cancel','stall','invalid'):
                    output=directory/('output-'+str(transfer));output.mkdir()
                    reader=session.spawn([args.dada_dbdisk,'-k',format(key+2,'x'),'-D',output,'-s','-W'],'reader-'+str(transfer))
                sender=session.spawn([args.fixture,'write',format(key,'x'),directory/'artifacts/raw.header',
                    directory/'records.bin','hold' if case=='cancel' else 'eod'],'sender-'+str(transfer))
                if case in ('cancel','stall'):
                    snapshots=[]
                    def progress():
                        value=json.loads(subprocess.check_output([str(args.fixture),'snapshot',format(key+2,'x')],timeout=3))
                        snapshots.append(value)
                        return value['next']>=2 if case=='cancel' else value['published']==48
                    wait_for(progress)
                    before=snapshots[-1];worker.terminate()
                    if session.exited(worker,None)==0: raise ValueError('PRODUCT_FAIL: cancellation returned success')
                    after=json.loads(subprocess.check_output([str(args.fixture),'snapshot',format(key+2,'x')],timeout=3))
                    if after['published']!=before['published'] or (case=='cancel' and after['published']!=0):
                        raise ValueError('PRODUCT_FAIL: cancellation published unfinished data')
                    result['cancel_evidence']=dict(before=before,after=after,snapshot='signal_exit_no_result_expected')
                elif case=='invalid':
                    session.exited(sender)
                    if session.exited(worker,None)==0: raise ValueError('PRODUCT_FAIL: malformed block accepted')
                    proof=json.loads((directory/'worker-result.json').read_text())
                    if proof['ok'] or not proof['storage']['direct_ownership_uncertain'] or proof['storage']['direct_active_reservations']<2:
                        raise ValueError('PRODUCT_FAIL: pending ownership hidden')
                    snapshot=json.loads(subprocess.check_output([str(args.fixture),'snapshot',format(key+2,'x')],timeout=3))
                    if snapshot['published']!=0:
                        raise ValueError('PRODUCT_FAIL: malformed transfer published unfinished data')
                    result['failure_snapshot']=snapshot
                else:
                    session.exited(sender);session.exited(reader)
                    files=list(output.glob('*.dada'))
                    if len(files)!=1: raise ValueError('PRODUCT_FAIL: unexpected output file set')
                    verify_payload(files[0].read_bytes(),expected)
                    if case=='second-header-invalid':
                        result['first_transfer']=dict(reader_returncode=reader.returncode,
                            payload_verified=True,
                            payload_sha256=hashlib.sha256(files[0].read_bytes()[4096:]).hexdigest())
                    if case not in ('continuous','second-header-invalid'):
                        session.exited(worker)
                        proof=json.loads((directory/'worker-result.json').read_text())
                        if not proof['ok'] or not proof['input_eod'] or not proof['eod']:
                            raise ValueError('PRODUCT_FAIL: missing clean EOD')
                        verify_copy_evidence(proof,copy_mode,len(records)//(32+payload_bytes)*payload_bytes,payload_bytes)
                        if mode=='direct-compute-ring' and (proof['storage']['direct_active_reservations'] or proof['storage']['direct_ownership_uncertain']):
                            raise ValueError('PRODUCT_FAIL: successful EOD retains ownership')
            if case=='continuous': session.stop(worker)
            if case not in ('cancel','stall','invalid'):
                result['missing_per_second']=verify_missing_per_second(
                    (directory/'worker.log').read_text(),case,2 if case=='continuous' else 1)
        result['TEST_RESULT']='PASS';result['stage']='complete'
    except Exception as error:
        result['error']='{}: {}'.format(type(error).__name__,error)
        result['failure_class']='ENV_BLOCKED' if 'ENV_BLOCKED' in str(error) else 'PRODUCT_FAIL' if 'PRODUCT_FAIL' in str(error) else 'HARNESS_FAIL'
    finally:
        result['CLEANUP_RESULT']=session.cleanup();result['commands']=session.commands
        result['cleanup_errors']=session.cleanup_errors
        result['stop_events']=session.stop_events
        result['evidence_sha256']={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in directory.glob('*.log')}
        (directory/'run.json').write_text(json.dumps(result,indent=2))
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ('worker','compiler','fixture','probe','dada-db','dada-dbdisk','source','output-dir'):
        parser.add_argument('--'+name,type=Path,required=True)
    parser.add_argument('--source-thread-id',required=True)
    parser.add_argument('--copy-modes',nargs='+',choices=('memcpy','non-temporal'),default=['memcpy'])
    parser.add_argument('--payload-bytes',nargs='+',type=int,default=[8])
    parser.add_argument('--cases',nargs='+',choices=('full','partial','missing','continuous','second-header-invalid','reordered','reject-actual','reject-plan','cancel','invalid','stall'))
    parser.add_argument('--repetitions',type=int,default=3);args=parser.parse_args()
    if sys.platform!='linux': print('SKIP/NOT_RUN: real PSRDADA integration requires Linux');return 77
    if not 1<=args.repetitions<=10: parser.error('repetitions must be 1..10')
    allowed_cpus=sorted(os.sched_getaffinity(0))
    try:
        args.thread_cpus=select_worker_cpus(allowed_cpus)
    except ValueError as error:
        print(json.dumps(dict(TEST_RESULT='ENV_BLOCKED',CLEANUP_RESULT='NOT_STARTED',
            error=str(error),allowed_cpus=allowed_cpus,thread_cpus=[],worker_count=0)))
        return 1
    for name in ('worker','compiler','fixture','probe','dada_db','dada_dbdisk'):
        path=getattr(args,name).resolve(strict=True)
        if not os.access(path,os.X_OK): raise ValueError('ENV_BLOCKED: executable unavailable '+str(path))
        setattr(args,name,path)
    value=json.loads(subprocess.check_output([str(args.probe)],timeout=5))
    ipc=dict(max_readers=value['readers'],header_buffers=value['transfers'],exclusive_create=True)
    if value['key_bytes']!=4 or value['sync_bytes']!=_sync_bytes(ipc): raise ValueError('ENV_BLOCKED: IPC ABI mismatch')
    args.output_dir.mkdir(parents=True,exist_ok=True)
    root=args.output_dir/('direct-ipc-'+secrets.token_hex(8));root.mkdir(mode=0o700)
    manifest=dict(task='Unpack 48-block direct compute window',source_thread_id=args.source_thread_id,
        implementation_source_commit='8bdcb0105f406e5701e480276f6e45a07cbd5b77',
        coordinator_thread_id='019fbaf1-006f-7970-8566-5d3d51086698',purpose='small CPU/PSRDADA integration',
        created_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),retention='retain run.json/logs; no directory deletion',ipc=ipc,
        allowed_cpus=allowed_cpus,thread_cpus=args.thread_cpus,worker_count=len(args.thread_cpus)-2,
        binaries={n:dict(path=str(getattr(args,n)),sha256=hashlib.sha256(getattr(args,n).read_bytes()).hexdigest())
            for n in ('worker','compiler','fixture','probe','dada_db','dada_dbdisk')},runs=[])
    (root/'suite.json').write_text(json.dumps(manifest,indent=2))
    # These actual worker CLI checks precede all ring allocation.
    cli=[]
    for options,accepted in (([],True),(['--payload-storage','window-copy'],True),
        (['--payload-storage','direct-compute-ring'],True),(['--payload-storage','unknown'],False),
        (['--payload-storage','direct-compute-ring','--payload-storage','window-copy'],False),
        (['--payload-storage'],False),(['--copy-mode','memcpy'],True),
        (['--payload-storage','direct-compute-ring','--copy-mode','non-temporal'],True),
        (['--copy-mode','unknown'],False),(['--copy-mode'],False),
        (['--copy-mode','memcpy','--copy-mode','non-temporal'],False)):
        command=[str(args.worker),'--plan',str(root/'absent.json')]+options
        checked=subprocess.run(command,capture_output=True,text=True,timeout=5)
        cli.append(dict(argv=command,returncode=checked.returncode,stdout=checked.stdout,stderr=checked.stderr))
        usage='Usage:' in checked.stderr
        if checked.returncode!=1 or usage==accepted:
            manifest['CLI_RESULT']='FAIL';manifest['cli']=cli
            (root/'suite.json').write_text(json.dumps(manifest,indent=2));return 1
    # Invalid scope must be rejected even before the nonexistent plan is read,
    # so these probes cannot reach HDU connections or allocate rings.
    command=[str(args.worker),'--plan',str(root/'absent.json'),'--copy-mode','non-temporal']
    checked=subprocess.run(command,capture_output=True,text=True,timeout=5)
    cli.append(dict(argv=command,returncode=checked.returncode,stdout=checked.stdout,stderr=checked.stderr))
    if checked.returncode!=1 or 'non-temporal requires direct-compute-ring' not in checked.stderr:
        manifest['CLI_RESULT']='FAIL';manifest['cli']=cli
        (root/'suite.json').write_text(json.dumps(manifest,indent=2));return 1
    manifest['CLI_RESULT']='PASS';manifest['cli']=cli
    (root/'suite.json').write_text(json.dumps(manifest,indent=2))
    if any(size<8 or size%8 for size in args.payload_bytes): parser.error('payload bytes must be positive multiples of 8')
    for repetition in range(1,args.repetitions+1):
        for mode in ('window-copy','direct-compute-ring'):
            cases=('full','partial','missing','continuous','second-header-invalid')+(('reject-actual','reject-plan','cancel','invalid','stall') if mode=='direct-compute-ring' else ())
            for copy_mode in args.copy_modes:
                if copy_mode=='non-temporal' and mode!='direct-compute-ring': continue
                for size in args.payload_bytes:
                    for case in args.cases or cases:
                        if mode!='direct-compute-ring' and case in ('reject-actual','reject-plan','cancel','invalid','stall'): continue
                        result=run_case(args,root,ipc,mode,case,repetition,copy_mode,size);manifest['runs'].append(result)
                        (root/'suite.json').write_text(json.dumps(manifest,indent=2))
                        if result['TEST_RESULT']!='PASS' or result['CLEANUP_RESULT']!='CONFIRMED': print(root/'suite.json');return 1
    print(root/'suite.json');return 0


if __name__=='__main__': sys.exit(main())
