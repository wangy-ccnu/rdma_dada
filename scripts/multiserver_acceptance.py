#!/usr/bin/env python3
"""Bounded MS-07 functional acceptance on HF (Python 3.8, standard library).

Usage: python3 -B scripts/multiserver_acceptance.py --suite /absolute/suite.json
       --output /feature/results/campaign [--resume] [--normal-only]
       [--normal-repetitions 2 3] [--continue-packet-loss] [--experiment /absolute/experiment.json]

Only the production ObservationController dispatches pipeline lifecycle commands.
The fixed tests/fixtures/multiserver_acceptance_peer.py owns finite senders and
reads receiver evidence. Endpoints/deployments are trusted operator inputs; no
client argv, shell, PID kill, paper runner or dynamically imported plugin exists.

Suite v1: suite_id, identity {source_revision,source_manifest_sha256,build_id},
endpoints (SSHHostAdapter map), ssh_path, transport_timeout_seconds,
poll_interval_seconds, case_timeout_seconds, cleanup_timeout_seconds, cases.
Each case has name and exactly three repetitions, each {run_id,bundle_path,
global_path}. Paths refer to preinstalled immutable bundles on HF. All run IDs
must also be preinstalled on the receiver's SINGLE shared host journal/deployment.
Optional fixture_endpoints maps trusted SSH peer IDs to endpoint maps; peer config
is selected only by endpoint deployment_path. Every peer echoes identity/run/case.
No fixture means UNSUPPORTED, never dry-run READY or PASS. runtime_failure requires the trusted fixed FaultPipelineRuntime in the host daemon;
sender failure is never treated as that case.
Its expected target comes from the pinned host deployment, never participant
order. Success requires that exact failed owner, a matching fixed fault.json and
authoritative GPU SIGKILL ledger exit, plus completion of every healthy peer.

All schedules are fixed in the bundles and sender configs, with sufficient future
UTC reservation for sequential cases. No rescheduling changes immutable inputs.
Only formal observation-window packets are sent; pre-start readiness does not
include preparation traffic. prepare_rollback repetitions additionally declare
prepare_failure={server_id,gpu_id,expected_error:'BUNDLE_MANIFEST'} and require a
private, preinstalled independent negative-copy identity sidecar on the host.
An exclusive campaign lock serializes callers. append-only events persist intent
BEFORE effects. --resume reuses final evidence, reconciles and stops unfinished
runs, and NEVER replays prepare/start/sender arm/injection. It marks interrupted
verification INCOMPLETE; a new campaign is required to measure that case again.
Cleanup facts cannot overwrite TEST_RESULT or first_failure. Failed cleanup stops
new cases. Evidence and controller DBs are retained, never deleted by the runner.
Failure evidence separates PRODUCT_FAIL, INPUT_FAIL, HARNESS_FAIL and ENV_BLOCKED;
the summary preserves the first failure and counts every classification. Sender
health is queried between bounded controller requests; any authoritative sender
failure stops the whole observation, unlike an isolated GPU runtime failure.
Explicit normal NT packet-loss continuation requires complete native evidence
and clean cleanup; affected runs and the summary remain FAIL. A selected subset
never establishes independent three-repetition acceptance.
"""
import argparse
import copy
import datetime
import fcntl
import hashlib
import ipaddress
import json
import math
import os
from pathlib import Path
from decimal import Decimal
import re
import sys
import time
import tempfile

try:
    from .multiserver.controller import ObservationController, ControllerError
    from .multiserver.transport import SSHHostAdapter, _decode
    from .multiserver.pipeline_runtime import validate_unpack_evidence, validate_gpu_registration, direct_memory_budget
    from .multiserver.pipeline_runtime import _manifest
except ImportError:
    from multiserver.controller import ObservationController, ControllerError
    from multiserver.transport import SSHHostAdapter, _decode
    from multiserver.pipeline_runtime import validate_unpack_evidence, validate_gpu_registration, direct_memory_budget
    from multiserver.pipeline_runtime import _manifest

CASES = ('single', 'samehost_equal', 'samehost_extra', 'all_ready', 'prepare_rollback',
         'finite_eod', 'manual_graceful', 'manual_force', 'runtime_failure', 'disconnect_reconnect')
P3_CAMPAIGN = 'p3-four-instance-functional-v1'
P3_30G_SUITE = 'p3-four-instance-30g-a125-v1'
P3_NT_SUITE = 'p3-four-instance-30g-a125-direct-nt-v1'
P3_NORMAL_NT_SUITE = 'p3-four-instance-30g-a125-direct-nt-normal-v1'
P3_QTHS1_NT_SUITE = 'p3-qths1-two-instance-a125-direct-nt-60s-v1'
NT_SUITES = (P3_NT_SUITE, P3_NORMAL_NT_SUITE, P3_QTHS1_NT_SUITE)
EXPERIMENT_CAMPAIGN = 'multiserver-experiment-normal-v1'
EXPERIMENT_SENDERS = ('qtpulsar1','qtpulsar2')
EXPERIMENT_PACKET = 512
EXPERIMENT_BLOCK = 16384
EXPERIMENT_INTEGRATION = 128
EXPERIMENT_SLOT = 120
EXPERIMENT_LIFECYCLE_MARGIN = 30
EXPERIMENT_MAX_RATE_TOLERANCE_PPM = 20000
EXPERIMENT_RINGS = dict(raw=8,compute=48,output=48)
EXPERIMENT_EXECUTION = dict(worker_count=2,cuda_mode='STAGED_PIPELINE',cuda_slots=2,polling='BUSY',
    receiver_poll_batch=32,unpack_window_blocks=27,unpack_queue_capacity=64,
    unpack_reorder_horizon_groups=416)
UTC_FORMAT = '%Y-%m-%d-%H:%M:%S'
PS_PER_SECOND = 10**12
P3_CASES = ('all_ready','prepare_rollback','manual_graceful','manual_force',
            'runtime_failure','disconnect_reconnect')
LIMIT = 1024 * 1024


FAILURE_CLASSES=('PRODUCT_FAIL','INPUT_FAIL','HARNESS_FAIL','ENV_BLOCKED')


class AcceptanceFailure(ValueError):
    def __init__(self,classification,detail):
        if classification not in FAILURE_CLASSES:
            raise ValueError('invalid acceptance failure classification')
        self.classification=classification
        super().__init__(detail)


class SenderFailure(AcceptanceFailure):
    """A configured input sender failed while the transfer was active."""
    def __init__(self,detail):
        super().__init__('INPUT_FAIL',detail)


class PacketLossFailure(AcceptanceFailure):
    """Only packet deficits remain after complete normal-run evidence validation."""
    def __init__(self,losses):
        super().__init__('PRODUCT_FAIL','normal observation packet loss: '+json.dumps(losses,sort_keys=True))


def normal_repetition_selection(value):
    if value is None:return [1,2,3]
    if (type(value) is not list or not value or
            any(type(n) is not int or n not in (1,2,3) for n in value) or
            value!=sorted(set(value))):
        raise ValueError('normal repetitions must be an increasing nonempty subset of 1 2 3')
    return list(value)


def failure_result(classification):
    return 'FAIL' if classification=='PRODUCT_FAIL' else classification


class RecordingAdapter:
    """Observe the controller's dispatches without changing order or commands."""
    def __init__(self,runner):
        self.runner=runner

    def send(self,key,command):
        report=self.runner.adapter.send(key,command)
        entry=dict(instance=list(key),command=copy.deepcopy(command),report=copy.deepcopy(report))
        self.runner._host_trace.append(entry)
        self.runner._event('host_report',**entry)
        return report


def canonical(value):
    return (json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=True,
                       allow_nan=False)+'\n').encode('utf-8')


def read_json(path,limit=LIMIT):
    with Path(path).open('rb') as stream:
        raw=stream.read(limit+1)
    if len(raw)>limit:
        raise ValueError('JSON exceeds acceptance limit')
    return _decode(raw)


def _absolute(value):
    if type(value) is not str or not os.path.isabs(value) or '\x00' in value:
        raise ValueError('absolute installed path required')
    return value


def _fields(value,fields):
    return type(value) is dict and set(value)==set(fields.split())


def _digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def _sha256(value):
    return type(value) is str and re.fullmatch('[0-9a-f]{64}',value) is not None


def _ceil(n,d):
    return (n+d-1)//d


def experiment_duration(experiment):
    requested=experiment['duration_seconds']
    interval=experiment['sample_interval_ps']
    if (type(requested) is not str or not re.fullmatch(r'(?:0|[1-9][0-9]{0,2})(?:\.[0-9]{1,12})?',requested)
            or type(interval) is not int or interval<=0):
        raise ValueError('experiment duration/interval must use decimal seconds and positive integer picoseconds')
    requested_ps=int(Decimal(requested)*PS_PER_SECOND)
    period=EXPERIMENT_PACKET*interval
    groups=_ceil(requested_ps,period)
    effective_ps=groups*period
    if not 0<effective_ps<=(EXPERIMENT_SLOT-EXPERIMENT_LIFECYCLE_MARGIN)*PS_PER_SECOND:
        raise ValueError('experiment duration must leave at least 30s in its 120s lifecycle slot after packet alignment')
    if (PS_PER_SECOND-1)//period>=2**24:
        raise ValueError('experiment cadence exceeds the Project VDIF frame range')
    effective=format(Decimal(effective_ps)/PS_PER_SECOND,'f')
    return dict(requested_seconds=requested,effective_seconds=effective,alignment='ceil_to_packet_group',
        padding_samples=groups*EXPERIMENT_PACKET-_ceil(requested_ps,interval))


def experiment_window_end(utc,effective):
    whole,fraction=divmod(int(Decimal(effective)*PS_PER_SECOND),PS_PER_SECOND)
    suffix=('.'+str(fraction).zfill(12).rstrip('0')) if fraction else ''
    return (utc+datetime.timedelta(seconds=whole)).strftime('%Y-%m-%dT%H:%M:%S')+suffix+'Z'


def load_experiment(value):
    experiment=copy.deepcopy(value) if isinstance(value,dict) else read_json(value)
    if (not _fields(experiment,'schema_version experiment_id duration_seconds sample_interval_ps rate_tolerance_ppm receiver_wr_num station_ids channels assignments')
            or type(experiment['schema_version']) is not int or experiment['schema_version']!=1 or
            type(experiment['experiment_id']) is not str or
            not re.fullmatch('[A-Za-z0-9_-]{1,48}',experiment['experiment_id'])):
        raise ValueError('invalid experiment schema, fields or ID')
    experiment_duration(experiment)
    sample_rate,remainder=divmod(PS_PER_SECOND,experiment['sample_interval_ps'])
    if remainder:
        raise ValueError('experiment cadence requires a whole sample count per second for the native headers')
    tolerance=experiment['rate_tolerance_ppm']
    if type(tolerance) is not int or not 0<=tolerance<=EXPERIMENT_MAX_RATE_TOLERANCE_PPM:
        raise ValueError('experiment rate_tolerance_ppm must be an integer from 0 through 20000')
    stations=experiment['station_ids']
    if (type(stations) is not list or len(stations)<2 or
            any(type(s) is not int or not 0<=s<=65535 for s in stations) or stations!=sorted(set(stations))):
        raise ValueError('experiment requires strictly increasing uint16 Station IDs for both senders')
    depth=experiment['receiver_wr_num']
    if (type(depth) is not int or not EXPERIMENT_EXECUTION['receiver_poll_batch']<=depth<=
            (EXPERIMENT_BLOCK//EXPERIMENT_PACKET)*len(stations)):
        raise ValueError('experiment receiver_wr_num must cover a poll batch and not exceed records per raw block')
    channels=experiment['channels']
    if (not _fields(channels,'first_channel_id first_center_frequency_hz channel_spacing_hz') or
            any(type(n) is not int or n<=0 for field,n in channels.items() if field!='first_channel_id') or
            type(channels['first_channel_id']) is not int or not 0<=channels['first_channel_id']<=65535):
        raise ValueError('invalid experiment channel axis')
    assignments=experiment['assignments'];seen=set()
    if type(assignments) is not list or not assignments:
        raise ValueError('experiment requires one or more explicit receiver placements')
    for a in assignments:
        if (not _fields(a,'server_id gpu_id nchan deployment') or type(a['server_id']) is not str or
                not re.fullmatch('[A-Za-z0-9_-]{1,48}',a['server_id']) or a['server_id'] in EXPERIMENT_SENDERS or
                type(a['gpu_id']) is not int or a['gpu_id']<0 or type(a['nchan']) is not int or not 1<=a['nchan']<=255):
            raise ValueError('invalid experiment receiver/GPU identity or channel count')
        key=(a['server_id'],a['gpu_id'])
        if key in seen:raise ValueError('duplicate experiment receiver/GPU')
        seen.add(key)
        # P1/B2 Power has 2 F32 values per channel per input sample. The native
        # pipeline requires BYTES_PER_SECOND to divide exactly through MEAN128.
        if sample_rate*a['nchan']*2*4%EXPERIMENT_INTEGRATION:
            raise ValueError('experiment cadence/width cannot express a whole-byte Power MEAN128 output rate')
        p=a['deployment']
        if (not _fields(p,'cpu numa rings destination_port reservation') or
                not _fields(p['cpu'],'receiver unpack gpu sink control workers') or
                not _fields(p['numa'],'receiver unpack gpu sink control workers') or
                not _fields(p['rings'],'raw_key compute_key output_key') or
                not _fields(p['reservation'],'host_ram_bytes gpu_vram_bytes') or
                type(p['destination_port']) is not int or not 1<=p['destination_port']<=65535):
            raise ValueError('explicit experiment CPU/NUMA/IPC/destination port/memory deployment required')
    if channels['first_channel_id']+sum(a['nchan'] for a in assignments)>65536:
        raise ValueError('experiment channel coverage exceeds uint16 IDs')
    canonical(experiment)
    return experiment


def experiment_channels(experiment):
    first=experiment['channels']['first_channel_id'];rows=[]
    for a in experiment['assignments']:
        host=a['server_id'];gpu=a['gpu_id'];width=a['nchan']
        rows.append(dict(server_id=host,gpu_id=gpu,first_channel_id=first,nchan=width,
                         deployment_profile=host+'-gpu'+str(gpu)))
        first+=width
    return dict(experiment['channels'],nchan=first-experiment['channels']['first_channel_id']),rows


def experiment_flow(placement,link):
    host=placement['server_id']
    return dict(interface=link['interface'],physical_port='{}-{}-port{}'.format(host,link['device'],link['verbs_port']),
        match=dict(destination_ip=link['ip'],destination_port=placement['deployment']['destination_port'],protocol='UDP'))


def experiment_packet_geometry(observation,channels):
    groups=int(Decimal(observation['duration_seconds'])*PS_PER_SECOND)//(EXPERIMENT_PACKET*observation['sample_interval_ps'])
    samples=groups*EXPERIMENT_PACKET
    record_bytes=32+EXPERIMENT_PACKET*channels*2
    stations=len(observation['station_ids'])
    blocks=dict(raw=EXPERIMENT_BLOCK//EXPERIMENT_PACKET*stations*record_bytes,
        compute=EXPERIMENT_BLOCK*channels*stations*2,output=EXPERIMENT_BLOCK//EXPERIMENT_INTEGRATION*channels*2*4)
    return groups,samples,record_bytes,blocks


def experiment_target_bps(record_bytes,station_count,interval_ps):
    return _ceil(record_bytes*station_count*8*PS_PER_SECOND,EXPERIMENT_PACKET*interval_ps)


def experiment_sender(observation,assignment,sender_index,destination_index,links):
    stations=observation['station_ids'];mid=_ceil(len(stations),2)
    ids=(stations[:mid],stations[mid:])[sender_index]
    groups,_,record_bytes,_=experiment_packet_geometry(observation,assignment['nchan'])
    interval=observation['sample_interval_ps']
    bps=experiment_target_bps(record_bytes,len(ids),interval)
    link=links['receivers'][assignment['server_id']]
    utc=datetime.datetime.strptime(observation['utc_start'],UTC_FORMAT)
    epoch=(utc.year-2000)*2+(utc.month>6)
    if not 0<=epoch<=63:raise ValueError('experiment UTC exceeds Project VDIF reference epoch range')
    epoch_start=datetime.datetime(utc.year,1 if utc.month<=6 else 7,1)
    return dict(schema_version=3,
        source=dict(ip=links['senders'][EXPERIMENT_SENDERS[sender_index]],port=41000+destination_index),
        destination=dict(ip=link['ip'],port=assignment['deployment']['destination_port'],path_mtu=link['mtu']),
        station=dict(station_ids=ids),
        packet=dict(first_channel_id=assignment['first_channel_id'],nchan=assignment['nchan'],npol=1,
                    nsamp_per_packet=EXPERIMENT_PACKET,component_bits=8,sample_interval_ps=str(interval)),
        time=dict(reference_epoch=epoch,start_seconds=int((utc-epoch_start).total_seconds()),
                  group_count=groups,mode='PACED',start_utc=observation['utc_start']),
        # Config serialization emits this exact decimal as a JSON number, not a string/float.
        transmit=dict(target_gbps=format(Decimal(bps)/10**9,'f'),batch_packets=16,payload_mode='REPEAT_TEMPLATE'),
        faults=dict(drop_groups=[],duplicate_groups=[],invalid_header_groups=[]))


def experiment_sender_bytes(config):
    number=config['transmit']['target_gbps']
    if not re.fullmatch(r'[0-9]+(?:\.[0-9]{1,9})?',number):raise ValueError('invalid exact sender decimal rate')
    return canonical(config).replace(b'"target_gbps":"'+number.encode('ascii')+b'"',
                                    b'"target_gbps":'+number.encode('ascii'),1)


def load_suite(value):
    suite=read_json(value) if not isinstance(value,dict) else copy.deepcopy(value)
    canonical(suite)
    fields={'schema_version','suite_id','identity','endpoints','ssh_path','transport_timeout_seconds',
            'poll_interval_seconds','case_timeout_seconds','cleanup_timeout_seconds','cases'}
    version=suite.get('schema_version')
    if version in (2,3):fields|={'campaign_id','required_cases'}
    if version==3:fields|={'experiment_sha256','phase0_sha256','links','first_utc_start','normal_repetitions'}
    if set(suite)-{'fixture_endpoints'}!=fields or type(version) is not int or version not in (1,2,3):
        raise ValueError('invalid suite version/fields')
    if version==2:
        required=suite['required_cases']
        expected_cases=('all_ready',) if suite['suite_id'] in (P3_NORMAL_NT_SUITE,P3_QTHS1_NT_SUITE) else P3_CASES
        if (suite['campaign_id']!=P3_CAMPAIGN or type(required) is not list or
                len(required)!=len(expected_cases) or any(type(c) is not str for c in required) or
                set(required)!=set(expected_cases)):
            raise ValueError('fixed P3 campaign and required cases declaration required')
        if required!=list(expected_cases):
            raise ValueError('fixed P3 normal-first required case order required')
    if version==3:
        expected_cases=('all_ready',)
        if (suite['campaign_id']!=EXPERIMENT_CAMPAIGN or suite['required_cases']!=list(expected_cases) or
                not _sha256(suite['experiment_sha256']) or not _sha256(suite['phase0_sha256'])):
            raise ValueError('experiment suite must bind its normal-only campaign, experiment and Phase0')
        if suite['normal_repetitions']!=normal_repetition_selection(suite['normal_repetitions']):
            raise ValueError('experiment suite requires explicit repetitions')
        first=suite['first_utc_start']
        if type(first) is not str or datetime.datetime.strptime(first,UTC_FORMAT).strftime(UTC_FORMAT)!=first:
            raise ValueError('experiment suite requires canonical first UTC')
        links=suite['links']
        if (not _fields(links,'senders receivers') or type(links['senders']) is not dict or
                type(links['receivers']) is not dict or set(links['senders'])!=set(EXPERIMENT_SENDERS) or
                set(links['receivers'])!=set(suite['endpoints']) or set(links['receivers'])&set(links['senders']) or
                set(suite.get('fixture_endpoints',{}))!=set(links['senders'])|set(links['receivers'])):
            raise ValueError('experiment suite has missing or inconsistent observed links')
        addresses=list(links['senders'].values())
        for link in links['receivers'].values():
            if (not _fields(link,'ip mac interface device verbs_port mtu') or
                    any(type(link[k]) is not str or not link[k] for k in ('mac','interface','device')) or
                    type(link['verbs_port']) is not int or link['verbs_port']<=0 or
                    type(link['mtu']) is not int or not 68<=link['mtu']<=65535):
                raise ValueError('experiment suite has invalid observed receiver link')
            addresses.append(link['ip'])
        if any(type(ip) is not str or str(ipaddress.IPv4Address(ip))!=ip for ip in addresses) or len(set(addresses))!=len(addresses):
            raise ValueError('experiment suite requires distinct observed IPv4 addresses')
    if type(suite['suite_id']) is not str or not re.fullmatch('[A-Za-z0-9_-]{1,80}',suite['suite_id']):
        raise ValueError('invalid suite ID')
    if suite['suite_id'] in NT_SUITES and version!=2:
        raise ValueError('NT campaign requires its fixed schema2 suite declaration')
    if suite['suite_id']==P3_QTHS1_NT_SUITE and (set(suite['endpoints'])!={'qths1'} or
            set(suite.get('fixture_endpoints',{}))!={'qths1','qtpulsar1','qtpulsar2'}):
        raise ValueError('qths1-only requires exactly qths1 and both sender endpoints')
    identity=suite['identity']
    if (type(identity) is not dict or set(identity)!={'source_revision','source_manifest_sha256','build_id'} or
            any(type(v) is not str or not v for v in identity.values()) or
            not re.fullmatch('[0-9a-f]{64}',identity['source_manifest_sha256'])):
        raise ValueError('explicit source/build identity required')
    _absolute(suite['ssh_path'])
    for field in ('transport_timeout_seconds','poll_interval_seconds','case_timeout_seconds','cleanup_timeout_seconds'):
        n=suite[field]
        if type(n) not in (int,float) or not math.isfinite(n) or not 0<n<=3600:
            raise ValueError('invalid bounded '+field)
    if type(suite['endpoints']) is not dict or not suite['endpoints']:
        raise ValueError('trusted host endpoints required')
    if type(suite['cases']) is not list or not suite['cases']:
        raise ValueError('nonempty cases required')
    names=set();runs=set()
    for case in suite['cases']:
        if set(case)!={'name','repetitions'} or case['name'] not in CASES or case['name'] in names:
            raise ValueError('unknown or duplicate case')
        names.add(case['name'])
        repetitions=case['repetitions']
        if type(repetitions) is not list or len(repetitions)!=3:
            raise ValueError('exactly three independent repetitions required')
        for item in repetitions:
            required={'run_id','bundle_path','global_path'}
            if case['name']=='prepare_rollback':required.add('prepare_failure')
            if version==3:required.add('input_identities')
            if set(item)!=required:
                raise ValueError('invalid installed repetition')
            if version==3:
                identities=item['input_identities']
                if (not _fields(identities,'bundle_sha256 bundle_manifest_sha256 global_sha256') or
                        not all(_sha256(digest) for digest in identities.values())):
                    raise ValueError('experiment suite requires frozen per-repetition SHA256 identities')
            if case['name']=='prepare_rollback':
                failure=item['prepare_failure']
                if (type(failure) is not dict or set(failure)!={'server_id','gpu_id','expected_error'} or
                        type(failure['server_id']) is not str or not failure['server_id'] or
                        type(failure['gpu_id']) is not int or failure['gpu_id']<0 or
                        failure['expected_error']!='BUNDLE_MANIFEST'):
                    raise ValueError('invalid fixed prepare failure expectation')
            if type(item['run_id']) is not str or not re.fullmatch('[A-Za-z0-9_-]{1,100}',item['run_id']) or item['run_id'] in runs:
                raise ValueError('unique safe run IDs required')
            runs.add(item['run_id'])
            for field in ('bundle_path','global_path'):
                _absolute(item[field])
    if version in (2,3) and names!=set(expected_cases):
        raise ValueError('campaign cases must match fixed required cases')
    if version in (2,3) and [case['name'] for case in suite['cases']]!=list(expected_cases):
        raise ValueError('fixed P3 normal-first case order required')
    return suite


def _write_new(path,value):
    with Path(path).open('xb') as stream:
        os.chmod(str(path),0o600)
        stream.write(canonical(value));stream.flush();os.fsync(stream.fileno())


class PeerFixture:
    """Only the fixed, versioned sender/readonly receiver peer protocol."""
    def __init__(self,suite):
        self.adapter=SSHHostAdapter(suite['fixture_endpoints'],ssh_path=suite['ssh_path'],
                                    timeout_seconds=suite['transport_timeout_seconds'])
        self.peers=sorted(suite['fixture_endpoints'])

    def perform(self,operation,context):
        reports=[];failures=[]
        for peer in self.peers:
            command=dict(schema_version=1,operation=operation,server_id=peer,gpu_id=0,
                         context=context)
            try:
                response=self.adapter.send((peer,0),command)
                if response.get('identity')!=context['identity'] or response.get('run_id')!=context['run_id']:
                    raise ValueError('fixture response binding mismatch')
                if operation=='cleanup' and 'experiment_sha256' in context:
                    response=dict(response,peer_id=peer)
                reports.append(response)
            except Exception as error:
                if operation not in ('cleanup','retire'):raise
                failures.append(dict(peer=peer,error=str(error)))
        if operation=='retire':
            return dict(identity=context['identity'],host_supervisors_gone=not failures and all(
                r.get('host_supervisors_gone') is True for r in reports),failures=failures)
        if operation=='check':
            if any(r.get('supported') is not True for r in reports):
                return dict(identity=context['identity'],supported=False,
                            reason='; '.join(r['reason'] for r in reports if r.get('reason')))
            coverage=[(j['server_id'],j['gpu_id'],station) for r in reports for j in r.get('coverage',[])
                      for station in j['station_ids']]
            expected={(j['server_id'],j['gpu_id'],station) for j in context['assignments']
                      for station in context['observation']['station_ids']}
            receivers=[tuple(j) for r in reports for j in r.get('receiver_instances',[])]
            if len(set(coverage))!=len(coverage) or set(coverage)!=expected or len(set(receivers))!=len(receivers) or set(receivers)!={k[:2] for k in expected}:
                raise ValueError('sender Station/receiver coverage mismatch')
            return dict(identity=context['identity'],supported=all(r.get('supported') is True for r in reports),
                        reason='; '.join(r['reason'] for r in reports if r.get('reason')) or None,
                        fault_targets=[f for r in reports for f in r.get('fault_targets',[])],
                        negative_fixtures=[r['negative_fixture'] for r in reports if r.get('negative_fixture')])
        if operation=='collect':
            receivers=[r for r in reports if r['role']=='receiver']
            senders=[row for r in reports if r['role']=='sender' for row in r.get('senders',[])]
            if 'experiment_sha256' in context and not self._sender_jobs_match(senders,context):
                raise SenderFailure('collected senders do not cover the exact experiment jobs')
            instances=[row for r in receivers for row in r.get('instances',[])]
            for row in instances:
                selected=[s for s in senders if s['server_id']==row['server_id'] and s['gpu_id']==row['gpu_id']]
                row['sender_packets']=sum(s['stats'].get('sent_packets',0) for s in selected)
                row['sender_stats']=selected
                if context['case'] not in ('manual_graceful','manual_force','prepare_rollback'):
                    for sender in selected:
                        stats=sender['stats']
                        if stats.get('sent_packets')!=sender['expected_packets'] or stats.get('scheduled_packets')!=sender['expected_packets'] or stats.get('payload_bytes')!=sender['expected_payload_bytes'] or stats.get('failed_packets')!=0:
                            raise SenderFailure('sender count/byte closure failed')
                        if sender['schema_version']==3:
                            if stats.get('station_ids')!=sender['station_ids']:raise SenderFailure('sender Station identity mismatch')
                            station_counts=stats.get('station_counts',[])
                            if len(station_counts)!=len(sender['station_ids']) or [r['station_id'] for r in station_counts]!=sender['station_ids'] or any(r['sent_packets']!=sender['groups'] or r['scheduled_packets']!=sender['groups'] for r in station_counts):
                                raise SenderFailure('sender Station count mismatch')
                if context['case'] not in ('manual_graceful','manual_force','prepare_rollback') and (not selected or any(s['state']!='EXITED' or s['returncode']!=0 for s in selected)):
                    raise SenderFailure('sender did not finish authoritatively')
            return dict(identity=context['identity'],instances=instances,
                        launches=[row for r in receivers for row in r.get('launches',[])],
                        negative_fixtures=[row for r in receivers for row in r.get('negative_fixtures',[])],
                        fault_targets=[row for r in receivers for row in r.get('fault_targets',[])],
                        fault_records=[row for r in receivers for row in r.get('fault_records',[])],
                        artifacts=[row for r in reports for row in r.get('artifacts',[])])
        if operation=='health':
            senders=[row for report in reports if report['role']=='sender'
                     for row in report.get('senders',[])]
            failures=[report['failure'] for report in reports if report.get('failure')]
            if ('experiment_sha256' in context and not failures and
                    not self._sender_jobs_match(senders,context)):
                failures.append(dict(error='sender health does not cover the exact experiment jobs'))
            bad=[row for row in senders if row['state'] not in ('RUNNING','EXITED') or
                 (row['state']=='EXITED' and row['returncode']!=0)]
            classification=('INPUT_FAIL' if any(row['state']=='EXITED' and
                type(row['returncode']) is int and row['returncode']!=0 for row in senders)
                else 'HARNESS_FAIL')
            return dict(identity=context['identity'],healthy=bool(senders) and not failures and not bad,
                        senders=senders,failures=failures or bad,failure_classification=classification,
                        processed_outputs=[row for report in reports if report['role']=='receiver'
                                           for row in report.get('processed_outputs',[])])
        if operation=='cleanup':
            flags=('processes_gone','resources_gone','descendants_gone','host_supervisors_gone','sender_processes_gone')
            return dict(identity=context['identity'],**{k:not failures and all(r.get(k) is True for r in reports) for k in flags},
                        failures=failures,peers=reports,artifacts=[row for r in reports for row in r.get('artifacts',[])])
        if any(r.get('applied') is not True for r in reports):
            raise ValueError('fixture effect outcome uncertain')
        return dict(identity=context['identity'],applied=True)

    @staticmethod
    def _sender_jobs_match(senders,context):
        def key(s):return (s.get('server_id'),s.get('gpu_id'),s.get('config_sha256'))
        expected={key(s) for rows in context['experiment_senders'].values() for s in rows}
        return len(senders)==len(expected) and {key(s) for s in senders}==expected


class AcceptanceRunner:
    def __init__(self,suite,output,*,host_adapter=None,fixture=None,resume=False,normal_only=False,
                 normal_repetitions=None,continue_packet_loss=False,experiment=None,
                 utc_now=None,monotonic_ns=None,sleep=time.sleep):
        self.suite=load_suite(suite)
        self.experiment=None
        if self.suite['schema_version']==3:
            if experiment is None or not normal_only:
                raise ValueError('experiment suite requires its original --experiment and --normal-only')
            self.experiment=load_experiment(experiment)
            if (_digest(self.experiment)!=self.suite['experiment_sha256'] or
                    self.experiment['experiment_id']!=self.suite['suite_id'] or
                    {a['server_id'] for a in self.experiment['assignments']}!=set(self.suite['endpoints'])):
                raise ValueError('experiment input identity differs from the frozen suite')
        elif experiment is not None:
            raise ValueError('--experiment requires a schema3 experiment suite')
        if type(normal_only) is not bool:raise ValueError('normal_only must be boolean')
        if normal_only and self.suite['schema_version']==1:
            raise ValueError('normal-only requires the complete schema2 campaign')
        if self.suite['suite_id']==P3_QTHS1_NT_SUITE and not normal_only:
            raise ValueError('qths1-only requires --normal-only')
        if self.suite['suite_id']==P3_NORMAL_NT_SUITE and not normal_only:
            raise ValueError('normal-only suite requires --normal-only')
        self.normal_only=normal_only
        self.normal_repetitions=normal_repetition_selection(normal_repetitions)
        if self.experiment is not None and self.normal_repetitions!=self.suite['normal_repetitions']:
            raise ValueError('experiment repetition selection differs from the frozen suite')
        if normal_repetitions is not None and not normal_only:
            raise ValueError('normal repetitions require --normal-only')
        if (type(continue_packet_loss) is not bool or
                (continue_packet_loss and (not normal_only or not self._nt_evidence()))):
            raise ValueError('packet-loss continuation requires the normal-only NT campaign')
        self.continue_packet_loss=continue_packet_loss
        self.output=Path(output).absolute()
        self.adapter=host_adapter
        self.fixture=fixture
        self.resume=resume
        self.utc_now=utc_now or (lambda:datetime.datetime.now(datetime.timezone.utc))
        self.monotonic_ns=monotonic_ns or time.monotonic_ns
        self.sleep=sleep
        self.controller=None
        self.evidence=None
        self.event_path=None
        self.inputs={}
        self._senders_armed=False
        self._active_context=None
        self._host_trace=[]
        self._awaiting_ready=False

    def _nt_evidence(self):
        return self.suite['schema_version']==3 or self.suite['suite_id'] in NT_SUITES

    def _binding(self,case,item):
        result=dict(suite_id=self.suite['suite_id'],identity=self.suite['identity'],
                    suite_sha256=hashlib.sha256(canonical(self.suite)).hexdigest(),
                    case=case['name'],repetition=item,
                    inputs_sha256=hashlib.sha256(canonical(self.inputs[item['run_id']])).hexdigest())
        if self.normal_only:result['normal_only']=True
        result.update({k:v for k,v in self._mode().items() if k!='normal_only'})
        return result

    def _mode(self):
        mode=dict(normal_only=self.normal_only)
        if getattr(self,'normal_repetitions',[1,2,3])!=[1,2,3]:mode['normal_repetitions']=self.normal_repetitions
        if getattr(self,'continue_packet_loss',False):mode['continue_packet_loss']=True
        return mode

    def _cached_result(self,case,item,path):
        result=read_json(path)
        if (result.get('case')!=case['name'] or result.get('run_id')!=item['run_id'] or
                canonical(result.get('binding'))!=canonical(self._binding(case,item)) or
                result.get('input_identities')!=self.inputs[item['run_id']]['input_identities']):
            raise ValueError('cached result binding mismatch: '+item['run_id'])
        if result.get('duration')!=self.inputs[item['run_id']].get('duration'):
            raise ValueError('cached duration provenance mismatch: '+item['run_id'])
        if self.suite['schema_version']==3:
            status=result.get('final_status')
            if (status is not None or result.get('TEST_RESULT')=='PASS') and (
                    type(status) is not dict or status.get('run_id')!=item['run_id']):
                raise ValueError('cached experiment final status belongs to a different round')
            if result.get('CLEANUP_RESULT')=='PASS':
                self._verify_experiment_cleanup(result.get('cleanup_evidence'),item['run_id'])
        if (self.suite['schema_version']==2 and case['name'] in ('manual_graceful','manual_force') and
                result.get('TEST_RESULT')=='PASS' and self._processed_outputs(result['final_status'],
                    {'processed_outputs':result.get('processed_output_before_stop')}) is None):
            raise ValueError('cached processed output proof is incomplete')
        if (self.suite['schema_version'] in (2,3) and result.get('TEST_RESULT')=='PASS' and
                (self._nt_evidence() or
                 case['name'] not in ('prepare_rollback','manual_graceful','manual_force'))):
            if self.suite['schema_version']==3 and 'sender_rate' not in result['collection']:
                raise ValueError('cached measured sender rate evidence is missing')
            self._verify_collection(result['collection'],result['final_status'],case['name'])
        if result.get('first_failure') and result['first_failure'].get('type')=='PacketLossFailure':
            if not self._can_continue_packet_loss(result):
                raise ValueError('cached packet-loss continuation evidence invalid')
        return result

    def _verify_experiment_cleanup(self,cleanup,run_id):
        flags=('processes_gone','descendants_gone','resources_gone','sender_processes_gone')
        identity=self.suite['identity'];endpoints=self.suite['fixture_endpoints']
        if (type(cleanup) is not dict or cleanup.get('identity')!=identity or cleanup.get('failures')!=[] or
                any(cleanup.get(k) is not True for k in flags) or type(cleanup.get('peers')) is not list):
            raise ValueError('experiment cleanup proof is incomplete')
        peers=cleanup['peers']
        if (len(peers)!=len(endpoints) or {p.get('peer_id') for p in peers}!=set(endpoints) or
                any(p.get('run_id')!=run_id or p.get('identity')!=identity or
                    p.get('role')!=('receiver' if p['peer_id'] in self.suite['endpoints'] else 'sender') or
                    any(p.get(k) is not True for k in flags) for p in peers)):
            raise ValueError('experiment cleanup peer, round or resource proof mismatch')

    def _event(self,kind,**data):
        value=dict(event=kind,monotonic_ns=self.monotonic_ns(),**data)
        with self.event_path.open('ab') as stream:
            stream.write(canonical(value));stream.flush();os.fsync(stream.fileno())
        return value

    def _open(self,path):
        return ObservationController(path,RecordingAdapter(self),utc_now=self.utc_now,
            monotonic_ns=self.monotonic_ns,heartbeat_timeout_ns=60*10**9,
            drain_timeout_ns=int(self.suite['cleanup_timeout_seconds']*10**9))

    def _request(self,operation,mode=None):
        request=dict(schema_version=1,run_id=self.evidence['run_id'],operation=operation,
                     request_id='acceptance-'+operation+('-'+mode if mode else ''))
        if mode:request['mode']=mode
        self._event('controller_intent',request=request)
        try:
            result=self.controller.execute(request)
        except ControllerError as error:
            if error.code=='MISSED_START':
                raise AcceptanceFailure('HARNESS_FAIL' if self._nt_evidence() else 'ENV_BLOCKED',str(error)) from error
            raise
        self._event('controller_reply',result=result)
        return result['status']

    def _fixture(self,operation,context):
        self._event('fixture_intent',operation=operation)
        try:
            value=self.fixture.perform(operation,context)
        except AcceptanceFailure:
            raise
        except (FileNotFoundError,PermissionError) as error:
            classification='ENV_BLOCKED' if operation=='check' else 'HARNESS_FAIL'
            raise AcceptanceFailure(classification,str(error)) from error
        except Exception as error:
            raise AcceptanceFailure('HARNESS_FAIL',str(error)) from error
        if value.get('identity')!=context['identity']:
            raise ValueError('fixture identity mismatch')
        self._event('fixture_reply',operation=operation,result=value)
        return value

    def _reconcile(self):
        value=self.controller.reconcile(self.evidence['run_id'])
        self._event('status',status=value)
        return value

    def _until(self,predicate,timeout):
        deadline=self.monotonic_ns()+int(timeout*1e9)
        while True:
            if self._awaiting_ready:self._schedule_gate(self._active_context)
            self._sender_health()
            status=self._reconcile()
            self._sender_health()
            if self._awaiting_ready:self._schedule_gate(self._active_context)
            if predicate(status):return status
            if status['phase']=='FINISHED':
                raise AcceptanceFailure('PRODUCT_FAIL','unexpected terminal lifecycle '+str(status['result']))
            if self.monotonic_ns()>=deadline:
                classification='HARNESS_FAIL' if status['unknown_instances'] else 'PRODUCT_FAIL'
                raise AcceptanceFailure(classification,'functional lifecycle deadline exceeded')
            self.sleep(self.suite['poll_interval_seconds'])

    def _schedule_gate(self,document):
        if not self._nt_evidence():return
        start=datetime.datetime.strptime(document['observation']['utc_start'],'%Y-%m-%d-%H:%M:%S').replace(tzinfo=datetime.timezone.utc)
        if self.utc_now()>=start:
            raise AcceptanceFailure('HARNESS_FAIL','scheduling: original UTC reached before all READY/start dispatch')

    def _sender_health(self):
        if self._senders_armed:
            report=self._fixture('health',self._active_context)
            if report.get('healthy') is not True:
                if report.get('failure_classification')=='INPUT_FAIL':
                    raise SenderFailure('configured Station sender failed; abort whole transfer')
                raise AcceptanceFailure('HARNESS_FAIL','sender health observation is missing or uncertain')
            return report

    def _processed_outputs(self,status,report):
        expected={(i['server_id'],i['gpu_id']):dict(run_id=status['run_id'],bundle_id=status['bundle_id'],
            server_id=i['server_id'],gpu_id=i['gpu_id'],observation_sha256=i['observation_sha256'],
            generation=i['generation']) for i in status['instances']}
        rows=report.get('processed_outputs')
        if type(rows) is not list:raise AcceptanceFailure('HARNESS_FAIL','processed output projection missing')
        seen=set();complete=True
        for row in rows:
            owner=row.get('owner',{});key=(owner.get('server_id'),owner.get('gpu_id'))
            if key not in expected or key in seen or canonical(owner)!=canonical(expected[key]):
                raise AcceptanceFailure('HARNESS_FAIL','processed output owner is duplicate, stale or foreign')
            seen.add(key)
            proof=row.get('proof')
            if proof is None:complete=False;continue
            identity=row.get('process_identity',{});integers=('pid','start_ticks','uid','pgid','sid')
            if (set(identity)!=set(integers)|{'owner','role','boot_id'} or
                    canonical(identity.get('owner'))!=canonical(owner) or identity.get('role')!='gpu' or
                    any(type(identity.get(k)) is not int or identity[k]<0 for k in integers) or
                    any(identity.get(k)==0 for k in ('pid','pgid','sid')) or
                    type(identity.get('boot_id')) is not str or not identity['boot_id']):
                raise AcceptanceFailure('HARNESS_FAIL','processed output process identity malformed')
            fields={'schema_version','pid','generation','config_id','geometry_id','input_key','output_key',
                    'output_bytes','published_blocks'}
            artifact=row.get('artifact',{})
            if (type(proof) is not dict or set(proof)!=fields or
                    any(type(proof.get(k)) is not int or proof[k]<=0 for k in
                        ('schema_version','pid','input_key','output_key','output_bytes','published_blocks')) or
                    proof['schema_version']!=1 or proof['published_blocks']!=1 or proof['pid']!=identity['pid'] or
                    proof['generation']!=owner['generation'] or
                    any(type(proof.get(k)) is not str or len(proof[k])!=64 or
                        any(c not in '0123456789abcdef' for c in proof[k]) for k in ('config_id','geometry_id')) or
                    set(artifact)!={'path','sha256'} or type(artifact.get('path')) is not str or
                    not os.path.isabs(artifact['path']) or type(artifact.get('sha256')) is not str or
                    len(artifact['sha256'])!=64 or any(c not in '0123456789abcdef' for c in artifact['sha256'])):
                raise AcceptanceFailure('HARNESS_FAIL','processed output proof malformed or nonpositive')
        return copy.deepcopy(rows) if complete and seen==set(expected) and len(expected)==4 else None

    def _wait_processed_outputs(self):
        deadline=self.monotonic_ns()+int(self.suite['case_timeout_seconds']*1e9)
        self._active_context['require_processed_output']=True
        try:
            while True:
                status=self._reconcile()
                if not all(i['fresh'] and i['state']=='RUNNING' for i in status['instances']):
                    raise AcceptanceFailure('PRODUCT_FAIL','processed output requires all four current live instances')
                rows=self._processed_outputs(status,self._sender_health())
                if rows is not None:
                    self.evidence['processed_output_before_stop']=rows
                    self._event('processed_output_before_stop',instances=rows)
                    return
                if self.monotonic_ns()>=deadline:
                    raise AcceptanceFailure('PRODUCT_FAIL','processed output proof deadline exceeded')
                self.sleep(self.suite['poll_interval_seconds'])
        finally:self._active_context.pop('require_processed_output',None)

    @staticmethod
    def _topology(name,bundle):
        items=bundle['instances']
        if name=='single' and len(items)!=1:
            return 'single requires exactly one pipeline'
        if name in ('samehost_equal','samehost_extra'):
            if len(items)!=2 or items[0]['server_id']!=items[1]['server_id'] or items[0]['gpu_id']==items[1]['gpu_id']:
                return 'same-host case requires two distinct GPUs on one host'
            difference=abs(items[0]['assignment']['nchan']-items[1]['assignment']['nchan'])
            if difference!=(0 if name=='samehost_equal' else 1):return 'wrong channel split for topology'
        if name in ('prepare_rollback','runtime_failure','all_ready') and len(items)<2:
            return 'case requires at least two independent participants'
        return None

    def _campaign_geometry(self,bundle,document):
        assignments=document['assignments'];items=bundle['instances']
        order=[(i['server_id'],i['gpu_id']) for i in items]
        hosts=list(dict.fromkeys(i['server_id'] for i in assignments))
        wanted=[(host,gpu) for host in hosts for gpu in (0,1)]
        channels=document['channels'];observation=document['observation']
        stations=observation['station_ids']
        qths1_only=self.suite['suite_id']==P3_QTHS1_NT_SUITE
        channel_counts=[4,4] if qths1_only else [4,4,4,3]
        nchan=8 if qths1_only else 15
        station_count=125 if self.suite['suite_id'] in (P3_30G_SUITE,)+NT_SUITES else 4
        if ((hosts!=['qths1'] if qths1_only else len(hosts)!=2) or order!=wanted or
                [i['assignment'] for i in items]!=assignments or
                [a['nchan'] for a in assignments]!=channel_counts or
                [a['first_channel_id'] for a in assignments]!=
                    [channels['first_channel_id']+4*i for i in range(len(channel_counts))] or
                (qths1_only and channels['first_channel_id']!=100) or
                channels['nchan']!=nchan or channels['channel_spacing_hz']!=1_000_000 or
                channels['first_center_frequency_hz']+7*channels['channel_spacing_hz']!=1_300_000_000 or
                document['metadata']['telescope']!='CA' or len(stations)!=station_count or
                (station_count==125 and stations!=list(range(1000,1125))) or
                observation['npol']!=1 or observation['sample_interval_ps']!=1_000_000 or
                Decimal(observation['duration_seconds']) not in
                    ((Decimal('60.000256'),) if qths1_only else (Decimal('16.777728'),Decimal('60.000256'))) or
                document['wire']['samples_per_packet']!=512 or
                document['time_grid']['samples_per_block']!=16384 or
                bundle['weights']['source_shape']!=[nchan,1,station_count,2,2] or bundle['weights']['dtype']!='|i1' or
                document['processing']['product']!='POWER' or
                document['processing']['integration']!={'length':128,'operation':'MEAN'} or
                any(i['deployment']['consumer']['type']!='DADA_DBNULL' or
                    i['deployment']['storage']['enabled'] is not False for i in items)):
            raise ValueError('four-instance campaign geometry/workload mismatch')
        if self.suite['suite_id'] in NT_SUITES:
            execution=dict(worker_count=2,cuda_mode='STAGED_PIPELINE',cuda_slots=2,
                receiver_poll_batch=32,receiver_wr_num=1024,unpack_window_blocks=27,unpack_queue_capacity=64,
                unpack_reorder_horizon_groups=416)
            for item in items:
                profile=item['deployment']
                if (profile['ring_counts']!={'raw':8,'compute':48,'output':48} or
                        any(profile['execution'].get(k)!=v for k,v in execution.items())):
                    raise ValueError('four-instance NT ring/execution geometry mismatch')
                if qths1_only:
                    start=12*item['gpu_id']
                    if (profile['cpu']!=dict(receiver=[start],unpack=[start+1,start+2],gpu=[start+3],
                            sink=[start+4],control=[start+5],workers=[start+6,start+7]) or
                            any(value!=item['gpu_id'] for value in profile['numa'].values()) or
                            profile['flow']['match']!={'destination_ip':'174.0.1.111',
                                'destination_port':10000+item['gpu_id'],'protocol':'UDP'}):
                        raise ValueError('qths1-only fixed CPU/NUMA/flow geometry mismatch')
        return order

    def _experiment_geometry(self,bundle,document,run_id,repetition):
        experiment=self.experiment;links=self.suite['links']
        duration=experiment_duration(experiment)
        first=datetime.datetime.strptime(self.suite['first_utc_start'],UTC_FORMAT)
        utc=(first+datetime.timedelta(seconds=EXPERIMENT_SLOT*(repetition-1))).strftime(UTC_FORMAT)
        wanted_run=experiment['experiment_id']+'-all-ready-'+str(repetition)
        observation=dict(observation_id=wanted_run,utc_start=utc,duration_seconds=duration['effective_seconds'],
            station_ids=experiment['station_ids'],npol=1,sample_interval_ps=experiment['sample_interval_ps'])
        channels,assignments=experiment_channels(experiment)
        items=bundle['instances']
        if (run_id!=wanted_run or document['observation']!=observation or document['channels']!=channels or
                document['assignments']!=assignments or [i['assignment'] for i in items]!=assignments or
                document['wire']!=dict(profile='packet_formats/frontend.example-v1.json',samples_per_packet=EXPERIMENT_PACKET) or
                document['time_grid']!=dict(samples_per_block=EXPERIMENT_BLOCK) or document['metadata']!=dict(telescope='CA') or
                document['processing']['product']!='POWER' or
                document['processing']['integration']!=dict(length=EXPERIMENT_INTEGRATION,operation='MEAN') or
                bundle['weights']['source_shape']!=[channels['nchan'],1,len(observation['station_ids']),2,2] or
                bundle['weights']['dtype']!='|i1'):
            raise ValueError('installed observation geometry or schedule differs from the experiment')
        for placement,assignment,instance in zip(experiment['assignments'],assignments,items):
            host=placement['server_id'];link=links['receivers'][host];profile=instance['deployment']
            _,_,record,_=experiment_packet_geometry(observation,assignment['nchan'])
            if (record+28>link['mtu'] or instance['server_id']!=host or instance['gpu_id']!=placement['gpu_id'] or
                    any(profile[k]!=placement['deployment'][k] for k in ('cpu','numa','rings','reservation')) or
                    profile['flow']!=experiment_flow(placement,link) or
                    profile['receiver']!=dict(device=link['device'],destination_mac=link['mac']) or
                    profile['derived_packet']['record_bytes']!=record or profile['derived_packet']['l3_mtu']!=link['mtu'] or
                    profile['ring_counts']!=EXPERIMENT_RINGS or
                    profile['execution']!=dict(EXPERIMENT_EXECUTION,receiver_wr_num=experiment['receiver_wr_num']) or
                    profile['consumer']!=dict(type='DADA_DBNULL',destination='output-ring') or
                    profile['storage']['enabled'] is not False):
                raise ValueError('installed endpoint, deployment, MTU or execution differs from the experiment')
        return duration

    def _experiment_sender_plan(self,bundle,document):
        plan={sender:[] for sender in EXPERIMENT_SENDERS}
        for index,(placement,instance) in enumerate(zip(self.experiment['assignments'],bundle['instances'])):
            assignment=dict(instance['assignment'],deployment=placement['deployment'])
            for sender_index,sender in enumerate(EXPERIMENT_SENDERS):
                cfg=experiment_sender(document['observation'],assignment,sender_index,index,self.suite['links'])
                plan[sender].append(dict(server_id=assignment['server_id'],gpu_id=assignment['gpu_id'],
                    observation_sha256=instance['observation_sha256'],
                    config_sha256=hashlib.sha256(experiment_sender_bytes(cfg)).hexdigest(),
                    source=cfg['source'],destination=cfg['destination'],station_ids=cfg['station']['station_ids'],
                    target_bps=int(Decimal(cfg['transmit']['target_gbps'])*10**9)))
        return plan

    def _verify_collection(self,collection,status,name,*,allow_packet_loss=False):
        losses=[];rates=[]
        experiment=self.suite['schema_version']==3
        if allow_packet_loss and (name!='all_ready' or not self._nt_evidence()):
            raise ValueError('packet loss requires normal NT evidence')
        expected={(i['server_id'],i['gpu_id']):i for i in status['instances']}
        if experiment:
            bundle=self.inputs[status['run_id']]['bundle']
            installed={(i['server_id'],i['gpu_id']):i['observation_sha256'] for i in bundle['instances']}
            if (not installed or len(status['instances'])!=len(expected) or set(expected)!=set(installed) or
                    status['bundle_id']!=bundle['bundle_id'] or status['phase']!='FINISHED' or
                    status['result']!='PASS' or status['unknown_instances']!=[] or
                    any(i['observation_sha256']!=installed[key] or i['state']!='COMPLETED' or
                        type(i['generation']) is not str or not i['generation'] or
                        i['possibly_owned'] is not False or i['cleanup']!='CONFIRMED' for key,i in expected.items())):
                raise ValueError('final participant binding, completion or cleanup differs from the experiment')
        rows=collection['instances']
        if len({(i['server_id'],i['gpu_id']) for i in rows})!=len(rows):
            raise ValueError('duplicate count evidence')
        normal=name not in ('prepare_rollback','manual_graceful','manual_force')
        completed={k for k,i in expected.items() if i['state']=='COMPLETED'}
        if normal and {(i['server_id'],i['gpu_id']) for i in rows}!=completed:
            raise ValueError('missing completed-instance count evidence')
        for item in rows:
            if (item['server_id'],item['gpu_id']) not in expected:
                raise ValueError('foreign count evidence')
            if normal and self.suite['schema_version'] in (2,3):
                document=self.inputs[status['run_id']]['global_document']
                observation=document['observation'];packet=document['wire']['samples_per_packet']
                groups=int(Decimal(observation['duration_seconds'])*10**12/(
                    observation['sample_interval_ps']*packet))
                stations=observation['station_ids']
                counts=item.get('station_accepted_packets');highest=item.get('station_highest_ordinals')
                wanted_range=dict(begin=0,end_exclusive=groups*packet,basis='inferred_from_observed_highest',
                    utc_start=observation['utc_start'],sample_interval_ps=observation['sample_interval_ps'])
                if (item.get('station_ids')!=stations or type(counts) is not list or len(counts)!=len(stations) or
                        any(type(n) is not int or (not 0<n<=groups if allow_packet_loss else n!=groups) for n in counts) or
                        type(highest) is not list or len(highest)!=len(stations) or
                        any(type(n) is not int or n!=groups-1 for n in highest) or
                        item.get('source_sample_range')!=wanted_range or
                        item.get('expected_packets')!=groups*len(stations)):
                    raise AcceptanceFailure('PRODUCT_FAIL','per-Station packet or inferred source-sample closure mismatch')
                if allow_packet_loss or experiment:
                    accepted=sum(counts);missing=groups*len(stations)-accepted
                    if item.get('receiver_packets')!=accepted or item.get('unpack_packets')!=accepted:
                        raise ValueError('packet deficit differs from per-Station counts')
                    owner={k:expected[(item['server_id'],item['gpu_id'])].get(k,status.get(k)) for k in
                        ('run_id','bundle_id','server_id','gpu_id','observation_sha256')}
                    if experiment:
                        rates.append(self._verify_experiment_senders(item,status['run_id'],groups,owner))
                    else:self._verify_loss_senders(item,stations,groups,owner)
                    if missing:
                        losses.append(dict(server_id=item['server_id'],gpu_id=item['gpu_id'],missing_packets=missing))
            if normal and (any(type(item.get(k)) is not int or item[k]<=0 for k in
                              ('sender_packets','receiver_packets','unpack_packets','input_bytes','output_bytes')) or
                           (not allow_packet_loss and item['sender_packets']!=item['receiver_packets']) or
                           item['receiver_packets']!=item['unpack_packets'] or
                           item['sender_packets']!=item.get('expected_packets') or
                           item['input_bytes']!=item.get('unpack_output_bytes') or
                           item['input_bytes']!=item.get('expected_input_bytes') or
                           item['output_bytes']!=item.get('expected_output_bytes') or
                           item.get('published_blocks')!=item.get('expected_blocks') or item.get('eod') is not True):
                raise AcceptanceFailure('PRODUCT_FAIL','sender/receiver/unpack/GPU count, byte or EOD mismatch')
        launches=collection['launches']
        owned={k:i for k,i in expected.items() if i['generation'] is not None}
        if len(launches)!=len(owned):raise ValueError('missing launch/owner evidence')
        seen=set()
        for item in launches:
            key=(item['server_id'],item['gpu_id'])
            if (key not in owned or key in seen or item['generation']!=owned[key]['generation'] or
                    item['prepare_count']!=1 or (normal and item['start_count']!=1)):
                raise ValueError('duplicate launch or wrong owner generation')
            seen.add(key)
            if self._nt_evidence():
                counts=next((r for r in rows if (r['server_id'],r['gpu_id'])==key),None)
                self._verify_nt_launch(item,owned[key],status,name,collection['artifacts'],counts=counts,
                    allow_packet_loss=allow_packet_loss)
        for artifact in collection['artifacts']:
            _absolute(artifact['path'])
            if not re.fullmatch('[0-9a-f]{64}',artifact['sha256']):raise ValueError('invalid artifact SHA')
        if not collection['artifacts']:raise ValueError('raw artifact evidence missing')
        if experiment:
            measurement=dict(basis='sum_of_sender_udp_payload_bytes_times_8_over_each_sender_elapsed_ns_not_nic_rate',
                tolerance_ppm=self.experiment['rate_tolerance_ppm'],instances=rates,
                sum_sender_actual_udp_payload_gbps=math.fsum(r['sum_sender_actual_udp_payload_gbps'] for r in rates))
            if 'sender_rate' in collection and collection['sender_rate']!=measurement:
                raise ValueError('recorded sender rate differs from actual byte/time evidence')
            collection['sender_rate']=measurement
            if not all(s['within_tolerance'] for r in rates for s in r['senders']):
                raise SenderFailure('measured UDP payload rate is outside experiment tolerance')
        if losses:raise PacketLossFailure(losses)

    def _verify_experiment_senders(self,row,run_id,groups,owner):
        run=self.inputs[run_id];identity={k:owner[k] for k in ('server_id','gpu_id')}
        assignment=next(a for a in run['global_document']['assignments'] if all(a[k]==v for k,v in identity.items()))
        _,_,record,_=experiment_packet_geometry(run['global_document']['observation'],assignment['nchan'])
        plans=[(peer,next(p for p in run['experiment_senders'][peer] if all(p[k]==v for k,v in identity.items())))
               for peer in EXPERIMENT_SENDERS]
        source=row.get('sender_stats')
        if type(source) is not list or len(source)!=len(plans):
            raise SenderFailure('experiment missing a planned sender shard')
        measurements=[]
        for peer,p in plans:
            matches=[s for s in source if s.get('config_sha256')==p['config_sha256']]
            if len(matches)!=1:raise ValueError('sender evidence does not identify exactly one planned config')
            sender=matches[0];stats=sender['stats'];ids=p['station_ids']
            expected_packets=groups*len(ids);expected_bytes=expected_packets*record
            sender_owner=sender['identity']['owner']
            if (any(sender.get(k)!=v for k,v in identity.items()) or
                    any(sender_owner.get(k)!=v for k,v in owner.items()) or
                    type(sender_owner.get('generation')) is not str or not sender_owner['generation'] or
                    sender['schema_version']!=3 or sender['station_ids']!=ids or sender['groups']!=groups or
                    sender['expected_packets']!=expected_packets or sender['expected_payload_bytes']!=expected_bytes or
                    sender['state']!='EXITED' or type(sender['returncode']) is not int or sender['returncode']!=0 or
                    any(stats.get(role+'_'+k)!=p[role][k] for role in ('source','destination') for k in ('ip','port')) or
                    stats.get('station_ids')!=ids or stats.get('station_counts')!=[
                        dict(station_id=s,sent_packets=groups,scheduled_packets=groups) for s in ids] or
                    any(type(stats.get(k)) is not int or stats[k]!=v for k,v in (
                        ('sent_packets',expected_packets),('scheduled_packets',expected_packets),
                        ('payload_bytes',expected_bytes),('failed_packets',0))) or
                    type(stats.get('target_payload_gbps')) not in (int,float) or
                    Decimal(str(stats['target_payload_gbps']))*10**9!=p['target_bps']):
                raise SenderFailure('sender owner, endpoint, rate setting or Station/packet/byte closure differs from experiment')
            elapsed=stats.get('elapsed_ns')
            if type(elapsed) is not int or elapsed<=0:raise ValueError('sender elapsed_ns evidence missing or invalid')
            target=p['target_bps']*elapsed
            within=abs(expected_bytes*8*10**9-target)*10**6<=self.experiment['rate_tolerance_ppm']*target
            measurements.append(dict(sender_id=peer,config_sha256=p['config_sha256'],target_bps=p['target_bps'],
                payload_bytes=stats['payload_bytes'],elapsed_ns=elapsed,
                actual_udp_payload_gbps=stats['payload_bytes']*8/elapsed,within_tolerance=within))
        return dict(identity,senders=measurements,
            sum_sender_actual_udp_payload_gbps=math.fsum(m['actual_udp_payload_gbps'] for m in measurements))

    def _verify_loss_senders(self,row,stations,groups,owner):
        # Recheck retained sender facts too: resume must not trust a prior verdict.
        senders=row.get('sender_stats');seen=[]
        if type(senders) is not list or not senders:raise ValueError('packet-loss sender evidence missing')
        for sender in senders:
            ids=sender['station_ids'];stats=sender['stats'];counts=stats['station_counts']
            expected=groups*len(ids)
            payload,remainder=divmod(row['expected_input_bytes'],groups*len(stations))
            identity=sender['identity'];sender_owner=identity['owner']
            if (sender['schema_version']!=3 or
                    any(sender_owner.get(k)!=v for k,v in owner.items()) or
                    type(sender_owner.get('generation')) is not str or not sender_owner['generation'] or
                    any(type(identity.get(k)) is not int or identity[k]<=0 for k in ('pid','pgid','sid','start_ticks')) or
                    type(identity.get('uid')) is not int or identity['uid']<0 or
                    type(identity.get('boot_id')) is not str or not identity['boot_id'] or
                    type(identity.get('role')) is not str or not identity['role'].startswith('sender-') or
                    sender['server_id']!=row['server_id'] or sender['gpu_id']!=row['gpu_id'] or
                    sender['state']!='EXITED' or type(sender['returncode']) is not int or sender['returncode']!=0 or
                    type(sender['groups']) is not int or sender['groups']!=groups or
                    type(sender['expected_packets']) is not int or sender['expected_packets']!=expected or
                    remainder or payload<=0 or type(sender['expected_payload_bytes']) is not int or
                    sender['expected_payload_bytes']!=expected*(payload+32) or
                    stats['station_ids']!=ids or [c['station_id'] for c in counts]!=ids or
                    any(type(c.get(k)) is not int or c[k]!=groups for c in counts for k in ('sent_packets','scheduled_packets')) or
                    any(type(stats.get(k)) is not int or stats[k]!=v for k,v in
                        (('sent_packets',expected),('scheduled_packets',expected),('failed_packets',0),
                         ('payload_bytes',sender['expected_payload_bytes'])))):
                raise ValueError('packet-loss sender closure invalid')
            seen.extend(ids)
        if sorted(seen)!=stations or len(set(seen))!=len(seen):raise ValueError('packet-loss sender coverage invalid')

    def _verify_nt_launch(self,launch,instance,status,name,artifacts,*,counts=None,allow_packet_loss=False):
        proof=launch.get('runtime_evidence')
        if type(proof) is not dict:raise ValueError('NT runtime evidence missing')
        owner={k:instance[k] if k in instance else status[k] for k in
            ('run_id','bundle_id','server_id','gpu_id','observation_sha256','generation')}
        if proof.get('owner')!=owner:raise ValueError('NT evidence owner mismatch')
        processes=proof.get('processes',[])
        unpack_processes=[p for p in processes if p.get('role')=='unpack']
        if len(unpack_processes)>1:raise ValueError('NT duplicate unpack process evidence')
        unpack=unpack_processes[0] if unpack_processes else None
        if unpack is None:
            if name=='prepare_rollback' and instance['state']=='FAILED':return
            raise ValueError('NT unpack process evidence missing')
        ids=proof['ids'];rings=proof['rings']
        inputs=self.inputs[status['run_id']]
        installed=next(i for i in inputs['bundle']['instances']
            if (i['server_id'],i['gpu_id'])==(instance['server_id'],instance['gpu_id']))
        profile=installed['deployment']
        if any(rings[r]['blocks']!=profile['ring_counts'][r] or
                int(rings[r]['key'],16)!=int(profile['rings'][r+'_key'],16) for r in rings):
            raise ValueError('NT ring evidence differs from installed profile')
        modern=self.suite['schema_version']==3
        if modern:
            observation=inputs['global_document']['observation']
            assignment=next(a for a in inputs['global_document']['assignments']
                if (a['server_id'],a['gpu_id'])==(instance['server_id'],instance['gpu_id']))
            groups,samples,record,block_bytes=experiment_packet_geometry(observation,assignment['nchan'])
            derived=proof['validation_report']['derived']
            expected_derived=dict(raw_record_bytes=record,payload_bytes=record-32,expected_groups=groups,
                group_period_ps=observation['sample_interval_ps']*EXPERIMENT_PACKET,
                raw_block_bytes=block_bytes['raw'],compute_block_bytes=block_bytes['compute'])
            if (set(rings)!=set(block_bytes) or any(rings[role]['block_bytes']!=n for role,n in block_bytes.items()) or
                    any(type(derived.get(k)) is not int or derived[k]!=n for k,n in expected_derived.items())):
                raise ValueError('actual receiver compiler/ring geometry differs from the experiment')
        budget=direct_memory_budget(proof['validation_report'],rings,profile,proof['ipc'])
        if proof['memory_budget']!=budget:raise ValueError('NT memory budget evidence mismatch')
        live=proof.get('live_memory')
        host_reserved=sum(i['deployment']['reservation']['host_ram_bytes'] for i in inputs['bundle']['instances']
            if i['server_id']==instance['server_id'])
        if (type(live) is not dict or any(type(live.get(k)) is not int or live[k]<0 for k in
                ('host_available_bytes','host_reserved_bytes','gpu_free_bytes')) or
                live['host_reserved_bytes']!=host_reserved or live['host_available_bytes']<host_reserved or
                live['gpu_free_bytes']<max(profile['reservation']['gpu_vram_bytes'],budget['recommended_free_device_bytes'])):
            raise ValueError('NT live memory evidence missing or below declared host/GPU budget')
        argv=unpack['argv']
        if unpack.get('owner')!=owner or any(argv.count(flag)!=1 or argv.index(flag)+1>=len(argv) or
                argv[argv.index(flag)+1]!=value for flag,value in
                (('--payload-storage','direct-compute-ring'),('--copy-mode','non-temporal'))):
            raise ValueError('NT actual unpack argv mismatch')
        def bound(value,process,role):
            expected=dict(ids,input_key=int(rings['compute' if role=='gpu' else 'raw']['key'],16),
                output_key=int(rings['output' if role=='gpu' else 'compute']['key'],16),
                pid=process['process']['pid'],schema_version=1)
            if type(value) is not dict or any(type(value.get(k)) is not type(v) or value.get(k)!=v for k,v in expected.items()):
                raise ValueError('NT lifecycle evidence identity mismatch')
        bound(proof['unpack_ready'],unpack,'unpack')
        validate_unpack_evidence(proof['unpack_ready'],'direct-compute-ring','non-temporal',ready=True)
        required={'unpack.ready','unpack.argv','gpu.argv','compiled/validation_report.json',
            'compiled/ring_plan.json','memory-budget.json','live-memory.json'}
        if instance['state']=='COMPLETED':
            if proof.get('final_complete') is not True:
                raise ValueError('NT completed instance lacks final completeness evidence')
            gpu=next(p for p in processes if p['role']=='gpu')
            if gpu.get('owner')!=owner:raise ValueError('NT GPU process owner mismatch')
            if any(p.get('state')!='EXITED' or p.get('returncode')!=0 for p in (unpack,gpu)):
                raise ValueError('NT completed worker lacks clean exit evidence')
            bound(proof['unpack_result'],unpack,'unpack');bound(proof['gpu_result'],gpu,'gpu')
            if proof['unpack_result'].get('ok') is not True or proof['gpu_result'].get('ok') is not True:
                raise ValueError('NT failed worker cannot establish completeness')
            validate_unpack_evidence(proof['unpack_result'],'direct-compute-ring','non-temporal',
                payload_bytes=proof['validation_report']['derived']['raw_record_bytes']-32)
            validate_gpu_registration(proof['gpu_metrics'],rings['compute'],proof['gpu_result'],execution=profile['execution'])
            document=inputs['global_document'];observation=document['observation']
            packet=document['wire']['samples_per_packet'];block=document['time_grid']['samples_per_block']
            groups=int(Decimal(observation['duration_seconds'])*10**12/(observation['sample_interval_ps']*packet))
            samples=groups*packet;blocks=(samples+block-1)//block
            input_bytes=(block_bytes['compute'] if modern else rings['compute']['block_bytes'])*samples//block
            output_bytes=(block_bytes['output']*(samples//EXPERIMENT_INTEGRATION)//(block//EXPERIMENT_INTEGRATION)
                          if modern else rings['output']['block_bytes']*samples//block)
            expected=dict(unpack_packets=groups*len(observation['station_ids']),unpack_output_bytes=input_bytes,
                input_bytes=input_bytes,output_bytes=output_bytes,published_blocks=blocks,
                expected_packets=groups*len(observation['station_ids']),expected_input_bytes=input_bytes,
                expected_output_bytes=output_bytes,expected_blocks=blocks)
            if allow_packet_loss:
                accepted=counts['unpack_packets']
                if type(accepted) is not int or not 0<accepted<=expected['unpack_packets']:
                    raise ValueError('NT invalid packet deficit')
                expected['unpack_packets']=accepted
            if (type(counts) is not dict or any(type(counts.get(k)) is not int or counts[k]!=v for k,v in expected.items())
                    or counts.get('eod') is not True):
                raise ValueError('NT aggregate counts differ from frozen geometry')
            if modern:
                receiver_processes=[p for p in processes if p['role']=='receiver']
                receiver=proof['receiver_result'];accepted=counts['receiver_packets']
                fields=dict(ids,schema_version=1,input_key=int(rings['raw']['key'],16),
                    committed_bytes=accepted*record,
                    committed_blocks=_ceil(accepted,block_bytes['raw']//record))
                if (len(receiver_processes)!=1 or receiver_processes[0]['owner']!=owner or
                        receiver_processes[0]['state']!='EXITED' or receiver_processes[0]['returncode']!=0 or
                        receiver.get('pid')!=receiver_processes[0]['process']['pid'] or
                        any(type(receiver.get(k)) is not type(v) or receiver[k]!=v for k,v in fields.items()) or
                        receiver.get('ok') is not True or receiver.get('eod') is not True):
                    raise ValueError('actual receiver owner, bytes, blocks/tail or EOD differs from experiment')
                match=profile['flow']['match']
                resolved=dict(ids,samples_per_packet=EXPERIMENT_PACKET,
                    observation=dict(observation,first_channel_id=assignment['first_channel_id'],nchan=assignment['nchan']),
                    receiver=dict(profile['receiver'],destination_ip=match['destination_ip'],
                                  destination_port=match['destination_port']))
                plan='compiled/resolved_observation.json';argv=receiver_processes[0]['argv']
                if (canonical(proof['resolved_receiver'])!=canonical(resolved) or
                        argv.count('--plan')!=1 or argv[argv.index('--plan')+1:argv.index('--plan')+2]!=[
                            proof['artifacts'][plan]['path']]):
                    raise ValueError('launched receiver plan has a different endpoint or packet/observation geometry')
                required|={'receiver.result','receiver.argv',plan}
            actual=proof['unpack_result'];storage=actual['storage'];gpu_result=proof['gpu_result']
            if allow_packet_loss:
                for k,v in (('expected_station_packets',expected['expected_packets']),
                        ('missing_station_packets',expected['expected_packets']-counts['unpack_packets']),
                        ('received_records',counts['unpack_packets']),('duplicate_packets',0),('late_packets',0)):
                    if type(storage.get(k)) is not int or storage[k]!=v:
                        raise ValueError('NT packet-loss counters contradict accepted packets')
            integers=((actual.get('expected_groups'),groups),(actual.get('emitted_bytes'),counts['unpack_output_bytes']),
                (storage.get('accepted_packets'),counts['unpack_packets']),(storage.get('emitted_blocks'),blocks),
                (storage.get('emitted_bytes'),counts['unpack_output_bytes']))
            integers+=tuple((gpu_result.get(k),counts[k]) for k in ('input_bytes','output_bytes','published_blocks'))
            accepted=actual.get('station_accepted_packets');highest=actual.get('station_highest_ordinals')
            if (any(type(n) is not int or n!=v for n,v in integers) or
                    actual.get('station_ids')!=observation['station_ids'] or
                    type(accepted) is not list or len(accepted)!=len(observation['station_ids']) or
                    any(type(n) is not int or (not 0<n<=groups if allow_packet_loss else n!=groups) for n in accepted) or
                    accepted!=counts.get('station_accepted_packets') or
                    type(highest) is not list or len(highest)!=len(accepted) or
                    any(type(n) is not int or n!=groups-1 for n in highest) or
                    highest!=counts.get('station_highest_ordinals') or
                    any(actual.get(k) is not True for k in ('input_eod','eod')) or
                    any(gpu_result.get(k) is not True for k in ('input_eod','output_eod'))):
                raise ValueError('NT actual unpack/GPU counts or EOD contradict aggregate/frozen geometry')
            required|={'unpack.result','gpu.result','gpu.metrics'}
        elif proof.get('final_complete') is not False:
            raise ValueError('NT stopped/failed instance cannot claim final completeness')
        retained=proof.get('artifacts',{})
        if not required<=set(retained) or any(a not in artifacts for a in retained.values()):
            raise ValueError('NT raw evidence artifacts missing')

    def _can_continue_packet_loss(self,result):
        if not getattr(self,'continue_packet_loss',False):return False
        failure=result.get('first_failure')
        if (result.get('case')!='all_ready' or result.get('TEST_RESULT')!='FAIL' or
                result.get('CLEANUP_RESULT')!='PASS' or not failure or
                failure.get('type')!='PacketLossFailure' or failure.get('classification')!='PRODUCT_FAIL' or
                failure.get('stage')!='functional' or result.get('failures')!=[failure]):return False
        status=result.get('final_status',{});cleanup=result.get('cleanup_evidence',{})
        if (status.get('phase')!='FINISHED' or status.get('result')!='PASS' or
                status.get('unknown_instances')!=[] or not status.get('instances') or
                any(i.get('state')!='COMPLETED' or i.get('possibly_owned') is not False or
                    i.get('cleanup')!='CONFIRMED' for i in status['instances']) or
                any(cleanup.get(k) is not True for k in
                    ('processes_gone','descendants_gone','resources_gone','sender_processes_gone'))):return False
        try:self._verify_collection(result['collection'],status,'all_ready',allow_packet_loss=True)
        except PacketLossFailure:return True
        except (ValueError,KeyError,TypeError,StopIteration):return False
        return False

    def _verify_rollback_history(self,plan):
        target=(plan['server_id'],plan['gpu_id'])
        rejected=[(index,entry) for index,entry in enumerate(self._host_trace)
                  if entry['command']['operation']=='prepare' and tuple(entry['instance'])==target]
        if len(rejected)!=1:
            raise AcceptanceFailure('PRODUCT_FAIL','designated prepare failure was not dispatched exactly once')
        index,entry=rejected[0];report=entry['report']
        if report['state']!='FAILED' or report['error']!=plan['expected_error'] or report['outcome']!='NOT_APPLIED':
            raise AcceptanceFailure('PRODUCT_FAIL','designated prepare failure reason/state mismatch')
        ready={tuple(e['instance']):e['report']['generation'] for e in self._host_trace[:index]
               if e['command']['operation']=='prepare' and e['report']['state']=='READY' and
               e['report']['outcome']=='APPLIED' and e['report']['generation'] is not None}
        if self.suite['schema_version']==2:
            earlier=[(a['server_id'],a['gpu_id']) for a in self._active_context['assignments']][:-1]
            prepares=[e for e in self._host_trace[:index] if e['command']['operation']=='prepare']
            if len(prepares)!=3 or [tuple(e['instance']) for e in prepares]!=earlier or set(ready)!=set(earlier):
                raise AcceptanceFailure('PRODUCT_FAIL','rollback requires all three earlier participants READY')
        if not ready:
            raise AcceptanceFailure('PRODUCT_FAIL','rollback lacked a previously READY participant')
        for key,generation in ready.items():
            stopped=any(tuple(e['instance'])==key and e['command']['operation']=='stop' and
                e['report']['generation']==generation and e['report']['state'] in ('FAILED','INTERRUPTED') and
                e['report']['cleanup']=='CONFIRMED' for e in self._host_trace[index+1:])
            if not stopped:raise AcceptanceFailure('PRODUCT_FAIL','previously READY owner lacked confirmed rollback stop')
        return ready

    def _verify_rollback_resources(self,ready,collection):
        roles={'compiler','ring-raw','ring-compute','ring-output','sink','gpu','unpack','receiver'}
        rows={(row['server_id'],row['gpu_id']):row for row in collection['launches']}
        for key,generation in ready.items():
            row=rows.get(key,{})
            claim=row.get('claim',{});owner=claim.get('owner',{})
            processes=row.get('processes',[]);rings=row.get('ring_tokens',[])
            if (owner.get('generation')!=generation or claim.get('released') is not True or
                    len(processes)!=len(roles) or {p['role'] for p in processes}!=roles or
                    any(p['owner']!=owner or p['state']!='EXITED' or type(p['returncode']) is not int
                        for p in processes) or row.get('ipc_absent') is not True):
                raise AcceptanceFailure('PRODUCT_FAIL','rollback lacked exact process/reap/IPC evidence')
            identities=[]
            for process in processes:
                identity=process.get('process',{})
                integers=('pid','start_ticks','uid','pgid','sid')
                if (any(type(identity.get(k)) is not int or identity[k]<0 for k in integers) or
                        any(identity.get(k)==0 for k in ('pid','pgid','sid')) or
                        type(identity.get('boot_id')) is not str or not identity['boot_id']):
                    raise AcceptanceFailure('PRODUCT_FAIL','rollback process identity incomplete')
                identities.append((identity['boot_id'],identity['pid'],identity['start_ticks']))
            if len(set(identities))!=len(identities) or next(p for p in processes if p['role']=='compiler')['returncode']!=0:
                raise AcceptanceFailure('PRODUCT_FAIL','rollback compiler or process identity invalid')
            cleanup=claim.get('cleanup_evidence',{})
            if cleanup.get('owner')!=owner or any(cleanup.get(k) is not True for k in
                    ('processes_gone','descendants_gone','resources_gone')):
                raise AcceptanceFailure('PRODUCT_FAIL','rollback claim release attestation incomplete')
            if len(rings)!=3 or {r['role'] for r in rings}!={'raw','compute','output'}:
                raise AcceptanceFailure('PRODUCT_FAIL','rollback lacked three created ring footprints')
            for ring in rings:
                token=ring['token'];creator=next(p for p in processes if p['role']=='ring-'+ring['role'])
                identity=token['identity']
                if (creator['returncode']!=0 or identity['owner']!=owner or not token['objects'] or
                        any(identity.get(k)!=v for k,v in creator['process'].items())):
                    raise AcceptanceFailure('PRODUCT_FAIL','rollback ring creator identity mismatch')

    def _configured_fault(self,plans,bundle,document,run_id):
        if type(plans) is not list or len(plans)!=1:
            raise AcceptanceFailure('HARNESS_FAIL','runtime failure requires exactly one preinstalled target')
        plan=plans[0]
        fields={'binding','role','signal','after_running_seconds','deployment_sha256'}
        binding=plan.get('binding',{})
        names={'run_id','bundle_id','server_id','gpu_id','observation_sha256'}
        if (set(plan)!=fields or set(binding)!=names or type(binding.get('gpu_id')) is not int or
                plan['role']!='gpu' or plan['signal']!='SIGKILL' or
                type(plan['after_running_seconds']) not in (int,float) or
                not math.isfinite(plan['after_running_seconds']) or plan['after_running_seconds']<0 or
                Decimal(str(plan['after_running_seconds']))>=Decimal(str(document['observation']['duration_seconds'])) or
                type(plan['deployment_sha256']) is not str or not re.fullmatch('[0-9a-f]{64}',plan['deployment_sha256'])):
            raise AcceptanceFailure('HARNESS_FAIL','invalid preinstalled GPU fault declaration')
        selected=[i for i in bundle['instances'] if (i['server_id'],i['gpu_id'])==
                  (binding['server_id'],binding['gpu_id'])]
        expected=(dict(run_id=run_id,bundle_id=bundle['bundle_id'],server_id=selected[0]['server_id'],
                  gpu_id=selected[0]['gpu_id'],observation_sha256=selected[0]['observation_sha256']) if len(selected)==1 else None)
        if expected is None or canonical(binding)!=canonical(expected):
            raise AcceptanceFailure('HARNESS_FAIL','fault declaration does not match installed observation binding')
        if self.suite['schema_version']==2:
            repetitions=next(c['repetitions'] for c in self.suite['cases'] if c['name']=='runtime_failure')
            repetition=next(index for index,item in enumerate(repetitions) if item['run_id']==run_id)
            target=bundle['instances'][(0,2,3)[repetition]]
            if (binding['server_id'],binding['gpu_id'])!=(target['server_id'],target['gpu_id']):
                raise AcceptanceFailure('HARNESS_FAIL','runtime fault target does not match campaign repetition')
        return copy.deepcopy(plan)

    def _runtime_failed_target(self,status,plan,terminal=False):
        target=(plan['binding']['server_id'],plan['binding']['gpu_id'])
        failed={(i['server_id'],i['gpu_id']) for i in status['failed_instances']}
        if failed and failed!={target}:
            raise AcceptanceFailure('PRODUCT_FAIL','runtime failure occurred on an unconfigured instance')
        peers=[i for i in status['instances'] if (i['server_id'],i['gpu_id'])!=target]
        if terminal:
            target_status=next(i for i in status['instances'] if (i['server_id'],i['gpu_id'])==target)
            if failed!={target} or target_status['state']!='FAILED' or not peers or any(i['state']!='COMPLETED' for i in peers):
                raise AcceptanceFailure('PRODUCT_FAIL','configured target failure or healthy peer completion missing')
        return failed=={target} and any(i['state']=='RUNNING' and not i['failed'] for i in peers)

    def _verify_runtime_fault(self,plan,collection,status):
        self._runtime_failed_target(status,plan,terminal=True)
        if canonical(collection.get('fault_targets',[]))!=canonical([plan]):
            raise AcceptanceFailure('HARNESS_FAIL','preinstalled fault declaration changed after preflight')
        records=collection.get('fault_records',[])
        if type(records) is not list or len(records)!=1:
            raise AcceptanceFailure('HARNESS_FAIL','fixed GPU fault proof is missing or ambiguous')
        key=(plan['binding']['server_id'],plan['binding']['gpu_id'])
        instance=next(i for i in status['instances'] if (i['server_id'],i['gpu_id'])==key)
        owner=dict(plan['binding'],generation=instance['generation'])
        record=records[0]
        if (type(record.get('gpu_id')) is not int or (record.get('server_id'),record['gpu_id'])!=key or
                record.get('generation')!=owner['generation']):
            raise AcceptanceFailure('HARNESS_FAIL','fault record target/generation mismatch')
        rows=[r for r in collection['launches'] if (r['server_id'],r['gpu_id'])==key]
        processes=rows[0].get('processes',[]) if len(rows)==1 else []
        gpu=[p for p in processes if p.get('role')=='gpu']
        if len(gpu)!=1 or canonical(gpu[0].get('owner'))!=canonical(owner):
            raise AcceptanceFailure('HARNESS_FAIL','fault GPU process ledger is missing or foreign')
        process=gpu[0];identity=process.get('process',{})
        integers=('pid','start_ticks','uid','pgid','sid')
        if (set(identity)!=set(integers)|{'boot_id'} or
                any(type(identity.get(k)) is not int or identity[k]<0 for k in integers) or
                any(identity.get(k)==0 for k in ('pid','pgid','sid')) or
                type(identity.get('boot_id')) is not str or not identity['boot_id']):
            raise AcceptanceFailure('HARNESS_FAIL','fault process fingerprint is incomplete')
        expected_identity=dict(identity,owner=owner,role='gpu')
        expected_proof=dict(owner=owner,identity=expected_identity,role='gpu',signal='SIGKILL')
        if canonical(record.get('proof'))!=canonical(expected_proof):
            raise AcceptanceFailure('HARNESS_FAIL','fixed fault proof does not match retained GPU identity')
        if process.get('state')!='EXITED' or type(process.get('returncode')) is not int or process['returncode']!=-9:
            raise AcceptanceFailure('PRODUCT_FAIL','configured GPU lacks authoritative SIGKILL exit evidence')
        claim=rows[0].get('claim',{});cleanup=claim.get('cleanup_evidence',{})
        if (canonical(claim.get('owner'))!=canonical(owner) or claim.get('released') is not True or
                canonical(cleanup.get('owner'))!=canonical(owner) or
                canonical(cleanup.get('resources'))!=canonical(claim.get('resources')) or
                any(cleanup.get(k) is not True for k in ('processes_gone','descendants_gone','resources_gone'))):
            raise AcceptanceFailure('HARNESS_FAIL','fault owner cleanup attestation missing')
        artifact=record.get('artifact',{})
        _absolute(artifact.get('path'))
        if (type(artifact.get('sha256')) is not str or not re.fullmatch('[0-9a-f]{64}',artifact['sha256']) or
                not any(canonical(a)==canonical(artifact) for a in collection['artifacts'])):
            raise AcceptanceFailure('HARNESS_FAIL','raw fixed fault artifact identity missing')

    def _failure(self,error,stage):
        classification=getattr(error,'classification','HARNESS_FAIL')
        failure=dict(stage=stage,type=type(error).__name__,detail=str(error),classification=classification)
        if self.evidence['first_failure'] is None:
            self.evidence['first_failure']=failure
            self.evidence['FAILURE_CLASSIFICATION']=classification
        self.evidence['failures'].append(failure)
        self._event('failure',failure=failure)

    def _one(self,case,item,directory,recover):
        self.evidence=dict(case=case['name'],run_id=item['run_id'],TEST_RESULT='INCOMPLETE',
                           CLEANUP_RESULT='NOT_REQUIRED',first_failure=None,failures=[],
                           FAILURE_CLASSIFICATION=None,collection=None,final_status=None)
        self.event_path=directory/'events.jsonl'
        context=dict(identity=self.suite['identity'],suite_id=self.suite['suite_id'],
                     run_id=item['run_id'],case=case['name'])
        if recover and self.event_path.exists():
            with self.event_path.open('rb') as stream:
                for line in stream:
                    event=_decode(line)
                    if event['event']=='failure':
                        self.evidence['failures'].append(event['failure'])
                        if self.evidence['first_failure'] is None:
                            self.evidence['first_failure']=event['failure']
                            classification=event['failure'].get('classification','HARNESS_FAIL')
                            self.evidence['FAILURE_CLASSIFICATION']=classification
                            self.evidence['TEST_RESULT']=failure_result(classification)
        self._event('resume' if recover else 'begin',context=context)
        inputs=self.inputs[item['run_id']]
        bundle=inputs['bundle'];document=inputs['global_document']
        self.evidence['binding']=self._binding(case,item)
        self.evidence['input_identities']=inputs['input_identities']
        if 'duration' in inputs:self.evidence['duration']=inputs['duration']
        if not (directory/'inputs.json').exists():_write_new(directory/'inputs.json',inputs)
        context.update(bundle_id=bundle['bundle_id'],observation=document['observation'],
            bundle_manifest_sha256=inputs['input_identities']['bundle_manifest_sha256'],
            samples_per_packet=document['wire']['samples_per_packet'],samples_per_block=document['time_grid']['samples_per_block'],assignments=document['assignments'],
            destinations=[dict(server_id=i['server_id'],gpu_id=i['gpu_id'],match=i['deployment']['flow']['match'])
                          for i in bundle['instances']])
        if self.experiment is not None:
            context.update(experiment_sha256=self.suite['experiment_sha256'],
                experiment_senders=inputs['experiment_senders'],receiver_bindings=[
                    {k:i[k] for k in ('server_id','gpu_id','observation_sha256')} for i in bundle['instances']])
        self._active_context=context
        self._senders_armed=False
        self._host_trace=[]
        if case['name']=='prepare_rollback':context['prepare_failure']=item['prepare_failure']
        self.controller=self._open(directory/'controller.sqlite')
        dispatched=recover
        fixture_used=recover
        try:
            if recover:
                # A pre-effect intent may already have acted. Only query/cleanup.
                status=self._reconcile()
                self.evidence['final_status']=status
            else:
                self._schedule_gate(document)
                reason=None if self.experiment is not None else self._topology(case['name'],bundle)
                if self.fixture is None:reason=reason or 'fixed acceptance peer not configured'
                if reason:
                    self.evidence.update(TEST_RESULT='UNSUPPORTED',unsupported_reason=reason)
                    return
                checked=self._fixture('check',context)
                if checked.get('supported') is not True:
                    self.evidence.update(TEST_RESULT='UNSUPPORTED',unsupported_reason=checked.get('reason'))
                    return
                if case['name']=='prepare_rollback':
                    negative=checked.get('negative_fixtures',[])
                    if len(negative)!=1:
                        raise AcceptanceFailure('HARNESS_FAIL','preinstalled negative fixture identity missing')
                    self.evidence['negative_fixture']=negative[0]
                if case['name']=='runtime_failure':
                    fault=self._configured_fault(checked.get('fault_targets',[]),bundle,document,item['run_id'])
                    self.evidence['configured_fault']=fault
                    context['target']=[fault['binding']['server_id'],fault['binding']['gpu_id']]
                self._schedule_gate(document)
                self.controller.register_run(item['run_id'],bundle,document)
                self._event('registered',bundle_id=bundle['bundle_id'])
                dispatched=True
                fixture_used=True
                self._awaiting_ready=True
                status=self._request('prepare')
                if case['name']=='prepare_rollback':
                    status=self._until(lambda s:s['phase']=='FINISHED',self.suite['case_timeout_seconds'])
                    if status['result']!='FAILED':raise AcceptanceFailure('PRODUCT_FAIL','prepare rollback did not fail')
                    ready=self._verify_rollback_history(item['prepare_failure'])
                else:
                    status=self._until(lambda s:s['phase']=='READY',self.suite['case_timeout_seconds'])
                    if not all(i['state']=='READY' and i['fresh'] for i in status['instances']):
                        raise ValueError('all-ready barrier absent')
                    self._schedule_gate(document)
                    self._fixture('arm',context)
                    self._senders_armed=True
                    self._sender_health()
                    self._schedule_gate(document)
                    self._awaiting_ready=False
                    status=self._request('start')
                    if case['name']=='disconnect_reconnect':
                        self._until(lambda s:all(i['state']=='RUNNING' for i in s['instances']),
                                    self.suite['case_timeout_seconds'])
                        self.controller.close()
                        self._event('controller_disconnected')
                        self.sleep(self.suite['poll_interval_seconds'])
                        self.controller=self._open(directory/'controller.sqlite')
                        status=self._reconcile()
                    if case['name']=='runtime_failure':
                        status=self._until(lambda s:all(i['state']=='RUNNING' for i in s['instances']),
                                           self.suite['case_timeout_seconds'])
                        self._fixture('inject',context)
                        status=self._until(lambda s:self._runtime_failed_target(s,fault),
                            self.suite['case_timeout_seconds'])
                        self._event('healthy_peer_continues',status=status)
                    if case['name'] in ('manual_graceful','manual_force'):
                        self._until(lambda s:all(i['state']=='RUNNING' for i in s['instances']),
                                    self.suite['case_timeout_seconds'])
                        if self.suite['schema_version']==2:self._wait_processed_outputs()
                        self._request('stop','graceful' if case['name']=='manual_graceful' else 'force')
                    status=self._until(lambda s:s['phase']=='FINISHED',self.suite['case_timeout_seconds'])
                    wanted=('INTERRUPTED' if case['name'].startswith('manual_') else
                            'PARTIAL_FAILED' if case['name']=='runtime_failure' else 'PASS')
                    if status['result']!=wanted:raise AcceptanceFailure('PRODUCT_FAIL','unexpected run result '+str(status['result']))
                self.evidence['final_status']=status
                collection=self._fixture('collect',context)
                self.evidence['collection']=collection
                if case['name']=='prepare_rollback' and collection.get('negative_fixtures')!=[self.evidence['negative_fixture']]:
                    raise AcceptanceFailure('HARNESS_FAIL','negative fixture identity changed after preflight')
                self._verify_collection(collection,status,case['name'],allow_packet_loss=self.continue_packet_loss)
                if case['name']=='prepare_rollback':self._verify_rollback_resources(ready,collection)
                if case['name']=='runtime_failure':self._verify_runtime_fault(fault,collection,status)
                self.evidence['TEST_RESULT']='PASS'
        except Exception as error:
            self._failure(error,'functional')
            self.evidence['TEST_RESULT']=failure_result(self.evidence['FAILURE_CLASSIFICATION'])
        finally:
            self._awaiting_ready=False
            self._senders_armed=False
            # BaseException deliberately leaves append-only intent for --resume;
            # never claim cleanup after an interrupted controller process.
            if sys.exc_info()[0] is None:
                if dispatched:
                    try:
                        status=self._reconcile()
                        if status['phase']!='FINISHED':
                            self._request('stop','force')
                            status=self._until(lambda s:s['phase']=='FINISHED',self.suite['cleanup_timeout_seconds'])
                        self.evidence['final_status']=status
                        if any(i['possibly_owned'] or i['cleanup'] not in ('CONFIRMED','NOT_REQUIRED') for i in status['instances']):
                            raise ValueError('pipeline ownership cleanup unresolved')
                        self.evidence['CLEANUP_RESULT']='PASS'
                    except Exception as error:
                        self._failure(error,'cleanup')
                        self.evidence['CLEANUP_RESULT']='FAIL'
                    if fixture_used:
                        try:
                            cleaned=self._fixture('cleanup',context)
                            self.evidence['cleanup_evidence']=cleaned
                            flags=('processes_gone','descendants_gone','resources_gone','sender_processes_gone')
                            if any(cleaned.get(k) is not True for k in flags):
                                raise ValueError('exact owned fixture/supervisor cleanup unresolved')
                            if self.experiment is not None:self._verify_experiment_cleanup(cleaned,item['run_id'])
                        except Exception as error:
                            self._failure(error,'fixture_cleanup')
                            self.evidence['CLEANUP_RESULT']='FAIL'
                self._event('finished',result=self.evidence)
                _write_new(directory/'result.json',self.evidence)
            self.controller.close()

    def _preflight(self):
        # Validate every immutable binding before the first remote allocation.
        if self.resume:
            run_ids={i['run_id'] for case in self.suite['cases'] for i in case['repetitions']}
            for summary in self.output.glob('summary-*.json'):
                limit=LIMIT*sum(len(c['repetitions']) for c in self.suite['cases'])
                for run in read_json(summary,limit=limit)['runs']:
                    if self.experiment is not None and run.get('run_id') not in run_ids:
                        raise ValueError('foreign run in existing experiment summary')
                    path=self.output/run['run_id']/'result.json'
                    if not path.is_file():
                        raise ValueError('missing completed run evidence: '+run['run_id'])
                    if self.experiment is not None and (run.get('evidence_path')!=str(path.relative_to(self.output)) or
                            run.get('evidence_sha256')!=hashlib.sha256(path.read_bytes()).hexdigest()):
                        raise ValueError('cached result evidence SHA256 mismatch: '+run['run_id'])
        with tempfile.TemporaryDirectory(prefix='ms07-acceptance-bindings-') as scratch:
            controller=self._open(Path(scratch).resolve()/'validation.sqlite')
            try:
                campaign_order=None
                previous_utc=None
                for case in self.suite['cases']:
                    for repetition,item in enumerate(case['repetitions'],1):
                        saved=self.output/item['run_id']/'inputs.json'
                        if self.experiment is None and self.resume and saved.exists():inputs=read_json(saved)
                        else:
                            bundle_path=Path(item['bundle_path'])/'bundle.json'
                            inputs=dict(bundle=read_json(bundle_path),global_document=read_json(item['global_path']),
                                input_identities=dict(bundle_sha256=hashlib.sha256(bundle_path.read_bytes()).hexdigest(),
                                    bundle_manifest_sha256=hashlib.sha256((Path(item['bundle_path'])/'MANIFEST.sha256').read_bytes()).hexdigest(),
                                    global_sha256=hashlib.sha256(Path(item['global_path']).read_bytes()).hexdigest()))
                        if self.experiment is not None:
                            if inputs['input_identities']!=item['input_identities']:
                                raise ValueError('experiment installed input SHA256 identity mismatch')
                            root=Path(item['bundle_path'])
                            if Path(item['global_path'])!=root/'global-observation.json':
                                raise ValueError('experiment global observation must be the installed bundle input')
                            _manifest(root)
                            inputs['duration']=self._experiment_geometry(inputs['bundle'],inputs['global_document'],
                                item['run_id'],repetition)
                            inputs['experiment_senders']=self._experiment_sender_plan(inputs['bundle'],inputs['global_document'])
                            inputs['input_identities'].update(experiment_sha256=self.suite['experiment_sha256'],
                                phase0_sha256=self.suite['phase0_sha256'])
                            if self.resume and saved.exists() and canonical(inputs)!=canonical(read_json(saved)):
                                raise ValueError('resumed experiment inputs differ from the frozen identity')
                        if self.suite['schema_version']==2:
                            order=self._campaign_geometry(inputs['bundle'],inputs['global_document'])
                            if campaign_order is not None and order!=campaign_order:
                                raise ValueError('four-instance campaign participant binding changed')
                            campaign_order=order
                        if self.suite['suite_id'] in NT_SUITES:
                            utc=datetime.datetime.strptime(inputs['global_document']['observation']['utc_start'],
                                '%Y-%m-%d-%H:%M:%S').replace(tzinfo=datetime.timezone.utc)
                            if previous_utc is not None and (utc-previous_utc).total_seconds()!=120:
                                raise ValueError('NT campaign frozen UTC slots must be 120 seconds apart')
                            previous_utc=utc
                            if not (self.resume and saved.exists()):
                                path=Path(item['bundle_path']).parents[2]/'expectations.json'
                                expectations=read_json(path);facts=expectations['environment_evidence']
                                if ('normal_repetitions' in expectations and
                                        (not self.normal_only or expectations['normal_repetitions']!=self.normal_repetitions)):
                                    raise ValueError('generated normal repetition selection mismatch')
                                if not re.fullmatch('[0-9a-f]{64}',facts['sha256']):raise ValueError('Phase0 identity missing')
                                inputs['input_identities'].update(campaign_expectations_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                                    phase0_sha256=facts['sha256'])
                                if 'duration' in expectations:
                                    duration=expectations['duration']
                                    wanted=(dict(requested_seconds='60',effective_seconds='60.000256',
                                        alignment='ceil_to_packet_group',padding_samples=256)
                                        if inputs['global_document']['observation']['duration_seconds']=='60.000256' else
                                        dict(requested_seconds='16.777728',effective_seconds='16.777728',
                                            alignment='ceil_to_packet_group',padding_samples=0))
                                    if duration!=wanted:raise ValueError('campaign duration provenance mismatch')
                                    inputs['duration']=duration
                                elif self.suite['suite_id']==P3_QTHS1_NT_SUITE:
                                    raise ValueError('qths1-only duration provenance missing')
                        controller.register_run(item['run_id'],inputs['bundle'],inputs['global_document'])
                        if case['name']=='prepare_rollback':
                            target=(item['prepare_failure']['server_id'],item['prepare_failure']['gpu_id'])
                            order=[(i['server_id'],i['gpu_id']) for i in inputs['bundle']['instances']]
                            if self.suite['schema_version']==2 and target!=order[-1]:
                                raise ValueError('prepare failure target must be the last participant')
                            if target not in order or order.index(target)==0:
                                raise ValueError('prepare failure target must be installed and follow a healthy participant')
                        self.inputs[item['run_id']]=inputs
                # Check every reused final result before any lifecycle/fixture effect.
                for case in self.suite['cases']:
                    for item in case['repetitions']:
                        path=self.output/item['run_id']/'result.json'
                        if path.exists():self._cached_result(case,item,path)
            finally:controller.close()

    def run(self):
        self.output.mkdir(mode=0o700,parents=True,exist_ok=True)
        lock_path=self.output/'campaign.lock'
        with lock_path.open('a+b') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            identity_path=self.output/'suite.json'
            mode_path=self.output/'execution-mode.json'
            mode=self._mode()
            if identity_path.exists():
                if not self.resume:raise ValueError('campaign exists; explicit --resume required')
                if read_json(identity_path)!=self.suite:raise ValueError('campaign immutable suite mismatch')
                recorded=read_json(mode_path) if mode_path.exists() else dict(normal_only=False)
                if canonical(recorded)!=canonical(mode):raise ValueError('campaign execution mode mismatch')
            else:
                if self.resume:raise ValueError('cannot resume nonexistent campaign')
                _write_new(mode_path,mode)
                _write_new(identity_path,self.suite)
            self._preflight()
            if self.adapter is None:
                self.adapter=SSHHostAdapter(self.suite['endpoints'],ssh_path=self.suite['ssh_path'],
                                           timeout_seconds=self.suite['transport_timeout_seconds'])
            if self.fixture is None and self.suite.get('fixture_endpoints'):
                self.fixture=PeerFixture(self.suite)
            results=[];resumed_incomplete=False
            cases=[case for case in self.suite['cases'] if not self.normal_only or case['name']=='all_ready']
            for case in cases:
                for repetition,item in enumerate(case['repetitions'],1):
                    if self.normal_only and repetition not in self.normal_repetitions:continue
                    directory=self.output/item['run_id']
                    path=directory/'result.json'
                    if path.exists():
                        result=self._cached_result(case,item,path)
                    elif resumed_incomplete:
                        continue
                    else:
                        existed=directory.exists()
                        directory.mkdir(mode=0o700,exist_ok=True)
                        self._one(case,item,directory,existed)
                        result=read_json(path)
                        resumed_incomplete=existed
                    result=dict(result,evidence_path=str(path.relative_to(self.output)),
                                evidence_sha256=hashlib.sha256(path.read_bytes()).hexdigest())
                    results.append(result)
                    if not self._can_continue_packet_loss(result) and (result['CLEANUP_RESULT']=='FAIL' or result['first_failure'] is not None or
                            (self.suite['schema_version'] in (2,3) and
                             (result['TEST_RESULT']!='PASS' or result['CLEANUP_RESULT']!='PASS'))):break
                if results and not self.normal_only and (results[-1]['CLEANUP_RESULT']=='FAIL' or
                        (self.suite['schema_version']==2 and (results[-1]['first_failure'] is not None or
                         results[-1]['TEST_RESULT']!='PASS' or results[-1]['CLEANUP_RESULT']!='PASS')) or
                        (self.suite['schema_version']==2 and case['name']=='all_ready' and
                         (len(results)!=3 or any(r['TEST_RESULT']!='PASS' or
                          r['CLEANUP_RESULT']!='PASS' or r['first_failure'] is not None for r in results)))):break
            retirement=dict(host_supervisors_gone=True,state='NOT_REQUIRED')
            if self.fixture is not None and any(r['CLEANUP_RESULT']!='NOT_REQUIRED' for r in results):
                try:
                    context=dict(identity=self.suite['identity'],suite_id=self.suite['suite_id'],
                                 run_id=results[-1]['run_id'],case=results[-1]['case'])
                    retirement=self.fixture.perform('retire',context)
                    if retirement.get('host_supervisors_gone') is not True:
                        raise ValueError('batch host supervisor retirement unresolved')
                except Exception as error:
                    retirement=dict(host_supervisors_gone=False,error=str(error))
            required=('all_ready',) if self.normal_only else P3_CASES if self.suite['schema_version']==2 else CASES
            expected={(case['name'],item['run_id']) for case in cases for repetition,item in enumerate(case['repetitions'],1)
                      if not self.normal_only or repetition in self.normal_repetitions}
            observed=[(result['case'],result['run_id']) for result in results]
            complete=({c['name'] for c in cases}==set(required) and
                  len(observed)==len(expected) and len(set(observed))==len(observed) and
                  set(observed)==expected)
            failures=[failure for result in results for failure in result.get('failures',[])]
            if not retirement['host_supervisors_gone']:
                failures.append(dict(stage='retirement',classification='HARNESS_FAIL',detail=retirement.get('error')))
            counts={kind:sum(f.get('classification','HARNESS_FAIL')==kind for f in failures) for kind in FAILURE_CLASSES}
            first=next((r['first_failure'] for r in results if r['first_failure'] is not None),None)
            if first is None and failures:first=failures[0]
            outcome=(failure_result(first.get('classification','HARNESS_FAIL')) if first else
                     'PASS' if complete and all(r['TEST_RESULT']=='PASS' and r['CLEANUP_RESULT']=='PASS'
                                            for r in results) else 'INCOMPLETE')
            report=dict(schema_version=1,suite_id=self.suite['suite_id'],identity=self.suite['identity'],
                        scope='FUNCTIONAL_NON_SATURATION',FAILURE_COUNTS=counts,first_failure=first,
                        runner_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                        TEST_RESULT=outcome,CLEANUP_RESULT='FAIL' if not retirement['host_supervisors_gone'] or any(r['CLEANUP_RESULT']=='FAIL' for r in results) else 'PASS',
                        retirement=retirement,
                        RESULT_NOTIFICATION='NOT_ATTEMPTED',status='REVIEW_PENDING',runs=results)
            if self.suite['schema_version'] in (2,3):
                report.update(campaign_id=self.suite['campaign_id'],required_cases=self.suite['required_cases'])
            if self.experiment is not None:
                report.update(experiment_sha256=self.suite['experiment_sha256'],phase0_sha256=self.suite['phase0_sha256'],
                              sender_rate_tolerance_ppm=self.experiment['rate_tolerance_ppm'])
            if self.normal_only:
                report.update(scope='NORMAL_ONLY',selected_cases=['all_ready'],full_campaign_complete=False,
                    selected_repetitions=self.normal_repetitions,continue_packet_loss=self.continue_packet_loss,
                    selected_repetitions_complete=complete,
                    normal_three_complete=complete and self.normal_repetitions==[1,2,3] and outcome=='PASS',
                    not_run_repetitions=[n for n in (1,2,3) if n not in self.normal_repetitions],
                    not_run_cases={name:'NOT_RUN' for name in (P3_CASES if self.suite['suite_id']==P3_NORMAL_NT_SUITE
                        else [c['name'] for c in self.suite['cases']]) if name!='all_ready'})
            # Reports are immutable per invocation; original case evidence remains.
            index=1
            while (self.output/('summary-{}.json'.format(index))).exists():index+=1
            _write_new(self.output/('summary-{}.json'.format(index)),report)
            return report


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--suite',required=True)
    parser.add_argument('--output',required=True)
    parser.add_argument('--resume',action='store_true')
    parser.add_argument('--normal-only',action='store_true',help='schema2: run only the three all_ready repetitions')
    parser.add_argument('--normal-repetitions',nargs='+',type=int,choices=(1,2,3),help='selected normal repetition numbers, in increasing order')
    parser.add_argument('--continue-packet-loss',action='store_true',help='normal NT only: continue after fully verified packet loss and clean cleanup; retain FAIL')
    parser.add_argument('--experiment',help='original experiment JSON required for a schema3 suite and its resume')
    args=parser.parse_args()
    try:
        result=AcceptanceRunner(args.suite,args.output,resume=args.resume,normal_only=args.normal_only,
            normal_repetitions=args.normal_repetitions,continue_packet_loss=args.continue_packet_loss,
            experiment=args.experiment).run()
        print(json.dumps(result,sort_keys=True,allow_nan=False))
        return 0 if result['TEST_RESULT']=='PASS' else 2
    except Exception as error:
        print(json.dumps(dict(TEST_RESULT='HARNESS_FAIL',error=str(error)),sort_keys=True))
        return 1


if __name__=='__main__':
    sys.exit(main())
