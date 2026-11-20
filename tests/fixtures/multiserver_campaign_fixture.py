#!/usr/bin/env python3
"""Generate immutable P3 inputs locally; never SSH, build, or run a pipeline.

Installed binary pins and HF authentication are operator facts, not discoveries.
The output can be copied intact to campaign_root on HF and all four peer hosts.
"""
import argparse
import copy
import datetime
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / 'scripts'), str(ROOT / 'tests')]
from multiserver_fixture import deployment_example, global_example, write_weight_fixture
from scripts.multiserver.bundle import (_canonical, _publish_exclusive, _read_json,
    _safe_path, _sha_file, build_bundle)
from scripts.multiserver_acceptance import (load_suite, normal_repetition_selection,
    P3_CASES, P3_CAMPAIGN, P3_NT_SUITE, P3_NORMAL_NT_SUITE, P3_QTHS1_NT_SUITE,
    EXPERIMENT_CAMPAIGN, EXPERIMENT_PACKET, EXPERIMENT_BLOCK, EXPERIMENT_INTEGRATION,
    EXPERIMENT_RINGS, EXPERIMENT_EXECUTION, EXPERIMENT_SENDERS, load_experiment,
    experiment_channels, experiment_duration, experiment_flow, experiment_sender,
    experiment_sender_bytes, experiment_target_bps, experiment_window_end, _digest)
from scripts.multiserver.host_agent import validate_deployment
from scripts.multiserver.deployment import validate_deployment as validate_layout
from scripts.multiserver.pipeline_runtime import ring_footprint
from scripts.multiserver.transport import SSHHostAdapter

RECEIVERS = ('qths1', 'qths2')
SENDERS = EXPERIMENT_SENDERS
UTC_FORMAT = '%Y-%m-%d-%H:%M:%S'


def validate_operator(operator, now, receivers=RECEIVERS):
    if (type(operator) is not dict or set(operator) != {'schema_version', 'campaign_root', 'source_root',
            'first_utc_start', 'slot_seconds', 'identity', 'ssh_path', 'endpoints', 'receivers', 'senders',
            'phase0_path','phase0_sha256'} or
            type(operator['schema_version']) is not int or operator['schema_version'] != 1):
        raise ValueError('explicit P3 operator fields required')
    _canonical(operator)
    for field in ('campaign_root', 'source_root'):
        value = operator[field]
        if (type(value) is not str or not value.startswith('/') or value == '/' or
                str(Path(value)) != value or '..' in Path(value).parts or
                any(ord(c) < 32 for c in value)):
            raise ValueError('canonical non-root absolute ' + field + ' required')
    first = datetime.datetime.strptime(operator['first_utc_start'], UTC_FORMAT).replace(tzinfo=datetime.timezone.utc)
    if first.strftime(UTC_FORMAT) != operator['first_utc_start']:
        raise ValueError('canonical second-resolution UTC required')
    # Second-resolution UTC allows one second of generation/rounding tolerance.
    lead = (first-now).total_seconds()
    if not 119 <= lead <= 125:
        raise ValueError('first UTC must be 120 seconds ahead (119..125 seconds tolerance)')
    if type(operator['slot_seconds']) is not int or operator['slot_seconds'] != 120:
        raise ValueError('fixed lifecycle slot must be 120 seconds')
    if (type(operator['phase0_path']) is not str or not Path(operator['phase0_path']).is_absolute() or
            type(operator['phase0_sha256']) is not str or not re.fullmatch('[0-9a-f]{64}',operator['phase0_sha256'])):
        raise ValueError('explicit Phase0 absolute path and SHA256 required')
    if (set(operator['endpoints']) != set(receivers+SENDERS) or
            set(operator['receivers']) != set(receivers) or set(operator['senders']) != set(SENDERS)):
        raise ValueError('exact observed selected receiver and sender endpoints required')
    for endpoint in operator['endpoints'].values():
        if set(endpoint) != {'ssh_host', 'python_path', 'known_hosts_file'}:
            raise ValueError('existing HF alias/python/known-host endpoint facts required')
    for host in receivers:
        config = operator['receivers'][host]
        if set(config) != {'binaries', 'ipc', 'cpus', 'online_cpus'} or set(config['binaries']) != {
                'compiler', 'numactl', 'dada_db', 'dada_dbnull', 'gpu', 'unpack', 'receiver', 'gpu_probe'}:
            raise ValueError('explicit receiver executable pins required')
        ipc = config['ipc']
        if (set(ipc) != {'max_readers', 'header_buffers', 'exclusive_create'} or
                any(type(ipc[k]) is not int or not 1 <= ipc[k] <= 64 for k in ('max_readers','header_buffers')) or
                ipc['exclusive_create'] is not True):
            raise ValueError('verified exclusive PSRDADA ABI required')
    binaries = [b for h in receivers for b in operator['receivers'][h]['binaries'].values()]
    binaries += list(operator['senders'].values())
    for binary in binaries:
        if (set(binary) != {'path','sha256','leaf'} or binary['leaf'] is not True or
                type(binary['path']) is not str or not binary['path'].startswith('/') or
                '..' in Path(binary['path']).parts or type(binary['sha256']) is not str or
                not re.fullmatch('[0-9a-f]{64}', binary['sha256'])):
            raise ValueError('exact server-verified executable path/SHA/no-fork pin required')
    for sender in SENDERS:
        if Path(operator['senders'][sender]['path']).name != 'fpga_sender_sim':
            raise ValueError('fixed sender executable required')
    return first


def write(path, value, *, serialize=_canonical):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with path.open('xb') as stream:
        os.chmod(path, 0o600)
        stream.write(serialize(value))


def observed_links(evidence, receivers):
    endpoint=evidence['endpoint_facts']
    return dict(senders={name:endpoint[name]['data_ip'] for name in SENDERS},receivers={
        name:dict(ip=endpoint[name]['data_ip'],mac=endpoint[name]['mac'],
            interface=endpoint['receiver_interface'],device=endpoint['rdma_device'],
            verbs_port=endpoint['verbs_port'],mtu=endpoint['MTU']) for name in receivers})


def inventory(evidence, operator, receivers=RECEIVERS, *, experiment=None):
    """Use the supplied current Phase0 facts; never infer GPU NUMA from ordinal."""
    try:
        if evidence['TEST_RESULT']!='PHASE0_COMPLETE':raise ValueError('Phase0 not complete')
        hosts={h['host']:h for h in evidence['hosts']}
        endpoint=evidence['endpoint_facts'];result=dict(schema_version=1,hosts=[])
        for name in receivers:
            observed=hosts[name];facts=endpoint[name];cpu=evidence['operator_cpu_maps'][name]
            if (operator['receivers'][name]['cpus']!=cpu['cpus'] or
                    operator['receivers'][name]['online_cpus']!=cpu['observed_online_cpus']):
                raise ValueError('operator CPU map differs from explicit Phase0')
            if observed['GPU']['rc']!=0:raise ValueError('GPU query failed in Phase0')
            gpus={}
            for line in observed['GPU']['stdout'].splitlines():
                row=[v.strip() for v in line.split(',')];gpu=int(row[0])
                if len(row)!=8 or str(gpu) in gpus:raise ValueError('GPU facts malformed')
                gpus[str(gpu)]=dict(uuid=row[2],vram_bytes=int(row[4].split()[0])*1024**2,
                    numa_node=observed['GPU_affinity']['physical_gpu'+str(gpu)+'_numa'])
                if operator['receivers'][name]['binaries']['gpu_probe']['path']=='':raise ValueError('GPU probe missing')
            if experiment is None:
                if set(gpus)!={'0','1'}:raise ValueError('two observed GPUs required')
            else:
                selected={str(a['gpu_id']) for a in experiment['assignments'] if a['server_id']==name}
                if not selected<=set(gpus):raise ValueError('experiment GPU absent from observed inventory: '+name)
            result['hosts'].append(dict(physical_host_id=name,aliases=[name],
                ram_bytes=int(observed['capacity']['meminfo']['MemTotal'].split()[0])*1024,
                cpus=copy.deepcopy(cpu['cpus']),gpus=gpus,
                nics={endpoint['receiver_interface']:dict(physical_port='{}-{}-port{}'.format(
                    name,endpoint['rdma_device'],endpoint['verbs_port']),
                    rdma_device=endpoint['rdma_device'],verbs_port=endpoint['verbs_port'],
                    mac_address=facts['mac'],mtu=endpoint['MTU'],transport_overhead_bytes=28,
                    ethernet_frame_overhead_bytes=18,supported_match_fields=[
                        'destination_ip','destination_port','protocol','source_ip','source_port'])},
                wire_profiles=['project-vdif-v1'],documentation_address=facts['data_ip']))
        for name in SENDERS:
            if not endpoint[name]['data_ip']:raise ValueError('sender address missing')
        return result
    except (KeyError,TypeError,IndexError,AttributeError) as error:
        raise ValueError('explicit Phase0 facts incomplete: '+str(error)) from error


def inputs(run_id, utc, campaign_root, evidence, *, qths1_only=False, duration_seconds='60.000256', experiment=None):
    document = global_example()
    document['observation'].update(observation_id=run_id, utc_start=utc, duration_seconds=duration_seconds)
    document['observation']['station_ids'] = list(range(1000,1125))
    nchan=8 if qths1_only else 15
    document['channels'].update(nchan=nchan, first_center_frequency_hz=1293000000)
    document['processing']['weights'].update(path='weights.npy', weights_id='p3-fixed-f'+str(nchan)+'-p1-a125-b2')
    document['wire']['profile'] = 'packet_formats/frontend.example-v1.json'
    document['assignments'] = []
    deployments = dict(schema_version=1, feature_root=str(campaign_root), profiles={})
    template = deployment_example()['profiles']['example-node-a-gpu0']
    if experiment is not None:
        document['observation'].update(station_ids=experiment['station_ids'],sample_interval_ps=experiment['sample_interval_ps'])
        document['channels'],document['assignments']=experiment_channels(experiment)
        document['wire']['samples_per_packet']=EXPERIMENT_PACKET
        document['time_grid']['samples_per_block']=EXPERIMENT_BLOCK
        document['processing']['integration']['length']=EXPERIMENT_INTEGRATION
        document['processing']['weights']['weights_id']='p3-fixed-f{}-p1-a{}-b2'.format(
            document['channels']['nchan'],len(experiment['station_ids']))
        links=observed_links(evidence,{a['server_id'] for a in experiment['assignments']})['receivers']
        for placement,assignment in zip(experiment['assignments'],document['assignments']):
            host=placement['server_id'];gpu=placement['gpu_id'];link=links[host]
            profile=copy.deepcopy(template)
            profile.update(server_id=host,gpu_id=gpu,flow=experiment_flow(placement,link),
                receiver=dict(device=link['device'],destination_mac=link['mac']),
                paths={role+'_dir':'state/{}/{}/{}-gpu{}'.format(host,folder,run_id,gpu)
                       for role,folder in (('run','runs'),('log','logs'))},
                ring_counts=copy.deepcopy(EXPERIMENT_RINGS),
                execution=dict(EXPERIMENT_EXECUTION,receiver_wr_num=experiment['receiver_wr_num']))
            profile.update({k:copy.deepcopy(placement['deployment'][k]) for k in ('cpu','numa','rings','reservation')})
            deployments['profiles'][assignment['deployment_profile']]=profile
        return document,deployments
    instances=(('qths1',0,4),('qths1',1,4))
    if not qths1_only:instances+=(('qths2',0,4),('qths2',1,3))
    for index, (host, gpu, channels) in enumerate(instances):
        profile_id = host + '-gpu' + str(gpu)
        document['assignments'].append(dict(server_id=host, gpu_id=gpu,
            first_channel_id=100 + index * 4, nchan=channels, deployment_profile=profile_id))
        profile = copy.deepcopy(template)
        start = 12 * gpu
        profile.update(server_id=host, gpu_id=gpu,
            cpu=dict(receiver=[start], unpack=[start+1, start+2], gpu=[start+3],
                sink=[start+4], control=[start+5], workers=[start+6, start+7]),
            numa={role: gpu for role in template['numa']},
            rings={role + '_key': hex(0x3100 + gpu * 0x1000 + i * 0x100)
                   for i, role in enumerate(('raw', 'compute', 'output'))},
            paths=dict(run_dir='state/' + host + '/runs/' + run_id + '-gpu' + str(gpu),
                       log_dir='state/' + host + '/logs/' + run_id + '-gpu' + str(gpu)))
        profile['ring_counts'].update(raw=8,compute=48,output=48)
        profile['execution'].update(receiver_wr_num=1024,unpack_window_blocks=27,unpack_reorder_horizon_groups=416)
        profile['flow'] = dict(interface='ens2np0', physical_port=host + '-mlx5_0-port1',
            match=dict(destination_ip=evidence['endpoint_facts'][host]['data_ip'],
                       destination_port=10000+gpu, protocol='UDP'))
        profile['receiver'] = dict(device='mlx5_0', destination_mac=evidence['endpoint_facts'][host]['mac'])
        deployments['profiles'][profile_id] = profile
    return document, deployments


def memory_gate(evidence, document, profiles, operator, receivers=RECEIVERS):
    """Observed capacity and reservations; actual CUDA registration is a run gate."""
    try:
        hosts={h['host']:h for h in evidence['hosts']};geometry=expectations(document)['instances'];result={}
        for host in receivers:
            observed=hosts[host];mem=observed['capacity']['meminfo']
            free=int(mem['MemAvailable'].split()[0])*1024
            selected=[p for p in profiles['profiles'].values() if p['server_id']==host]
            reserved=sum(p['reservation']['host_ram_bytes'] for p in selected)
            if reserved>free:raise ValueError('host memory reservations exceed observed available memory: '+host)
            rows=[]
            gpu_rows={int(line.split(',')[0]):[x.strip() for x in line.split(',')]
                for line in observed['GPU']['stdout'].splitlines()}
            for p in selected:
                channels=next(a['nchan'] for a in document['assignments']
                    if a['server_id']==host and a['gpu_id']==p['gpu_id'])
                shape=geometry[str(channels)];physical=0
                for role,field in (('raw','full_raw_block_bytes'),('compute','full_compute_bytes'),('output','full_output_bytes')):
                    ring=dict(key=p['rings'][role+'_key'],blocks=p['ring_counts'][role],
                        block_bytes=shape[field],header_bytes=4096)
                    physical+=sum(i['size'] for i in ring_footprint(ring,operator['receivers'][host]['ipc']) if i['kind']=='shm')
                pinned=shape['full_output_bytes']*p['execution']['cuda_slots']
                if physical+pinned>p['reservation']['host_ram_bytes']:
                    raise ValueError('ring/pinned memory exceeds instance reservation')
                gpu_free=int(gpu_rows[p['gpu_id']][6].split()[0])*1024**2
                if p['reservation']['gpu_vram_bytes']>gpu_free:
                    raise ValueError('GPU memory reservation exceeds observed free memory')
                rows.append(dict(gpu_id=p['gpu_id'],host_ring_bytes=physical,pinned_output_bytes=pinned,
                    compute_registration_bytes=shape['full_compute_bytes']*p['ring_counts']['compute'],
                    host_reservation_bytes=p['reservation']['host_ram_bytes'],
                    gpu_reservation_bytes=p['reservation']['gpu_vram_bytes'],observed_gpu_free_bytes=gpu_free))
            result[host]=dict(observed_available_bytes=free,host_reservation_bytes=reserved,instances=rows,
                compiler_budget='REQUIRED_BEFORE_ALLOCATION',actual_cuda_registration='REQUIRED_FROM_RUN_METRICS')
        return result
    except (KeyError,TypeError,IndexError,AttributeError) as error:
        raise ValueError('explicit Phase0 memory facts incomplete: '+str(error)) from error


def expectations(document):
    """Expected relative original-sample axis, never measured output progress."""
    obs = document['observation']
    # Decimal seconds are exact integer picoseconds for this fixed workload.
    samples = int(Decimal(obs['duration_seconds']) * 10**12 / obs['sample_interval_ps'])
    block = document['time_grid']['samples_per_block']
    packet_samples = document['wire']['samples_per_packet']
    groups = samples // packet_samples
    stations = len(obs['station_ids'])
    shards = station_shards(document)
    rows = {}
    for channels in dict.fromkeys(a['nchan'] for a in document['assignments']):
        compute = block * channels * stations * obs['npol'] * 2  # CI8 complex
        output = block // document['processing']['integration']['length'] * channels * 2 * 4
        record = 32 + packet_samples * channels * obs['npol'] * 2
        rows[str(channels)] = dict(records=groups * stations,
            record_bytes=record, full_raw_block_bytes=block//packet_samples*stations*record,
            total_raw_bytes=groups*stations*record, tail_raw_records=samples%block//packet_samples*stations,
            tail_raw_bytes=samples%block//packet_samples*stations*record,
            full_compute_bytes=compute, tail_compute_bytes=compute*(samples%block)//block,
            total_input_bytes=compute * samples // block, full_output_bytes=output,
            total_output_bytes=output * samples // block,
            tail_output_bytes=output*(samples%block)//block,
            output_samples=samples//document['processing']['integration']['length'],
            sender_records=[groups*len(shard) for shard in shards],
            sender_datagram_bytes=[groups*len(shard)*record for shard in shards],
            sender_target_gbps=[sender_rate(document, channels, shard) for shard in shards])
    return dict(samples=dict(sample_interval_ps=obs['sample_interval_ps'], begin=0,
        end_exclusive=samples, full_blocks=samples // block, tail_samples=samples % block,
        groups_per_station=groups, output_blocks=(samples+block-1)//block), instances=rows)


def station_shards(document):
    stations = document['observation']['station_ids']
    midpoint = (len(stations)+1)//2
    return stations[:midpoint], stations[midpoint:]


def sender_rate(document, channels, stations):
    observation = document['observation']
    packet_samples = document['wire']['samples_per_packet']
    record_bytes = 32 + packet_samples * channels * observation['npol'] * 2
    return float(Decimal(record_bytes * len(stations) * 8 * 1000) /
                 (packet_samples * observation['sample_interval_ps']))


def installed_resources(instance, observed, ipc, campaign_root):
    profile = instance['deployment']
    cpus = sorted({cpu for values in profile['cpu'].values() for cpu in values})
    keys = []
    for role in ('raw','compute','output'):
        key=profile['rings'][role+'_key']
        # Key families do not depend on byte sizes. Native compiler still checks sizes/ABI on server.
        footprint = ring_footprint(dict(key=key, blocks=profile['ring_counts'][role], block_bytes=1, header_bytes=4096), ipc)
        keys.extend(item['key'] for item in footprint)
    if len(set(keys)) != len(keys):
        raise ValueError('overlapping complete IPC families')
    return dict(gpu_uuid=profile['gpu_uuid'], cpus=[dict(logical_cpu=cpu,
        socket_id=observed['cpus'][str(cpu)]['socket_id'], core_id=observed['cpus'][str(cpu)]['core_id'])
        for cpu in cpus], ipc_keys=sorted(keys),
        flow={key: profile['flow'][key] for key in ('physical_port', 'match')},
        run_dir=str(campaign_root / profile['paths']['run_dir']))


def sender_config(document, instance, sender_index, destination_index, evidence):
    obs = document['observation']
    utc = datetime.datetime.strptime(obs['utc_start'], UTC_FORMAT)
    epoch_start = datetime.datetime(utc.year, 1 if utc.month <= 6 else 7, 1)
    assignment = instance['assignment']
    match = instance['deployment']['flow']['match']
    return dict(schema_version=3,
        source=dict(ip=evidence['endpoint_facts'][SENDERS[sender_index]]['data_ip'], port=41000+destination_index),
        destination=dict(ip=match['destination_ip'], port=match['destination_port'], path_mtu=9000),
        station=dict(station_ids=station_shards(document)[sender_index]),
        packet=dict(first_channel_id=assignment['first_channel_id'], nchan=assignment['nchan'],
            npol=1, nsamp_per_packet=512, component_bits=8, sample_interval_ps='1000000'),
        time=dict(reference_epoch=(utc.year-2000)*2+(utc.month>6),
            start_seconds=int((utc-epoch_start).total_seconds()),
            group_count=expectations(document)['samples']['groups_per_station'],
            mode='PACED', start_utc=obs['utc_start']),
        transmit=dict(target_gbps=sender_rate(document, assignment['nchan'], station_shards(document)[sender_index]),
            batch_packets=16, payload_mode='REPEAT_TEMPLATE'),
        faults=dict(drop_groups=[], duplicate_groups=[], invalid_header_groups=[]))


def negative_copy(local, installed, item):
    healthy = local / 'bundle'
    negative = local / 'negative-bundle'
    shutil.copytree(healthy, negative, copy_function=shutil.copyfile)
    relative = installed['path'] + '/weights.npy'
    changed = negative / relative
    original = _sha_file(changed)
    data = changed.read_bytes()
    changed.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
    write(Path(str(negative)+'.acceptance-negative.json'), dict(schema_version=1,
        run_id=item['run_id'], bundle_id=installed['bundle_id'], server_id='qths2', gpu_id=1,
        expected_error='BUNDLE_MANIFEST', baseline_manifest_sha256=_sha_file(healthy / 'MANIFEST.sha256'),
        relative_path=relative, original_sha256=original, negative_sha256=_sha_file(changed)))


def generate_campaign(operator, output, *, now=None, normal_repetitions=None,
                      qths1_only=False, normal_only=False, duration_seconds=None, experiment=None):
    """Publish one all-or-nothing tree; existing output is never replaced."""
    output = _safe_path(output)
    if output.exists():
        raise ValueError('campaign output already exists')
    if type(qths1_only) is not bool or duration_seconds not in (None,'60','16.777728'):
        raise ValueError('explicit qths1-only boolean and supported nominal duration required')
    if type(normal_only) is not bool:
        raise ValueError('explicit normal-only boolean required')
    if qths1_only and duration_seconds not in (None,'60'):
        raise ValueError('qths1-only requires nominal 60 seconds')
    operator=copy.deepcopy(operator)
    if experiment is not None:
        if qths1_only or normal_only or duration_seconds is not None:
            raise ValueError('experiment replaces legacy generation shape/duration flags')
        experiment=load_experiment(experiment)
        receivers=tuple(dict.fromkeys(a['server_id'] for a in experiment['assignments']))
        if not set(receivers)<=set(operator['receivers']):
            raise ValueError('experiment receiver absent from operator facts')
        for host in set(operator['receivers'])-set(receivers):
            del operator['receivers'][host]
            operator['endpoints'].pop(host,None)
        duration=experiment_duration(experiment)
    else:
        receivers=('qths1',) if qths1_only else RECEIVERS
        duration_seconds=duration_seconds or '60'
        duration=dict(requested_seconds=duration_seconds,
            effective_seconds='60.000256' if duration_seconds=='60' else duration_seconds,
            alignment='ceil_to_packet_group',padding_samples=256 if duration_seconds=='60' else 0)
    if qths1_only:
        # An existing four-host operator may be reused without involving qths2.
        operator['receivers'].pop('qths2',None)
        operator['endpoints'].pop('qths2',None)
    input_options=dict(qths1_only=qths1_only,duration_seconds=duration['effective_seconds'],experiment=experiment)
    now = now or datetime.datetime.now(datetime.timezone.utc)
    first = validate_operator(operator, now, receivers)
    selection=normal_repetition_selection(normal_repetitions)
    if normal_repetitions is not None:
        first-=datetime.timedelta(seconds=(selection[0]-1)*operator['slot_seconds'])
    phase0=_safe_path(operator['phase0_path'])
    if not phase0.is_file() or _sha_file(phase0)!=operator['phase0_sha256']:
        raise ValueError('Phase0 identity mismatch')
    evidence = _read_json(phase0)
    campaign_root = Path(operator['campaign_root'])
    observed_inventory = inventory(evidence, operator, receivers,experiment=experiment)
    links=observed_links(evidence,receivers) if experiment is not None else None
    validation_document, validation_profiles = inputs('p3-inventory-validation',
        first.strftime(UTC_FORMAT), campaign_root, evidence, **input_options)
    validate_layout(validation_document, validation_profiles, observed_inventory)
    budgets=memory_gate(evidence,validation_document,validation_profiles,operator,receivers)
    for host in observed_inventory['hosts']:
        name = host['physical_host_id']
        cpus = host['cpus']
        online = operator['receivers'][name]['online_cpus']
        if (any(str(int(key)) != key for key in cpus) or type(online) is not list or
                any(type(cpu) is not int or cpu < 0 for cpu in online) or
                len(set(online)) != len(online) or any(str(cpu) not in cpus for cpu in online)):
            raise ValueError('explicit canonical CPU inventory and online CPU IDs required')
        selected = {cpu for profile in validation_profiles['profiles'].values()
                    if profile['server_id'] == name for values in profile['cpu'].values() for cpu in values}
        if not selected <= set(online):
            raise ValueError('assigned CPU is offline or missing from observed online list')
        if len({(cpus[str(cpu)]['socket_id'], cpus[str(cpu)]['core_id']) for cpu in selected}) != len(selected):
            raise ValueError('assigned roles share an observed physical core')
        for row in cpus.values():
            for sibling in row['smt_siblings']:
                peer = cpus[str(sibling)]
                if (any(row[field] != peer[field] for field in ('socket_id','core_id','numa_node')) or
                        set(row['smt_siblings']) != set(peer['smt_siblings'])):
                    raise ValueError('inconsistent observed SMT sibling topology')
    stage = Path(tempfile.mkdtemp(prefix='.p3-campaign-', dir=str(output.parent)))
    try:
        (stage / 'state').mkdir(mode=0o700)
        for host in receivers + SENDERS:
            directory = stage / 'state' / host
            directory.mkdir(mode=0o700)
            if host in receivers:
                for name in ('runs', 'logs'):
                    (directory / name).mkdir(mode=0o700)
        normal_campaign=qths1_only or normal_only or experiment is not None
        cases=('all_ready',) if normal_campaign else P3_CASES
        suite = dict(schema_version=2, campaign_id=P3_CAMPAIGN, required_cases=list(cases),
            suite_id=P3_QTHS1_NT_SUITE if qths1_only else P3_NORMAL_NT_SUITE if normal_only else P3_NT_SUITE,
            identity=operator['identity'],
            endpoints=operator['endpoints'], fixture_endpoints=operator['endpoints'],
            ssh_path=operator['ssh_path'], transport_timeout_seconds=60,
            poll_interval_seconds=.1, case_timeout_seconds=3600, cleanup_timeout_seconds=120, cases=[])
        if experiment is not None:
            suite.update(schema_version=3,campaign_id=EXPERIMENT_CAMPAIGN,suite_id=experiment['experiment_id'],
                experiment_sha256=_digest(experiment),phase0_sha256=operator['phase0_sha256'],links=links,
                first_utc_start=first.strftime(UTC_FORMAT),normal_repetitions=selection)
        peers = {}
        hosts = {}
        for host in receivers:
            hosts[host] = dict(root=str(campaign_root / 'state' / host / 'host'),
                stop_timeout_seconds=45, request_timeout_seconds=55, instances=[],
                runtime=dict(kind='pipeline-fixture', binaries=operator['receivers'][host]['binaries'],
                    environment=dict(PKG_CONFIG_PATH='/home/user/psrdada/bin',
                        LD_LIBRARY_PATH='/usr/local/cuda-12.8/lib64:/home/user/psrdada/lib'),
                    ipc=operator['receivers'][host]['ipc'], ready_timeout_seconds=30,
                    drain_timeout_seconds=30, poll_interval_seconds=.1,
                    processed_output_proof=True,unpack_payload_storage='direct-compute-ring',
                    unpack_copy_mode='non-temporal',fault=[]))
            if normal_campaign:
                hosts[host]['runtime']['kind']='pipeline'
                del hosts[host]['runtime']['fault']
        for host in SENDERS:
            peers[host] = dict(schema_version=1, role='sender', server_id=host,
                root=str(campaign_root / 'state' / host / 'sender'), identity=operator['identity'],
                binary=operator['senders'][host], jobs=[], lifetime_seconds=3600)
        index = 0
        for name in cases:
            case = dict(name=name, repetitions=[])
            for repetition in range(1, 4):
                run_id = 'p3-' + name.replace('_', '-') + '-' + str(repetition)
                if qths1_only:run_id='p3-qths1-60s-'+name.replace('_','-')+'-'+str(repetition)
                if experiment is not None:run_id=experiment['experiment_id']+'-all-ready-'+str(repetition)
                relative = Path('inputs') / run_id
                local = stage / relative
                local.mkdir(parents=True, mode=0o700)
                utc = (first + datetime.timedelta(seconds=index * operator['slot_seconds'])).strftime(UTC_FORMAT)
                document, deployments = inputs(run_id, utc, campaign_root, evidence, **input_options)
                write(local / 'global.json', document)
                write(local / 'deployments.json', deployments)
                write(local / 'inventory.json', observed_inventory)
                # The deterministic payload's leading F8 is byte-identical to F15's.
                write_weight_fixture(local / 'weights.npy', (document['channels']['nchan'], 1,
                    len(document['observation']['station_ids']), 2, 2), '|i1')
                (local / 'packet_formats').mkdir()
                shutil.copyfile(ROOT / 'config/packet_formats/frontend.example-v1.json',
                                local / 'packet_formats/frontend.example-v1.json')
                bundle = build_bundle(local / 'global.json', local / 'deployments.json', local / 'bundle',
                                      inventory_path=local / 'inventory.json')
                item = dict(run_id=run_id, bundle_path=str(campaign_root / relative / 'bundle'),
                            global_path=str(campaign_root / relative / 'bundle/global-observation.json'))
                if experiment is not None:
                    item['input_identities']=dict(bundle_sha256=_sha_file(local/'bundle/bundle.json'),
                        bundle_manifest_sha256=_sha_file(local/'bundle/MANIFEST.sha256'),
                        global_sha256=_sha_file(local/'bundle/global-observation.json'))
                if name == 'prepare_rollback':
                    item['prepare_failure'] = dict(server_id='qths2', gpu_id=1, expected_error='BUNDLE_MANIFEST')
                for destination_index, instance in enumerate(bundle['instances']):
                    host = instance['server_id']
                    binding = dict(run_id=run_id, bundle_id=bundle['bundle_id'], server_id=host,
                        gpu_id=instance['gpu_id'], observation_sha256=instance['observation_sha256'])
                    selected_path = item['bundle_path']
                    if name == 'prepare_rollback' and destination_index == 3:
                        negative_copy(local, dict(instance, bundle_id=bundle['bundle_id']), item)
                        selected_path = str(campaign_root / relative / 'negative-bundle')
                    observed = next(h for h in observed_inventory['hosts'] if h['physical_host_id']==host)
                    hosts[host]['instances'].append(dict(binding, bundle_path=selected_path,
                        resources=installed_resources(instance, observed, operator['receivers'][host]['ipc'], campaign_root)))
                    if name == 'runtime_failure' and destination_index == (0, 2, 3)[repetition-1]:
                        hosts[host]['runtime']['fault'].append(dict(run_id=run_id, server_id=host,
                            gpu_id=instance['gpu_id'], after_running_seconds=1, role='gpu'))
                    for sender_index, sender in enumerate(SENDERS):
                        config_relative = relative / ('sender-' + sender + '-' + str(destination_index) + '.json')
                        if experiment is None:
                            write(stage / config_relative, sender_config(document, instance, sender_index, destination_index, evidence))
                        else:
                            assignment=dict(instance['assignment'],deployment=experiment['assignments'][destination_index]['deployment'])
                            cfg=experiment_sender(document['observation'],assignment,sender_index,destination_index,links)
                            write(stage / config_relative,cfg,serialize=experiment_sender_bytes)
                        peers[sender]['jobs'].append(dict(binding, config_path=str(campaign_root / config_relative),
                            config_sha256=_sha_file(stage / config_relative)))
                case['repetitions'].append(item)
                index += 1
            suite['cases'].append(case)
        for host, deployment in hosts.items():
            # Target-host canonicalization is not portable artifact serialization.
            validate_deployment(copy.deepcopy(deployment))
            write(stage / 'hosts' / (host+'.json'), deployment)
            installed=[]
            for instance in deployment['instances']:
                if instance['gpu_id'] in installed:continue
                installed.append(instance['gpu_id'])
                command = {key: instance[key] for key in
                    ('run_id', 'bundle_id', 'server_id', 'gpu_id', 'observation_sha256')}
                command.update(operation='status', action_id='p3-precheck-'+host+'-gpu'+str(instance['gpu_id']),
                    expected_generation=None, pending_action_ids=[])
                write(stage / 'precheck' / (host+'-gpu'+str(instance['gpu_id'])+'.json'), command)
            peers[host] = dict(schema_version=1, role='receiver', server_id=host,
                root=str(campaign_root / 'state' / host / 'peer'), identity=operator['identity'],
                host_deployment_path=str(campaign_root / 'hosts' / (host+'.json')),
                host_deployment_sha256=_sha_file(stage / 'hosts' / (host+'.json')))
        for host, config in peers.items():
            write(stage / 'peers' / (host+'.json'), config)
        entry = str(Path(operator['source_root']) / 'tests/fixtures/multiserver_acceptance_peer.py')
        host_entry = str(Path(operator['source_root']) / 'scripts/multiserver_host.py') if normal_campaign else entry
        suite['endpoints'] = {host: dict(operator['endpoints'][host], host_entrypoint=host_entry,
            deployment_path=str(campaign_root / 'hosts' / (host+'.json'))) for host in receivers}
        suite['fixture_endpoints'] = {host: dict(operator['endpoints'][host], host_entrypoint=entry,
            deployment_path=str(campaign_root / 'peers' / (host+'.json'))) for host in receivers+SENDERS}
        for endpoints in (suite['endpoints'], suite['fixture_endpoints']):
            SSHHostAdapter(endpoints, ssh_path=suite['ssh_path'], timeout_seconds=60)
        write(stage / 'suite.json', load_suite(suite))
        expected = expectations(document)
        expected.update(schema_version=1, operator=operator, duration=duration,
            memory_budget=budgets,
            environment_evidence=dict(path=str(phase0),sha256=operator['phase0_sha256']),
            range_basis='expected_relative_original_sample_axis_not_measured_progress')
        if normal_repetitions is not None:expected['normal_repetitions']=selection
        if experiment is not None:
            expected['experiment_sha256']=suite['experiment_sha256']
            expected['normal_repetitions']=selection
            for row in expected['instances'].values():
                # Keep the readable Gbps field but round in integer bps before converting to JSON numbers.
                row['sender_target_gbps']=[experiment_target_bps(row['record_bytes'],len(shard),experiment['sample_interval_ps'])/10**9
                    for shard in station_shards(document)]
        expected['utc_windows'] = [dict(run_id=item['run_id'],
            begin=(first+datetime.timedelta(seconds=i*operator['slot_seconds'])).strftime(UTC_FORMAT),
            end_exclusive=(first+datetime.timedelta(seconds=i*operator['slot_seconds'])+
                datetime.timedelta(microseconds=int(Decimal(duration['effective_seconds'])*1000000))).isoformat().replace('+00:00','Z'))
            for i,item in enumerate(item for case in suite['cases'] for item in case['repetitions'])]
        if experiment is not None:
            for window in expected['utc_windows']:
                window['end_exclusive']=experiment_window_end(datetime.datetime.strptime(window['begin'],UTC_FORMAT),
                    duration['effective_seconds'])
        write(stage / 'expectations.json', expected)
        _publish_exclusive(stage, output)
        stage = None
    finally:
        if stage is not None:
            shutil.rmtree(stage)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--operator', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--qths1-only',action='store_true',help='only qths1 GPU0/1, three normal runs, no fault cases')
    parser.add_argument('--normal-only',action='store_true',help='four instances, three normal runs only, no fault inputs')
    parser.add_argument('--experiment',help='one normal-campaign experiment JSON; replaces the legacy shape/duration flags')
    parser.add_argument('--duration-seconds',choices=('60','16.777728'),
        help='nominal seconds; 60 rounds up to 60.000256 for whole packet groups; legacy duration is four-instance only')
    parser.add_argument('--normal-repetitions',nargs='+',type=int,choices=(1,2,3),
        help='first_utc_start applies to the first selected normal repetition')
    args = parser.parse_args()
    generate_campaign(_read_json(args.operator), args.output,normal_repetitions=args.normal_repetitions,
        qths1_only=args.qths1_only,normal_only=args.normal_only,duration_seconds=args.duration_seconds,experiment=args.experiment)


if __name__ == '__main__':
    main()
