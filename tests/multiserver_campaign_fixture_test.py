"""Frozen P3 input generation, using the existing bundle/peer validation seams."""
import copy
import datetime
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'scripts'), str(ROOT / 'tests')]
from scripts.multiserver_acceptance import load_suite
from scripts.multiserver.host_agent import validate_deployment
from scripts.multiserver_host import validate_runtime
from scripts.multiserver.transport import SSHHostAdapter


class CampaignFixtureTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='p3-campaign-')
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.output = self.root / 'campaign'
        self.now = datetime.datetime(2030, 1, 1, tzinfo=datetime.timezone.utc)
        self.operator = dict(schema_version=1, campaign_root=str(self.output),
            source_root=str(ROOT), first_utc_start='2030-01-01-00:02:00', slot_seconds=120,
            identity=dict(source_revision='fixture', source_manifest_sha256='c' * 64,
                          build_id='fixture-build'), ssh_path='/usr/bin/ssh',
            endpoints={host: dict(ssh_host=host, python_path='/usr/bin/python3',
                known_hosts_file=str(self.root / 'known_hosts'))
                for host in ('qths1', 'qths2', 'qtpulsar1', 'qtpulsar2')},
            receivers={}, senders={})
        for host in ('qths1', 'qths2'):
            # Literal raw sysfs core IDs from cpu-topology-raw-20261017.json
            # (SHA256 4db12fea94fb617a90252b88d740ec82aae073c3a3dd924a2df25bbae17bf78f).
            cores = ([0,1,3,4,5,6,8,9,10,11,12,13,1,2,3,4,5,6,8,9,10,11,12,13]
                     if host=='qths1' else
                     [0,1,3,4,6,8,9,10,11,12,13,14,0,1,3,4,5,6,8,9,10,11,12,13])
            cpus = {}
            for cpu, core in enumerate(cores):
                row = dict(socket_id=0 if cpu<12 else 1,core_id=core,
                    numa_node=0 if cpu<12 else 1,smt_siblings=[cpu,cpu+24])
                cpus[str(cpu)] = copy.deepcopy(row)
                cpus[str(cpu+24)] = copy.deepcopy(row)
            self.operator['receivers'][host] = dict(binaries={name:
                dict(path='/verified/' + name, sha256='a' * 64, leaf=True)
                for name in ('compiler', 'numactl', 'dada_db', 'dada_dbnull',
                             'gpu', 'unpack', 'receiver', 'gpu_probe')},
                ipc=dict(max_readers=8, header_buffers=8, exclusive_create=True),
                cpus=cpus, online_cpus=list(range(48)))
        for host in ('qtpulsar1', 'qtpulsar2'):
            path = self.root / host / 'fpga_sender_sim'
            path.parent.mkdir()
            path.write_bytes(b'fixture binary; never launched\n')
            path.chmod(0o700)
            self.operator['senders'][host] = dict(path=str(path),
                sha256=hashlib.sha256(path.read_bytes()).hexdigest(), leaf=True)

        facts=dict(schema_version=1,TEST_RESULT='PHASE0_COMPLETE',operator_cpu_maps={},
            endpoint_facts=dict(receiver_interface='ens2np0',rdma_device='mlx5_0',verbs_port=1,MTU=9000),hosts=[])
        for index,host in enumerate(('qths1','qths2')):
            facts['operator_cpu_maps'][host]=dict(cpus=self.operator['receivers'][host]['cpus'],observed_online_cpus=list(range(48)))
            facts['endpoint_facts'][host]=dict(data_ip='174.0.1.'+str(111+index),mac='98:03:9b:aa:99:'+str(10+index))
            facts['hosts'].append(dict(host=host,capacity=dict(meminfo=dict(MemTotal=str((128 if index==0 else 64)*1024**2)+' kB',
                MemAvailable=str((120 if index==0 else 60)*1024**2)+' kB')),
                GPU=dict(rc=0,stdout='0, GPU test, GPU-'+host+'-0, pci, 24576 MiB, 0 MiB, 24000 MiB, driver\n'
                    +'1, GPU test, GPU-'+host+'-1, pci, 24576 MiB, 0 MiB, 24000 MiB, driver\n'),
                GPU_affinity=dict(physical_gpu0_numa=0,physical_gpu1_numa=0)))
        for index,host in enumerate(('qtpulsar1','qtpulsar2')):
            facts['endpoint_facts'][host]=dict(data_ip='174.0.1.'+str(100+index))
        path=self.root/'phase0.json';path.write_text(json.dumps(facts))
        self.operator.update(phase0_path=str(path),phase0_sha256=hashlib.sha256(path.read_bytes()).hexdigest())

    def generate(self, operator=None, **options):
        path = ROOT / 'tests/fixtures/multiserver_campaign_fixture.py'
        self.assertTrue(path.is_file(), 'versioned P3 campaign generator missing')
        spec = importlib.util.spec_from_file_location('p3_fixture', path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        module.generate_campaign(operator or self.operator, self.output, now=self.now, **options)

    def test_selected_normal_round_two_starts_at_first_utc_without_running_round_one(self):
        self.generate(normal_repetitions=[2,3])
        expected=json.loads((self.output/'expectations.json').read_text())
        self.assertEqual(expected['normal_repetitions'],[2,3])
        self.assertEqual([w['begin'] for w in expected['utc_windows'][:3]],
            ['2030-01-01-00:00:00','2030-01-01-00:02:00','2030-01-01-00:04:00'])
        from scripts.multiserver_acceptance import AcceptanceRunner
        runner=AcceptanceRunner(self.output/'suite.json',self.root/'results',normal_only=True,normal_repetitions=[2,3])
        runner._preflight()
        self.assertEqual(len(runner.inputs),18)
        for n,utc in ((2,'2030-01-01-00:02:00'),(3,'2030-01-01-00:04:00')):
            self.assertEqual(runner.inputs['p3-all-ready-'+str(n)]['global_document']['observation']['utc_start'],utc)
        with self.assertRaisesRegex(ValueError,'selection'):
            AcceptanceRunner(self.output/'suite.json',self.root/'other',normal_only=True)._preflight()
        with self.assertRaisesRegex(ValueError,'selection'):
            AcceptanceRunner(self.output/'suite.json',self.root/'full')._preflight()

    def test_explicit_facts_preserve_physical_gpu_numa_and_direct48(self):
        self.generate()
        inventory=json.loads((self.output/'inputs/p3-all-ready-1/bundle/inventory.json').read_text())
        self.assertEqual([h['ram_bytes'] for h in inventory['hosts']],[137438953472,68719476736])
        for host in inventory['hosts']:
            self.assertEqual([host['gpus'][str(g)]['numa_node'] for g in (0,1)],[0,0])
        for host in ('qths1','qths2'):
            deployment=json.loads((self.output/'hosts'/(host+'.json')).read_text())
            self.assertEqual(deployment['runtime']['unpack_payload_storage'],'direct-compute-ring')
            self.assertEqual(deployment['runtime']['unpack_copy_mode'],'non-temporal')
        bundle=json.loads((self.output/'inputs/p3-all-ready-1/bundle/bundle.json').read_text())
        for item in bundle['instances']:
            self.assertEqual(item['deployment']['ring_counts'],dict(raw=8,compute=48,output=48))
            self.assertEqual(item['deployment']['numa']['gpu'],item['gpu_id'])
            execution=item['deployment']['execution']
            self.assertEqual(execution['receiver_wr_num'],1024)
            self.assertEqual((execution['unpack_window_blocks'],execution.get('unpack_reorder_horizon_groups')),(27,416))
            self.assertEqual(execution['unpack_queue_capacity'],64)
            observation=json.loads((self.output/'inputs/p3-all-ready-1/bundle'/item['path']/'observation.json').read_text())
            self.assertEqual(observation['blocks']['window_blocks'],27)
            self.assertNotIn('reorder_horizon_groups',observation['blocks'])
        from scripts.multiserver_acceptance import AcceptanceRunner
        runner=AcceptanceRunner(self.output/'suite.json',self.root/'results')
        runner._preflight()
        self.assertEqual(len(runner.inputs),18)
        self.assertEqual(runner.inputs['p3-all-ready-1']['input_identities']['phase0_sha256'],self.operator['phase0_sha256'])
        for role in ('compute','output'):
            bad=copy.deepcopy(bundle);bad['instances'][0]['deployment']['ring_counts'][role]=8
            document=json.loads((self.output/'inputs/p3-all-ready-1/bundle/global-observation.json').read_text())
            with self.assertRaisesRegex(ValueError,'NT ring'):runner._campaign_geometry(bad,document)
        for field,value in (('receiver_wr_num',64),('unpack_window_blocks',26),('unpack_reorder_horizon_groups',415),
                            ('unpack_reorder_horizon_groups',None)):
            bad=copy.deepcopy(bundle);execution=bad['instances'][0]['deployment']['execution']
            if value is None:del execution[field]
            else:execution[field]=value
            with self.subTest(field=field,value=value),self.assertRaisesRegex(ValueError,'NT ring/execution'):
                runner._campaign_geometry(bad,document)

    def test_missing_changed_or_incomplete_phase0_is_rejected(self):
        for mutation in ('absent','hash','facts'):
            operator=copy.deepcopy(self.operator)
            if mutation=='absent':del operator['phase0_path']
            elif mutation=='hash':operator['phase0_sha256']='0'*64
            else:
                path=self.root/'broken-phase0.json';path.write_text('{}')
                operator.update(phase0_path=str(path),phase0_sha256=hashlib.sha256(path.read_bytes()).hexdigest())
            with self.subTest(mutation=mutation),self.assertRaises(ValueError):self.generate(operator)
            self.assertFalse(self.output.exists())

    def test_actual_host_free_memory_must_cover_both_instance_reservations(self):
        path=Path(self.operator['phase0_path']);facts=json.loads(path.read_text())
        facts['hosts'][1]['capacity']['meminfo']['MemAvailable']='2097151 kB'
        path.write_text(json.dumps(facts));self.operator['phase0_sha256']=hashlib.sha256(path.read_bytes()).hexdigest()
        with self.assertRaisesRegex(ValueError,'memory'):self.generate()
        self.assertFalse(self.output.exists())

    def test_observed_free_gpu_memory_must_cover_the_declared_reservation(self):
        path=Path(self.operator['phase0_path']);facts=json.loads(path.read_text())
        facts['hosts'][1]['GPU']['stdout']=facts['hosts'][1]['GPU']['stdout'].replace('24000 MiB','2047 MiB')
        path.write_text(json.dumps(facts));self.operator['phase0_sha256']=hashlib.sha256(path.read_bytes()).hexdigest()
        with self.assertRaisesRegex(ValueError,'memory'):self.generate()
        self.assertFalse(self.output.exists())

    def test_120_second_schedule_boundary_and_complete_frozen_window_fit_lifetime(self):
        spec=importlib.util.spec_from_file_location('p3_fixture',ROOT/'tests/fixtures/multiserver_campaign_fixture.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        for lead in (119,120,125):
            operator=dict(self.operator,first_utc_start=(self.now+datetime.timedelta(seconds=lead)).strftime(module.UTC_FORMAT))
            module.validate_operator(operator,self.now)
        for lead in (118,126):
            operator=dict(self.operator,first_utc_start=(self.now+datetime.timedelta(seconds=lead)).strftime(module.UTC_FORMAT))
            with self.assertRaises(ValueError):module.validate_operator(operator,self.now)
        self.generate()
        windows=json.loads((self.output/'expectations.json').read_text())['utc_windows']
        self.assertEqual(windows[-1]['begin'],'2030-01-01-00:36:00')
        self.assertEqual(windows[-1]['end_exclusive'],'2030-01-01T00:37:00.000256Z')
        self.assertEqual(len(windows),18)
        end=datetime.datetime.fromisoformat(windows[-1]['end_exclusive'].replace('Z','+00:00'))
        self.assertLess((end-self.now).total_seconds(),3600)

    def test_generated_campaign_has_18_runnable_bundle_inputs_and_independent_counts(self):
        # A missing case, wrong geometry, byte arithmetic or stale sample end breaks this seam.
        self.generate(duration_seconds='16.777728')
        suite = load_suite(self.output / 'suite.json')
        self.assertEqual(suite['schema_version'], 2)
        self.assertEqual(suite['suite_id'], 'p3-four-instance-30g-a125-direct-nt-v1')
        self.assertEqual([c['name'] for c in suite['cases']], [
            'all_ready', 'prepare_rollback', 'manual_graceful', 'manual_force',
            'runtime_failure', 'disconnect_reconnect'])
        items = [item for case in suite['cases'] for item in case['repetitions']]
        self.assertEqual(len({item['run_id'] for item in items}), 18)
        expectation = json.loads((self.output / 'expectations.json').read_text())
        self.assertEqual(expectation['samples'], dict(sample_interval_ps=1000000,
            begin=0, end_exclusive=16777728, full_blocks=1024, tail_samples=512,
            groups_per_station=32769, output_blocks=1025))
        wanted = [(4, 4128, 16384000, 16777728000, 4096, 4194432),
                  (3, 3104, 12288000, 12583296000, 3072, 3145824)]
        for nchan, record, compute, total_in, output, total_out in wanted:
            row = expectation['instances'][str(nchan)]
            self.assertEqual((row['record_bytes'], row['full_compute_bytes'],
                row['total_input_bytes'], row['full_output_bytes'], row['total_output_bytes']),
                (record, compute, total_in, output, total_out))
            self.assertEqual(row['records'], 4096125)
            self.assertEqual((row['full_raw_block_bytes'], row['total_raw_bytes'],
                row['tail_compute_bytes'], row['tail_output_bytes'], row['output_samples']),
                (16512000,16908804000,512000,128,131076) if nchan==4 else
                (12416000,12714372000,384000,96,131076))
            self.assertEqual(row['sender_records'], [2064447,2031678])
            self.assertEqual(row['sender_datagram_bytes'],
                [8522037216,8386766784] if nchan==4 else [6408043488,6306328512])
            self.assertEqual(row['sender_target_gbps'], [4.0635,3.999] if nchan==4 else [3.0555,3.007])
            self.assertEqual((row['tail_raw_records'],row['tail_raw_bytes']), (125,516000 if nchan==4 else 388000))
        self.assertEqual(expectation['utc_windows'][0], dict(run_id='p3-all-ready-1',
            begin='2030-01-01-00:02:00', end_exclusive='2030-01-01T00:02:16.777728Z'))
        for index, item in enumerate(items):
            document = json.loads(Path(item['global_path']).read_text())
            self.assertEqual(document['observation']['station_ids'], list(range(1000,1125)))
            self.assertEqual(document['observation']['utc_start'],
                (self.now + datetime.timedelta(seconds=120 * (index + 1))).strftime('%Y-%m-%d-%H:%M:%S'))
            bundle = json.loads((Path(item['bundle_path']) / 'bundle.json').read_text())
            self.assertEqual([i['assignment']['nchan'] for i in bundle['instances']], [4, 4, 4, 3])
            self.assertEqual(bundle['frequency']['full_band_center_hz'], 1300000000)
            self.assertEqual(bundle['weights']['source_shape'], [15,1,125,2,2])

    def test_observed_sparse_core_ids_are_preserved_in_inventory_and_installed_claims(self):
        # Server sysfs, not logical IDs or lscpu dense CORE numbering, is authoritative.
        self.generate()
        observed_core_ids = {
            'qths1': [0,1,3,4,5,6,8,9,1,2,3,4,5,6,8,9],
            'qths2': [0,1,3,4,6,8,9,10,0,1,3,4,5,6,8,9]}
        logical_ids = list(range(8)) + list(range(12,20))
        root = self.output/'inputs/p3-all-ready-1/bundle'
        inventory = json.loads((root/'inventory.json').read_text())
        for host, cores in observed_core_ids.items():
            cpus = next(h['cpus'] for h in inventory['hosts'] if h['physical_host_id']==host)
            expected = [dict(logical_cpu=cpu,socket_id=0 if cpu<12 else 1,core_id=core)
                        for cpu,core in zip(logical_ids,cores)]
            self.assertEqual([dict(logical_cpu=cpu,socket_id=cpus[str(cpu)]['socket_id'],
                core_id=cpus[str(cpu)]['core_id']) for cpu in logical_ids], expected)
            deployment = json.loads((self.output/'hosts'/(host+'.json')).read_text())
            self.assertEqual([c for i in deployment['instances'][:2] for c in i['resources']['cpus']],expected)
            self.assertEqual(cpus['2'],dict(socket_id=0,core_id=3,numa_node=0,smt_siblings=[2,26]))
            self.assertEqual(cpus['26'],cpus['2'])

    def test_generated_deployments_validate_eight_sender_jobs_complete_ipc_and_negative_copy(self):
        # Missing resource families, shared cores, bad fault bindings, or wrong sender split breaks integration.
        self.generate(duration_seconds='16.777728')
        spec = importlib.util.spec_from_file_location('p3_peer', ROOT / 'tests/fixtures/multiserver_acceptance_peer.py')
        peer = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(peer)
        suite = load_suite(self.output / 'suite.json')
        SSHHostAdapter(suite['endpoints'], ssh_path=suite['ssh_path'], timeout_seconds=60)
        SSHHostAdapter(suite['fixture_endpoints'], ssh_path=suite['ssh_path'], timeout_seconds=60)
        configs = {name: json.loads((self.output / 'peers' / (name+'.json')).read_text())
                   for name in self.operator['endpoints']}
        for host in ('qths1', 'qths2'):
            config = peer.validate_config(configs[host])
            deployment = validate_deployment(json.loads(Path(config['host_deployment_path']).read_text()))
            validate_runtime(deployment, True)
            self.assertTrue(deployment['runtime']['processed_output_proof'])
            self.assertEqual(deployment['runtime']['environment']['LD_LIBRARY_PATH'],
                             '/usr/local/cuda-12.8/lib64:/home/user/psrdada/lib')
            self.assertEqual(len(deployment['instances']), 36)
            first = deployment['instances'][:2]
            self.assertEqual([[c['logical_cpu'] for c in i['resources']['cpus']] for i in first],
                             [list(range(8)), list(range(12, 20))])
            self.assertFalse(set(first[0]['resources']['ipc_keys']) & set(first[1]['resources']['ipc_keys']))
            for installed in first:
                keys = installed['resources']['ipc_keys']
                self.assertEqual(len(keys), 146)
                base = 0x3100 + installed['gpu_id'] * 0x1000
                self.assertIn(base+1+17*0x10000, keys)  # eighth header buffer, not merely ring base
            expected_faults = [('p3-runtime-failure-1', 0)] if host=='qths1' else [
                ('p3-runtime-failure-2', 0), ('p3-runtime-failure-3', 1)]
            self.assertEqual([(f['run_id'], f['gpu_id']) for f in deployment['runtime']['fault']], expected_faults)
        for host in ('qtpulsar1', 'qtpulsar2'):
            self.assertEqual(len(configs[host]['jobs']), 72)
        for case in suite['cases']:
            for item in case['repetitions']:
                bundle_root = Path(item['bundle_path'])
                bundle = json.loads((bundle_root / 'bundle.json').read_text())
                document = json.loads(Path(item['global_path']).read_text())
                context = dict(item, case=case['name'], bundle_id=bundle['bundle_id'],
                    identity=suite['identity'], observation=document['observation'],
                    assignments=document['assignments'], samples_per_packet=512,
                    bundle_manifest_sha256=peer.sha(bundle_root / 'MANIFEST.sha256'),
                    destinations=[dict(server_id=i['server_id'], gpu_id=i['gpu_id'],
                        match=i['deployment']['flow']['match']) for i in bundle['instances']])
                coverage = []
                for host in ('qtpulsar1', 'qtpulsar2'):
                    jobs = peer.check_sender(configs[host], context)
                    self.assertEqual(len(jobs), 4)
                    for row in jobs:
                        cfg = row['config']
                        self.assertEqual(cfg['station']['station_ids'], list(range(1000,1063)) if host=='qtpulsar1' else list(range(1063,1125)))
                        self.assertEqual(cfg['time']['group_count'], 32769)
                        self.assertEqual(cfg['packet']['sample_interval_ps'], '1000000')
                        self.assertEqual(cfg['transmit']['target_gbps'],
                            (3.0555 if host=='qtpulsar1' else 3.007) if cfg['packet']['nchan']==3 else
                            (4.0635 if host=='qtpulsar1' else 3.999))
                        coverage.extend((row['job']['server_id'],row['job']['gpu_id'],s) for s in row['stations'])
                self.assertEqual(len(coverage),500)
                self.assertEqual(len(set(coverage)),500)
                for instance in bundle['instances']:
                    self.assertEqual(sorted(s for h,g,s in coverage if
                        (h,g)==(instance['server_id'],instance['gpu_id'])), list(range(1000,1125)))
                checked = [peer.check(configs[h], context) for h in ('qths1','qths2')]
                if case['name']=='prepare_rollback':
                    negative = [r['negative_fixture'] for r in checked if r.get('negative_fixture')]
                    self.assertEqual(len(negative), 1)
                    self.assertEqual(negative[0]['binding']['server_id'], 'qths2')
                    self.assertEqual(negative[0]['binding']['gpu_id'], 1)
                    good = bundle_root / negative[0]['relative_path']
                    bad = Path(negative[0]['negative_root']) / negative[0]['relative_path']
                    self.assertNotEqual(good.read_bytes(), bad.read_bytes())
                    self.assertEqual(good.stat().st_nlink, 1)
                    self.assertEqual(bad.stat().st_nlink, 1)

    def test_invalid_operator_or_schedule_never_publishes_partial_inputs(self):
        # Reject stale schedules, insufficient lifecycle slots and invented build identities before publication.
        variants = [dict(first_utc_start='2030-01-01-00:00:00'),
            dict(first_utc_start='2030-01-01-00:01:58'),
            dict(first_utc_start='2030-01-01-00:02:06'),
            dict(first_utc_start='2030-01-01T00:10:00Z'),
            dict(slot_seconds=119), dict(slot_seconds=121), dict(slot_seconds=True),
            dict(campaign_root='/'), dict(source_root='relative'), dict(extra=True)]
        bad_pin = copy.deepcopy(self.operator)
        bad_pin['receivers']['qths2']['binaries']['receiver']['sha256'] = 'unknown'
        bad_leaf = copy.deepcopy(self.operator)
        bad_leaf['senders']['qtpulsar1']['leaf'] = False
        bad_ipc = copy.deepcopy(self.operator)
        bad_ipc['receivers']['qths2']['ipc']['header_buffers'] = 65
        bad_endpoint = copy.deepcopy(self.operator)
        bad_endpoint['endpoints']['qths1']['ssh_host'] = 'not an alias'
        for operator in [dict(self.operator, **v) for v in variants] + [bad_pin, bad_leaf, bad_ipc, bad_endpoint]:
            with self.subTest(operator=operator), self.assertRaises(ValueError):
                self.generate(operator)
            self.assertFalse(self.output.exists())
            self.assertEqual(list(self.root.glob('.p3-campaign-*')), [])

    def test_existing_output_including_empty_directory_is_never_replaced(self):
        self.output.mkdir()
        inode = self.output.stat().st_ino
        for content in (None, b'user-owned bytes'):
            if content:
                (self.output/'sentinel').write_bytes(content)
            with self.assertRaises(ValueError):
                self.generate()
            self.assertEqual(self.output.stat().st_ino, inode)
            if content:
                self.assertEqual((self.output/'sentinel').read_bytes(), content)

    def test_missing_offline_shared_or_wrong_numa_topology_is_rejected_before_publication(self):
        for mutation in ('offline','shared-core','missing-map','missing-selected','missing-sibling',
                         'missing-online','wrong-numa','inconsistent-sibling','boolean-online'):
            operator = copy.deepcopy(self.operator)
            receiver = operator['receivers']['qths2']
            if mutation=='offline':receiver['online_cpus'].remove(2)
            elif mutation=='shared-core':
                receiver['cpus']['3']['core_id']=3
                receiver['cpus']['27']['core_id']=3
            elif mutation=='missing-map':del receiver['cpus']
            elif mutation=='missing-selected':del receiver['cpus']['2']
            elif mutation=='missing-sibling':del receiver['cpus']['26']
            elif mutation=='missing-online':del receiver['online_cpus']
            elif mutation=='wrong-numa':receiver['cpus']['2']['numa_node']=1
            elif mutation=='inconsistent-sibling':receiver['cpus']['26']['core_id']=4
            else:receiver['online_cpus'][0]=True
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                self.generate(operator)
            self.assertFalse(self.output.exists())
            self.assertEqual(list(self.root.glob('.p3-campaign-*')), [])

    def test_versioned_cli_publishes_once_and_refuses_repeat(self):
        operator = copy.deepcopy(self.operator)
        operator['first_utc_start'] = (datetime.datetime.now(datetime.timezone.utc)+
            datetime.timedelta(seconds=122)).strftime('%Y-%m-%d-%H:%M:%S')
        path = self.root/'operator.json';path.write_text(json.dumps(operator))
        argv = [sys.executable,'-B',str(ROOT/'tests/fixtures/multiserver_campaign_fixture.py'),
                '--operator',str(path),'--output',str(self.output)]
        self.assertEqual(subprocess.run(argv,capture_output=True,text=True).returncode,0)
        suite = load_suite(self.output/'suite.json')
        for case in suite['cases']:
            for item in case['repetitions']:
                bundle = json.loads((Path(item['bundle_path'])/'bundle.json').read_text())
                self.assertEqual([i['deployment']['execution']['receiver_wr_num'] for i in bundle['instances']],
                    [1024,1024,1024,1024])
        from scripts.multiserver_acceptance import AcceptanceRunner
        AcceptanceRunner(self.output/'suite.json',self.root/'results')._preflight()
        before = hashlib.sha256((self.output/'suite.json').read_bytes()).hexdigest()
        repeat = subprocess.run(argv,capture_output=True,text=True)
        self.assertNotEqual(repeat.returncode,0)
        self.assertIn('already exists',repeat.stderr)
        self.assertEqual(hashlib.sha256((self.output/'suite.json').read_bytes()).hexdigest(),before)

    def test_generated_host_root_supports_read_only_cli_without_manual_parent_setup(self):
        # Isolated startup regression: STATUS never starts a daemon/native pipeline.
        self.generate()
        for host in ('qths1','qths2'):
            config_path=self.output/'hosts'/(host+'.json')
            config=json.loads(config_path.read_text())
            self.assertEqual(len(config['instances']),36)  # Real full multi-binding loader.
            self.assertFalse(Path(config['root']).exists())
            for instance in config['instances'][:2]:
                path=self.output/'precheck'/(host+'-gpu'+str(instance['gpu_id'])+'.json')
                command=json.loads(path.read_text())
                self.assertEqual(command['operation'],'status')
                self.assertEqual({k:command[k] for k in ('run_id','bundle_id','server_id','gpu_id','observation_sha256')},
                    {k:instance[k] for k in ('run_id','bundle_id','server_id','gpu_id','observation_sha256')})
                argv=[sys.executable,'-B',str(ROOT/'tests/fixtures/multiserver_acceptance_peer.py'),
                      '--deployment',str(config_path)]
                result=subprocess.run(argv,input=json.dumps(command)+'\n',capture_output=True,text=True,timeout=15)
                self.assertEqual(result.returncode,0,result.stderr)
                report=json.loads(result.stdout)
                self.assertEqual((report['state'],report['outcome'],report['generation']),('NEW','UNKNOWN',None))
            self.assertFalse((Path(config['root'])/'daemon.json').exists())
            self.assertFalse((Path(config['root'])/'journal.sqlite').exists())
            self.assertEqual([path.name for path in Path(config['root']).iterdir()],['agent.lock'])
        for host in ('qths1','qths2','qtpulsar1','qtpulsar2'):
            parent=self.output/'state'/host
            self.assertEqual(parent.stat().st_mode & 0o777,0o700)
            if host.startswith('qths'):
                self.assertEqual((parent/'runs').stat().st_mode & 0o777,0o700)
                self.assertEqual((parent/'logs').stat().st_mode & 0o777,0o700)
                self.assertEqual(list((parent/'runs').iterdir()),[])
                self.assertEqual(list((parent/'logs').iterdir()),[])
            else:
                self.assertFalse((parent/'sender').exists())

    def test_remote_run_dir_declarations_are_not_normalized_by_generator_host(self):
        target=self.root/'local-target';target.mkdir()
        alias=self.root/'remote-declaration';alias.symlink_to(target,target_is_directory=True)
        # A remote path can coincide with a different local symlink topology.
        for index,remote_root in enumerate((str(alias),'/home/user/wy/p3-remote-lexical')):
            operator=copy.deepcopy(self.operator);operator['campaign_root']=remote_root
            self.output=self.root/('remote-path-fixture-'+str(index))
            self.generate(operator)
            for host in ('qths1','qths2'):
                config=json.loads((self.output/'hosts'/(host+'.json')).read_text())
                self.assertEqual(config['root'],remote_root+'/state/'+host+'/host')
                for instance in config['instances']:
                    expected=remote_root+'/state/'+host+'/runs/'+instance['run_id']+'-gpu'+str(instance['gpu_id'])
                    self.assertEqual(instance['resources']['run_dir'],expected)


class NormalOnlyCampaignTest(unittest.TestCase):
    setUp = CampaignFixtureTest.setUp
    generate = CampaignFixtureTest.generate

    def test_public_cli_emits_only_three_four_instance_inputs_without_faults(self):
        # Catches generation of unused faults, changed workload and permissive full-suite loading.
        self.now = datetime.datetime.now(datetime.timezone.utc)
        self.operator['first_utc_start'] = (self.now + datetime.timedelta(seconds=123)).strftime('%Y-%m-%d-%H:%M:%S')
        operator_path = self.root/'operator.json';operator_path.write_text(json.dumps(self.operator))
        run = subprocess.run([sys.executable, '-B', str(ROOT/'tests/fixtures/multiserver_campaign_fixture.py'),
            '--operator', str(operator_path), '--output', str(self.output), '--normal-only'],
            capture_output=True, text=True, timeout=30)
        self.assertEqual(run.returncode, 0, run.stderr)
        suite = load_suite(self.output/'suite.json')
        self.assertEqual(suite['suite_id'], 'p3-four-instance-30g-a125-direct-nt-normal-v1')
        self.assertEqual(suite['required_cases'], ['all_ready'])
        self.assertEqual([c['name'] for c in suite['cases']], ['all_ready'])
        self.assertEqual(len(suite['cases'][0]['repetitions']), 3)
        self.assertEqual(len(list((self.output/'inputs').iterdir())), 3)
        self.assertFalse(any('negative' in p.name for p in self.output.rglob('*')))
        for host in ('qths1','qths2'):
            deployment = json.loads((self.output/'hosts'/(host+'.json')).read_text())
            validate_runtime(deployment, False)
            self.assertEqual(deployment['runtime']['kind'], 'pipeline')
            self.assertNotIn('fault', deployment['runtime'])
            self.assertEqual(len(deployment['instances']), 6)
            self.assertEqual(suite['endpoints'][host]['host_entrypoint'], str(ROOT/'scripts/multiserver_host.py'))
        for sender in ('qtpulsar1','qtpulsar2'):
            self.assertEqual(len(json.loads((self.output/'peers'/(sender+'.json')).read_text())['jobs']), 12)
        from scripts.multiserver_acceptance import AcceptanceRunner
        runner = AcceptanceRunner(suite, self.root/'results', normal_only=True)
        runner._preflight()
        self.assertEqual(len(runner.inputs), 3)
        for inputs in runner.inputs.values():
            self.assertEqual(inputs['global_document']['observation']['duration_seconds'], '60.000256')
            self.assertEqual([i['assignment']['nchan'] for i in inputs['bundle']['instances']], [4,4,4,3])
            self.assertEqual([(i['deployment']['execution']['receiver_wr_num'],
                i['deployment']['execution']['unpack_window_blocks'],
                i['deployment']['execution']['unpack_reorder_horizon_groups'])
                for i in inputs['bundle']['instances']], [(1024,27,416)]*4)
        rejected = subprocess.run([sys.executable, '-B', str(ROOT/'scripts/multiserver_acceptance.py'),
            '--suite', str(self.output/'suite.json'), '--output', str(self.root/'unselected')],
            capture_output=True, text=True, timeout=10)
        self.assertEqual(rejected.returncode, 1)
        self.assertEqual(json.loads(rejected.stdout)['TEST_RESULT'], 'HARNESS_FAIL')
        self.assertFalse((self.root/'unselected').exists())
        normal_count = sum(p.is_file() for p in self.output.rglob('*'))
        normal_bundle = runner.inputs['p3-all-ready-1']['bundle']
        self.output = self.root/'full';self.operator['campaign_root'] = str(self.output)
        self.generate()
        full = load_suite(self.output/'suite.json')
        self.assertEqual(len(full['cases']), 6)
        self.assertLess(normal_count, sum(p.is_file() for p in self.output.rglob('*'))//2)
        full_bundle = json.loads((self.output/'inputs/p3-all-ready-1/bundle/bundle.json').read_text())
        self.assertEqual([i['deployment'] for i in normal_bundle['instances']],
            [i['deployment'] for i in full_bundle['instances']])

    def test_normal_subset_declaration_rejects_skipped_duplicate_or_full_identity(self):
        self.generate(normal_only=True)
        suite = load_suite(self.output/'suite.json')
        for mutation in ('required','duplicate-required','case','duplicate-case','skipped-run','duplicate-run','full-id','schema1'):
            bad = copy.deepcopy(suite)
            if mutation=='required':bad['required_cases'].append('runtime_failure')
            elif mutation=='duplicate-required':bad['required_cases'].append('all_ready')
            elif mutation=='case':bad['cases'][0]['name']='runtime_failure'
            elif mutation=='duplicate-case':bad['cases'].append(copy.deepcopy(bad['cases'][0]))
            elif mutation=='skipped-run':bad['cases'][0]['repetitions'].pop()
            elif mutation=='duplicate-run':bad['cases'][0]['repetitions'][1]=copy.deepcopy(bad['cases'][0]['repetitions'][0])
            elif mutation=='full-id':bad['suite_id']='p3-four-instance-30g-a125-direct-nt-v1'
            else:
                bad['schema_version']=1;del bad['campaign_id'];del bad['required_cases']
            with self.subTest(mutation=mutation),self.assertRaises(ValueError):load_suite(bad)


class Qths1CampaignTest(unittest.TestCase):
    setUp = CampaignFixtureTest.setUp
    generate = CampaignFixtureTest.generate

    def test_generated_control_endpoint_executes_native_host_status_without_allocating(self):
        self.generate(qths1_only=True)
        suite=load_suite(self.output/'suite.json')
        endpoint=suite['endpoints']['qths1']
        config=json.loads(Path(endpoint['deployment_path']).read_text())
        self.assertEqual(config['runtime']['kind'],'pipeline')
        root=Path(config['root'])
        for gpu in (0,1):
            command=json.loads((self.output/'precheck'/('qths1-gpu'+str(gpu)+'.json')).read_text())
            argv=[sys.executable,'-B',endpoint['host_entrypoint'],'--deployment',endpoint['deployment_path']]
            result=subprocess.run(argv,input=json.dumps(command)+'\n',capture_output=True,text=True,timeout=15)
            self.assertEqual(result.returncode,0,result.stderr)
            report=json.loads(result.stdout)
            self.assertEqual((report['state'],report['outcome'],report['generation']),('NEW','UNKNOWN',None))
            for field in ('run_id','bundle_id','server_id','gpu_id','observation_sha256'):
                self.assertEqual(report[field],command[field])
            foreign=dict(command,observation_sha256='0'*64)
            rejected=subprocess.run(argv,input=json.dumps(foreign)+'\n',capture_output=True,text=True,timeout=15)
            self.assertEqual(rejected.returncode,2)
            self.assertEqual(rejected.stdout,'')
        self.assertEqual(endpoint['host_entrypoint'],str(ROOT/'scripts/multiserver_host.py'))
        self.assertTrue(all(e['host_entrypoint']==str(ROOT/'tests/fixtures/multiserver_acceptance_peer.py')
            for e in suite['fixture_endpoints'].values()))
        self.assertEqual([path.name for path in root.iterdir()],['agent.lock'])
        for name in ('runs','logs'):
            self.assertEqual(list((self.output/'state/qths1'/name).iterdir()),[])

    def test_public_cli_generates_only_qths1_three_normal_runs_with_60s_tail(self):
        # Catches qths2 leakage, floored packet budgets and recentered/changed inputs.
        self.now = datetime.datetime.now(datetime.timezone.utc)
        self.operator['first_utc_start'] = (self.now + datetime.timedelta(seconds=123)).strftime('%Y-%m-%d-%H:%M:%S')
        operator_path = self.root/'operator.json'
        operator_path.write_text(json.dumps(self.operator))
        run = subprocess.run([sys.executable, '-B', str(ROOT/'tests/fixtures/multiserver_campaign_fixture.py'),
            '--operator', str(operator_path), '--output', str(self.output), '--qths1-only'],
            capture_output=True, text=True, timeout=30)
        self.assertEqual(run.returncode, 0, run.stderr)
        self.check_qths1()

    def check_qths1(self):
        from scripts.multiserver_acceptance import AcceptanceRunner
        suite = load_suite(self.output/'suite.json')
        self.assertEqual(suite['suite_id'], 'p3-qths1-two-instance-a125-direct-nt-60s-v1')
        self.assertEqual(suite['required_cases'], ['all_ready'])
        self.assertEqual([c['name'] for c in suite['cases']], ['all_ready'])
        self.assertEqual(set(suite['endpoints']), {'qths1'})
        self.assertEqual(set(suite['fixture_endpoints']), {'qths1','qtpulsar1','qtpulsar2'})
        self.assertFalse(any('qths2' in str(p.relative_to(self.output)) for p in self.output.rglob('*')))
        expected = json.loads((self.output/'expectations.json').read_text())
        self.assertEqual(expected['duration'], dict(requested_seconds='60', effective_seconds='60.000256',
            alignment='ceil_to_packet_group', padding_samples=256))
        for index,window in enumerate(expected['utc_windows']):
            begin=datetime.datetime.strptime(window['begin'],'%Y-%m-%d-%H:%M:%S')
            end=datetime.datetime.fromisoformat(window['end_exclusive'].replace('Z','+00:00')).replace(tzinfo=None)
            self.assertEqual(end-begin,datetime.timedelta(seconds=60,microseconds=256))
            if index:self.assertEqual(begin-previous,datetime.timedelta(seconds=120))
            previous=begin
        self.assertEqual(expected['samples'], dict(sample_interval_ps=1000000, begin=0,
            end_exclusive=60000256, full_blocks=3662, tail_samples=2048,
            groups_per_station=117188, output_blocks=3663))
        self.assertEqual(set(expected['memory_budget']), {'qths1'})
        self.assertEqual(set(expected['operator']['receivers']), {'qths1'})
        self.assertNotIn('qths2', expected['operator']['endpoints'])
        row = expected['instances']['4']
        self.assertEqual((row['records'],row['total_raw_bytes'],row['tail_raw_records'],row['tail_raw_bytes']),
            (14648500,60469008000,500,2064000))
        self.assertEqual((row['total_input_bytes'],row['total_output_bytes'],row['tail_compute_bytes'],
            row['tail_output_bytes'],row['output_samples']), (60000256000,15000064,2048000,512,468752))
        self.assertEqual(row['sender_records'], [7382844,7265656])
        self.assertEqual(row['sender_datagram_bytes'], [30476380032,29992627968])
        self.assertEqual(row['sender_target_gbps'], [4.0635,3.999])
        deployment = json.loads((self.output/'hosts/qths1.json').read_text())
        validate_runtime(deployment, False)
        self.assertEqual(deployment['runtime']['kind'], 'pipeline')
        self.assertNotIn('fault', deployment['runtime'])
        self.assertEqual(len(deployment['instances']), 6)
        runner = AcceptanceRunner(self.output/'suite.json', self.root/'results', normal_only=True, continue_packet_loss=True)
        runner._preflight()
        self.assertEqual(len(runner.inputs), 3)
        spec = importlib.util.spec_from_file_location('p3_peer', ROOT/'tests/fixtures/multiserver_acceptance_peer.py')
        peer = importlib.util.module_from_spec(spec); spec.loader.exec_module(peer)
        for index,item in enumerate(suite['cases'][0]['repetitions'],1):
            self.assertEqual(item['run_id'], 'p3-qths1-60s-all-ready-'+str(index))
            document = json.loads(Path(item['global_path']).read_text())
            self.assertEqual(document['observation']['duration_seconds'], '60.000256')
            self.assertEqual(document['channels']['first_center_frequency_hz'], 1293000000)
            self.assertEqual(document['channels']['nchan'], 8)
            self.assertEqual([(a['server_id'],a['gpu_id'],a['first_channel_id'],a['nchan']) for a in document['assignments']],
                [('qths1',0,100,4),('qths1',1,104,4)])
            bundle = json.loads((Path(item['bundle_path'])/'bundle.json').read_text())
            self.assertEqual([i['deployment']['execution']['receiver_wr_num'] for i in bundle['instances']],
                [1024,1024])
            for gpu in (0,1):
                bad = copy.deepcopy(bundle)
                bad['instances'][gpu]['deployment']['execution']['receiver_wr_num'] = 64
                with self.subTest(run_id=item['run_id'],gpu=gpu), self.assertRaisesRegex(ValueError,'NT ring/execution'):
                    runner._campaign_geometry(bad,document)
            context = dict(identity=suite['identity'], suite_id=suite['suite_id'], run_id=item['run_id'],
                case='all_ready', bundle_id=bundle['bundle_id'], observation=document['observation'],
                assignments=document['assignments'],samples_per_packet=512,
                destinations=[dict(server_id=i['server_id'],gpu_id=i['gpu_id'],match=i['deployment']['flow']['match']) for i in bundle['instances']])
            self.assertEqual(peer.check(json.loads((self.output/'peers/qths1.json').read_text()),context)['receiver_instances'],
                [['qths1',0],['qths1',1]])
            for sender in ('qtpulsar1','qtpulsar2'):
                jobs = peer.check_sender(json.loads((self.output/'peers'/(sender+'.json')).read_text()),context)
                self.assertEqual(len(jobs),2)
                for destination,job in enumerate(jobs):
                    self.assertEqual(job['config']['time']['group_count'],117188)
                    self.assertEqual(job['config']['source']['port'],41000+destination)
            self.assertEqual(runner.inputs[item['run_id']]['duration'], expected['duration'])
        with self.assertRaises(ValueError):
            AcceptanceRunner(suite,self.root/'without-normal')
        bad=copy.deepcopy(suite);bad['required_cases'].append('runtime_failure')
        with self.assertRaises(ValueError):load_suite(bad)
        bad=copy.deepcopy(suite);bad['endpoints']['qths2']=bad['endpoints']['qths1']
        with self.assertRaises(ValueError):load_suite(bad)

    def test_qths1_does_not_require_qths2_operator_or_phase0_facts(self):
        for field in ('endpoints','receivers'):self.operator[field].pop('qths2')
        phase = Path(self.operator['phase0_path']); facts=json.loads(phase.read_text())
        facts['hosts']=[h for h in facts['hosts'] if h['host']!='qths2']
        facts['operator_cpu_maps'].pop('qths2');facts['endpoint_facts'].pop('qths2')
        phase.write_text(json.dumps(facts));self.operator['phase0_sha256']=hashlib.sha256(phase.read_bytes()).hexdigest()
        self.generate(qths1_only=True)
        self.check_qths1()

    def test_qths1_preserves_old_frequencies_profiles_and_weight_bytes(self):
        self.generate(duration_seconds='16.777728')
        old=json.loads((self.output/'inputs/p3-all-ready-1/bundle/bundle.json').read_text())
        old_root=self.output/'inputs/p3-all-ready-1/bundle'
        self.output=self.root/'qths1';self.operator['campaign_root']=str(self.output)
        self.generate(qths1_only=True)
        item=load_suite(self.output/'suite.json')['cases'][0]['repetitions'][0]
        root=Path(item['bundle_path']);new=json.loads((root/'bundle.json').read_text())
        for before,after in zip(old['instances'][:2],new['instances']):
            self.assertEqual((old_root/before['path']/'weights.npy').read_bytes(),(root/after['path']/'weights.npy').read_bytes())
            old_observation=json.loads((old_root/before['path']/'observation.json').read_text())
            new_observation=json.loads((root/after['path']/'observation.json').read_text())
            self.assertEqual(old_observation['metadata'],new_observation['metadata'])
            self.assertEqual(new_observation['metadata']['center_frequency_hz'],
                1294500000 if after['gpu_id']==0 else 1298500000)
            before=copy.deepcopy(before['deployment']);after=copy.deepcopy(after['deployment'])
            before.pop('paths');after.pop('paths')
            self.assertEqual(before,after)
        runner=__import__('scripts.multiserver_acceptance',fromlist=['AcceptanceRunner']).AcceptanceRunner(
            self.output/'suite.json',self.root/'results',normal_only=True)
        document=json.loads(Path(item['global_path']).read_text())
        for mutation in ('frequency','channel','duration','cpu','ring'):
            bad=copy.deepcopy(new);doc=copy.deepcopy(document)
            if mutation=='frequency':doc['channels']['first_center_frequency_hz']=1296500000
            elif mutation=='channel':doc['assignments'][1]['first_channel_id']=108
            elif mutation=='duration':doc['observation']['duration_seconds']='60'
            elif mutation=='cpu':bad['instances'][0]['deployment']['cpu']['receiver']=[8]
            else:bad['instances'][0]['deployment']['ring_counts']['compute']=8
            with self.subTest(mutation=mutation),self.assertRaises(ValueError):runner._campaign_geometry(bad,doc)

    def test_default_four_instance_generation_uses_nominal_60s(self):
        from multiserver_fixture import deployment_example
        self.assertTrue(all(p['execution']['receiver_wr_num']==64
            for p in deployment_example()['profiles'].values()))
        generic=json.loads((ROOT/'config/deployments/multiserver.example.json').read_text())
        self.assertTrue(all(p['execution']['receiver_wr_num']==64
            for p in generic['profiles'].values()))
        self.generate()
        suite=load_suite(self.output/'suite.json')
        self.assertEqual(set(suite['endpoints']),{'qths1','qths2'})
        self.assertEqual(len(suite['cases']),6)
        document=json.loads(Path(suite['cases'][0]['repetitions'][0]['global_path']).read_text())
        self.assertEqual(document['observation']['duration_seconds'],'60.000256')
        self.assertEqual([a['nchan'] for a in document['assignments']],[4,4,4,3])

    def experiment(self):
        return json.loads((ROOT/'config/testing/multiserver-qths1-4plus4-v1.json').read_text())

    def test_experiment_replays_4plus4_and_requires_the_original_input_on_resume(self):
        from scripts.multiserver_acceptance import AcceptanceRunner
        experiment=self.experiment()
        self.generate(experiment=experiment)
        suite=load_suite(self.output/'suite.json')
        self.assertEqual(suite['schema_version'],3)
        self.assertEqual(set(suite['endpoints']),{'qths1'})
        self.assertFalse((self.output/'hosts/qths2.json').exists())
        runner=AcceptanceRunner(suite,self.root/'results',normal_only=True,experiment=experiment)
        runner._preflight()
        self.assertEqual(len(runner.inputs),3)
        item=suite['cases'][0]['repetitions'][0]
        run=runner.inputs[item['run_id']]
        self.assertEqual(run['duration'],dict(requested_seconds='60',effective_seconds='60.000256',
            alignment='ceil_to_packet_group',padding_samples=256))
        self.assertEqual([(a['first_channel_id'],a['nchan']) for a in run['global_document']['assignments']],[(100,4),(104,4)])
        expected=json.loads((self.output/'expectations.json').read_text())['instances']['4']
        self.assertEqual(expected['sender_target_gbps'],[4.0635,3.999])
        self.assertEqual(expected['total_output_bytes'],15000064)
        result=runner.output/item['run_id'];result.mkdir(parents=True)
        (result/'inputs.json').write_text(json.dumps(run))
        changed=copy.deepcopy(experiment);changed['sample_interval_ps']=1000001
        with self.assertRaisesRegex(ValueError,'experiment'):
            AcceptanceRunner(suite,runner.output,normal_only=True,resume=True,experiment=changed)
        with self.assertRaisesRegex(ValueError,'experiment'):
            AcceptanceRunner(suite,runner.output,normal_only=True,resume=True)
        gpu=Path(item['global_path']);doc=json.loads(gpu.read_text());doc['observation']['station_ids'].pop()
        gpu.write_text(json.dumps(doc))
        with self.assertRaisesRegex(ValueError,'identity|experiment'):
            AcceptanceRunner(suite,runner.output,normal_only=True,resume=True,experiment=experiment)._preflight()

    def test_experiment_resume_rejects_tampered_finished_result_before_loading_cached_inputs(self):
        from scripts.multiserver_acceptance import AcceptanceRunner
        experiment=self.experiment();self.generate(experiment=experiment)
        suite=load_suite(self.output/'suite.json');output=self.root/'results'
        run=suite['cases'][0]['repetitions'][0]['run_id'];result=output/run/'result.json'
        result.parent.mkdir(parents=True);result.write_text('{"TEST_RESULT":"PASS"}')
        (output/'summary-1.json').write_text(json.dumps(dict(runs=[dict(run_id=run,
            evidence_path=run+'/result.json',evidence_sha256=hashlib.sha256(result.read_bytes()).hexdigest())])))
        result.write_text('{"TEST_RESULT":"INCOMPLETE"}')
        with self.assertRaisesRegex(ValueError,'evidence SHA256'):
            AcceptanceRunner(suite,output,normal_only=True,resume=True,experiment=experiment)._preflight()

    def test_experiment_adjusts_receiver_queue_for_four_stations_without_other_changes(self):
        from scripts.multiserver_acceptance import AcceptanceRunner
        experiment=self.experiment();experiment.update(station_ids=[10,12,15,18],receiver_wr_num=64)
        self.generate(experiment=experiment)
        runner=AcceptanceRunner(self.output/'suite.json',self.root/'results',normal_only=True,experiment=experiment)
        runner._preflight()
        inputs=next(iter(runner.inputs.values()))
        self.assertEqual([i['deployment']['execution']['receiver_wr_num'] for i in inputs['bundle']['instances']],[64,64])
        self.assertEqual([r['target_bps'] for r in inputs['experiment_senders']['qtpulsar1']],[129000000,129000000])

    def test_experiment_changes_gpu_count_channel_width_and_cadence_with_one_input(self):
        from scripts.multiserver_acceptance import AcceptanceRunner
        experiment=self.experiment();experiment.update(sample_interval_ps=800000,duration_seconds='60.0005')
        placements=experiment['assignments']
        for item,nchan in zip(placements,(8,7)):
            item['nchan']=nchan
            item['deployment']['reservation']['host_ram_bytes']=2*1024**3
        third=copy.deepcopy(placements[0]);third.update(server_id='qths2',nchan=7)
        placements.append(third)
        self.generate(experiment=experiment)
        suite=load_suite(self.output/'suite.json')
        runner=AcceptanceRunner(suite,self.root/'results',normal_only=True,experiment=experiment)
        runner._preflight()
        item=suite['cases'][0]['repetitions'][0]
        run=runner.inputs[item['run_id']]
        self.assertEqual(run['duration']['effective_seconds'],'60.0006656')
        self.assertEqual([(a['server_id'],a['gpu_id'],a['first_channel_id'],a['nchan'])
            for a in run['global_document']['assignments']],[('qths1',0,100,8),('qths1',1,108,7),('qths2',0,115,7)])
        sender=Path(item['bundle_path']).parent/'sender-qtpulsar1-0.json'
        sender_bytes=sender.read_bytes();cfg=json.loads(sender_bytes)
        self.assertEqual(cfg['packet']['sample_interval_ps'],'800000')
        self.assertEqual(cfg['packet']['nchan'],8)
        self.assertIn(b'"target_gbps":10.119375',sender_bytes)
        self.assertEqual(cfg['time']['group_count'],146486)
        self.assertEqual(cfg['destination'],dict(ip='174.0.1.111',port=10000,path_mtu=9000))
        expected=json.loads((self.output/'expectations.json').read_text())
        self.assertEqual(expected['instances']['8']['record_bytes'],8224)
        self.assertEqual(expected['utc_windows'][0]['end_exclusive'],'2030-01-01T00:03:00.0006656Z')

    def test_experiment_rejects_incompatible_native_cadence_or_schedule_without_lifecycle_headroom(self):
        for field,value,error in (('sample_interval_ps',1000001,'cadence'),
                                  ('sample_interval_ps',512000,'MEAN128'),
                                  ('duration_seconds','119.999488','30s')):
            experiment=self.experiment();experiment[field]=value
            with self.subTest(field=field,value=value),self.assertRaisesRegex(ValueError,error):
                self.generate(experiment=experiment)
            self.assertFalse(self.output.exists())

    def test_experiment_rejects_unknown_gpu_oversized_packet_and_underreserved_memory(self):
        for name,field,value,error in (
            ('gpu','gpu_id',10,'GPU'),('mtu','nchan',9,'MTU'),('memory','nchan',8,'memory')
        ):
            experiment=self.experiment();experiment['assignments'][0][field]=value
            with self.subTest(name=name),self.assertRaisesRegex(ValueError,error):
                self.generate(experiment=experiment)
            self.assertFalse(self.output.exists())

    def test_single_gpu_experiment_checks_sender_and_receiver_against_frozen_plan(self):
        from scripts.multiserver_acceptance import AcceptanceRunner
        experiment=self.experiment();experiment['assignments']=experiment['assignments'][1:]
        self.generate(experiment=experiment)
        suite=load_suite(self.output/'suite.json');item=suite['cases'][0]['repetitions'][0]
        runner=AcceptanceRunner(suite,self.root/'results',normal_only=True,experiment=experiment)
        runner._preflight();run=runner.inputs[item['run_id']];document=run['global_document'];bundle=run['bundle']
        self.assertEqual([p.name for p in (self.output/'precheck').glob('*.json')],['qths1-gpu1.json'])
        context=dict(identity=suite['identity'],suite_id=suite['suite_id'],run_id=item['run_id'],case='all_ready',
            bundle_id=bundle['bundle_id'],observation=document['observation'],assignments=document['assignments'],
            samples_per_packet=512,bundle_manifest_sha256=run['input_identities']['bundle_manifest_sha256'],
            destinations=[dict(server_id=i['server_id'],gpu_id=i['gpu_id'],match=i['deployment']['flow']['match'])
                          for i in bundle['instances']],experiment_sha256=suite['experiment_sha256'],
            experiment_senders=run['experiment_senders'],receiver_bindings=[
                {k:i[k] for k in ('server_id','gpu_id','observation_sha256')} for i in bundle['instances']])
        spec=importlib.util.spec_from_file_location('p3_peer', ROOT/'tests/fixtures/multiserver_acceptance_peer.py')
        peer=importlib.util.module_from_spec(spec);spec.loader.exec_module(peer)
        transmitter=json.loads((self.output/'peers/qtpulsar1.json').read_text())
        self.assertEqual(len(peer.check_sender(transmitter,context)),1)
        receiver=json.loads((self.output/'peers/qths1.json').read_text())
        self.assertEqual(peer.check(receiver,context)['receiver_instances'],[['qths1',1]])
        path=Path(transmitter['jobs'][0]['config_path']);sender_config=json.loads(path.read_text());orig_bytes=path.read_bytes()
        for field,mutation in (('source',dict(port=41500)),('transmit',dict(target_gbps=8))):
            bad=copy.deepcopy(transmitter);cfg=copy.deepcopy(sender_config);cfg[field].update(mutation)
            path.write_text(json.dumps(cfg));bad['jobs'][0]['config_sha256']=hashlib.sha256(path.read_bytes()).hexdigest()
            with self.subTest(field=field),self.assertRaises(ValueError):peer.check_sender(bad,context)
        path.write_bytes(orig_bytes)
        path=Path(receiver['host_deployment_path']);deployment=json.loads(path.read_text())
        deployment['instances'][0]['observation_sha256']='1'*64
        path.write_text(json.dumps(deployment));receiver['host_deployment_sha256']=hashlib.sha256(path.read_bytes()).hexdigest()
        with self.assertRaises(ValueError):peer.check(receiver,context)


if __name__ == '__main__':
    unittest.main()
