"""Acceptance runner tests: real MS06 store/controller, host policy and transport.

Only hardware/runtime and the SSH executable boundary are substituted. None of
these local tests represents sender traffic, CUDA, SysV IPC or remote acceptance.
"""
import copy
import datetime
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'scripts'))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from multiserver_controller_test import FakeClock, FakeHosts
from multiserver_fixture import write_example_inputs
from scripts.multiserver.bundle import build_bundle

try:
    from scripts.multiserver_acceptance import AcceptanceRunner, load_suite
except ImportError:
    AcceptanceRunner = load_suite = None


class Fixture:
    """Explicit dataflow double. Real runs require a separately pinned fixture."""
    def __init__(self, hosts):
        self.hosts = hosts
        self.events = []
        self.unsupported = False
        self.bad_cleanup = False
        self.bad_counts = False
        self.fail_arm = False
        self.complete_on_collect = False
        self.fault_target=next(iter(hosts.hosts))

    def fault_plan(self,context):
        key=self.fault_target
        instance=next(i for i in self.hosts.bundle['instances'] if (i['server_id'],i['gpu_id'])==key)
        return dict(binding=dict(run_id=context['run_id'],bundle_id=self.hosts.bundle['bundle_id'],
            server_id=key[0],gpu_id=key[1],observation_sha256=instance['observation_sha256']),
            role='gpu',signal='SIGKILL',after_running_seconds=.01,deployment_sha256='d'*64)

    def perform(self, operation, context):
        self.events.append(operation)
        if operation == 'retire':
            return dict(identity=context['identity'],host_supervisors_gone=True)
        if operation == 'check':
            return dict(supported=not self.unsupported,
                        reason='sender fixture absent' if self.unsupported else None,
                        identity=context['identity'],negative_fixtures=[{'declared':'test double'}]
                        if context['case']=='prepare_rollback' else [],
                        fault_targets=[self.fault_plan(context)] if context['case']=='runtime_failure' else [])
        if operation == 'arm' and self.fail_arm:
            raise OSError('sender launch reply lost')
        if operation == 'health':
            rows=[]
            if context.get('require_processed_output'):
                for instance in self.hosts.bundle['instances']:
                    key=(instance['server_id'],instance['gpu_id']);host=self.hosts.hosts[key]
                    owner=dict(run_id=context['run_id'],bundle_id=context['bundle_id'],server_id=key[0],gpu_id=key[1],
                        observation_sha256=instance['observation_sha256'],generation=host['generation'])
                    identity=dict(owner=owner,role='gpu',pid=123,start_ticks=99,boot_id='boot',uid=os.getuid(),pgid=123,sid=123)
                    rows.append(dict(owner=owner,process_identity=identity,proof=dict(schema_version=1,pid=123,
                        config_id='a'*64,geometry_id='b'*64,generation=host['generation'],input_key=0x1200,
                        output_key=0x1300,output_bytes=64,published_blocks=1),
                        artifact=dict(path='/feature/'+key[0]+'-'+str(key[1])+'/gpu.first-output',sha256='e'*64)))
            return dict(identity=context['identity'],healthy=True,senders=[],processed_outputs=rows)
        if operation == 'inject':
            key = tuple(context['target'])
            self.hosts.set_state(key, 'FAILED', error='injected owned worker exit')
        if operation == 'collect':
            items=[]
            for key,host in self.hosts.hosts.items():
                if host['state']=='COMPLETED':
                    items.append(dict(server_id=key[0],gpu_id=key[1],
                                      sender_packets=10,receiver_packets=10,
                                      unpack_packets=9 if self.bad_counts else 10,
                                      input_bytes=128,output_bytes=64,unpack_output_bytes=128,expected_input_bytes=128,
                                      expected_output_bytes=64,expected_packets=10,published_blocks=1,expected_blocks=1,eod=True))
            launches=[dict(server_id=k[0],gpu_id=k[1],generation=h['generation'],
                                       prepare_count=1,start_count=1)
                                  for k,h in self.hosts.hosts.items() if h['generation']]
            result=dict(identity=context['identity'], instances=items,launches=launches,
                        artifacts=[dict(path='/feature/evidence/raw.json',sha256='a'*64)])
            if context['case']=='runtime_failure':
                plan=self.fault_plan(context);key=self.fault_target
                generation=self.hosts.hosts[key]['generation'];owner=dict(plan['binding'],generation=generation)
                process=dict(pid=102,start_ticks=123,boot_id='fixture-boot',uid=os.getuid(),pgid=102,sid=102)
                identity=dict(process,owner=owner,role='gpu')
                proof=dict(owner=owner,identity=identity,role='gpu',signal='SIGKILL')
                artifact=dict(path='/feature/evidence/fault.json',sha256='f'*64)
                row=next(r for r in launches if (r['server_id'],r['gpu_id'])==key)
                row.update(claim=dict(owner=owner,resources={},released=True,cleanup_evidence=dict(
                    owner=owner,resources={},processes_gone=True,descendants_gone=True,resources_gone=True)),
                    processes=[dict(owner=owner,role='gpu',state='EXITED',returncode=-9,process=process)])
                result.update(fault_targets=[plan],fault_records=[dict(server_id=key[0],gpu_id=key[1],
                    generation=generation,proof=proof,artifact=artifact)])
                result['artifacts'].append(artifact)
            return result
        if operation == 'cleanup':
            return dict(identity=context['identity'],processes_gone=not self.bad_cleanup,
                        resources_gone=True,descendants_gone=True,
                        host_supervisors_gone=True,sender_processes_gone=True,
                        artifacts=[dict(path='/feature/evidence/cleanup.json',sha256='b'*64)])
        return dict(identity=context['identity'],applied=True)


class RunnerTest(unittest.TestCase):
    def test_explicit_nt_suite_rejects_completed_counts_without_mode_proof(self):
        runner=self.runner();runner.suite['suite_id']='p3-four-instance-30g-a125-direct-nt-v1'
        owner=dict(server_id='node-a',gpu_id=0,state='COMPLETED',generation='one')
        row=dict(server_id='node-a',gpu_id=0,sender_packets=10,receiver_packets=10,unpack_packets=10,
            input_bytes=128,output_bytes=64,unpack_output_bytes=128,expected_input_bytes=128,
            expected_output_bytes=64,expected_packets=10,published_blocks=1,expected_blocks=1,eod=True)
        collection=dict(instances=[row],launches=[dict(server_id='node-a',gpu_id=0,generation='one',
            prepare_count=1,start_count=1)],artifacts=[dict(path='/feature/result',sha256='a'*64)])
        with self.assertRaisesRegex(ValueError,'evidence'):
            runner._verify_collection(collection,dict(instances=[owner]),'all_ready')

    def test_qths1_nt_suite_still_requires_complete_native_mode_proof(self):
        runner=self.runner();runner.suite['suite_id']='p3-qths1-two-instance-a125-direct-nt-60s-v1'
        owner=dict(server_id='qths1',gpu_id=0,state='COMPLETED',generation='one')
        row=dict(server_id='qths1',gpu_id=0,sender_packets=10,receiver_packets=10,unpack_packets=10,
            input_bytes=128,output_bytes=64,unpack_output_bytes=128,expected_input_bytes=128,
            expected_output_bytes=64,expected_packets=10,published_blocks=1,expected_blocks=1,eod=True)
        collection=dict(instances=[row],launches=[dict(server_id='qths1',gpu_id=0,generation='one',
            prepare_count=1,start_count=1)],artifacts=[dict(path='/feature/result',sha256='a'*64)])
        with self.assertRaisesRegex(ValueError,'NT runtime evidence missing'):
            runner._verify_collection(collection,dict(instances=[owner]),'all_ready')

    def test_nt_readiness_at_original_utc_is_a_scheduling_failure(self):
        from scripts.multiserver_acceptance import AcceptanceFailure
        runner=self.runner();runner.suite['suite_id']='p3-four-instance-30g-a125-direct-nt-v1'
        document=dict(observation=dict(utc_start='2026-09-12-00:00:00'))
        self.clock.utc=datetime.datetime(2026,9,11,23,59,59,999999,tzinfo=datetime.timezone.utc)
        self.assertTrue(callable(getattr(runner,'_schedule_gate',None)),'NT start deadline gate missing')
        runner._schedule_gate(document)
        self.clock.utc=datetime.datetime(2026,9,12,tzinfo=datetime.timezone.utc)
        with self.assertRaises(AcceptanceFailure) as error:runner._schedule_gate(document)
        self.assertEqual(error.exception.classification,'HARNESS_FAIL')
        self.assertEqual(self.hosts.calls,[])

    def test_nt_ready_reply_arriving_at_utc_cannot_pass_the_barrier(self):
        from scripts.multiserver_acceptance import AcceptanceFailure
        runner=self.runner();runner.suite['suite_id']='p3-four-instance-30g-a125-direct-nt-v1'
        runner._awaiting_ready=True
        runner._active_context=dict(observation=dict(utc_start='2026-09-12-00:00:00'))
        self.clock.utc=datetime.datetime(2026,9,11,23,59,59,tzinfo=datetime.timezone.utc)
        def late_reply():
            self.clock.utc=datetime.datetime(2026,9,12,tzinfo=datetime.timezone.utc)
            return dict(phase='READY')
        with patch.object(runner,'_reconcile',side_effect=late_reply),self.assertRaises(AcceptanceFailure) as error:
            runner._until(lambda status:status['phase']=='READY',1)
        self.assertEqual(error.exception.classification,'HARNESS_FAIL')

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory(prefix='ms-i1-inputs-')
        cls.root=Path(cls.tmp.name).resolve()
        global_path, profiles, inventory=write_example_inputs(cls.root/'inputs')
        cls.document=json.loads(global_path.read_text())
        cls.bundle=build_bundle(global_path,profiles,cls.root/'bundle',inventory_path=inventory)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def setUp(self):
        self.assertIsNotNone(AcceptanceRunner,'versioned acceptance runner missing')
        self.tmp_run=tempfile.TemporaryDirectory(prefix='ms-i1-results-')
        self.addCleanup(self.tmp_run.cleanup)
        self.output=Path(self.tmp_run.name).resolve()/'campaign'
        self.clock=FakeClock()
        self.hosts=FakeHosts(self.bundle)
        self.fixture=Fixture(self.hosts)
        self.sleeps=0

    def suite(self,case='finite_eod'):
        suite=dict(schema_version=1,suite_id='functional-fixture',
                    identity=dict(source_revision='2b746a4',source_manifest_sha256='c'*64,
                                  build_id='fixture-build'),
                    endpoints={'node-a':{},'node-b':{}},
                    ssh_path='/usr/bin/ssh',transport_timeout_seconds=1,
                    poll_interval_seconds=0.01,case_timeout_seconds=1,cleanup_timeout_seconds=1,
                    cases=[dict(name=case,repetitions=[dict(run_id='run-{}'.format(n),
                        bundle_path=str(self.root/'bundle'),global_path=str(self.root/'bundle/global-observation.json'))
                        for n in range(1,4)])])
        if case=='prepare_rollback':
            for item in suite['cases'][0]['repetitions']:
                item['prepare_failure']=dict(server_id='node-b',gpu_id=0,expected_error='BUNDLE_MANIFEST')
        return suite

    def sleep(self,seconds):
        self.sleeps+=1
        self.clock.tick+=int(seconds*1e9)
        for key,host in self.hosts.hosts.items():
            if host['state']=='RUNNING':
                self.hosts.set_state(key,'COMPLETED',cleanup='CONFIRMED',evidence=dict(
                    target_data_complete=True,output_published=True,eod_complete=True))

    def runner(self,suite=None,**extra):
        return AcceptanceRunner(suite or self.suite(),self.output,host_adapter=self.hosts,
            fixture=self.fixture,utc_now=self.clock.utc_now,monotonic_ns=self.clock.monotonic_ns,
            sleep=self.sleep,**extra)

    def test_three_independent_lifecycles_save_counts_and_cleanup(self):
        report=self.runner().run()
        self.assertEqual([r['TEST_RESULT'] for r in report['runs']],['PASS']*3)
        self.assertEqual([r['CLEANUP_RESULT'] for r in report['runs']],['PASS']*3)
        self.assertEqual(report['TEST_RESULT'],'INCOMPLETE')  # subset is diagnostic
        self.assertEqual(len([c for _,c in self.hosts.calls if c['operation']=='prepare']),6)
        for result in report['runs']:
            saved=json.loads((self.output/result['evidence_path']).read_text())
            self.assertEqual(saved['run_id'],result['run_id'])
            self.assertIsNone(saved['first_failure'])
            self.assertEqual(len(saved['collection']['instances']),2)

    def test_prepare_rejection_without_exact_reason_and_allocation_evidence_cannot_pass(self):
        self.hosts.reject.add((('node-b',0),'prepare'))
        report=self.runner(self.suite('prepare_rollback')).run()
        self.assertTrue(all(r['TEST_RESULT']!='PASS' for r in report['runs']))
        self.assertFalse(any(c['operation']=='start' for _,c in self.hosts.calls))
        self.assertTrue(any(c['operation']=='stop' for _,c in self.hosts.calls))

    def test_prepare_failure_target_cannot_be_first_or_foreign(self):
        for index,target in enumerate([('node-a',0),('foreign',1)]):
            self.output=self.output.parent/('invalid-target-'+str(index))
            suite=self.suite('prepare_rollback')
            for item in suite['cases'][0]['repetitions']:
                item['prepare_failure'].update(server_id=target[0],gpu_id=target[1])
            with self.subTest(target=target),self.assertRaises(ValueError):self.runner(suite).run()
        self.assertEqual(self.hosts.calls,[])

    def test_both_initial_prepare_rejections_with_no_stop_never_pass(self):
        self.hosts.reject.update({(('node-a',0),'prepare'),(('node-b',0),'prepare')})
        report=self.runner(self.suite('prepare_rollback')).run()
        self.assertTrue(all(r['TEST_RESULT']!='PASS' for r in report['runs']))
        self.assertFalse(any(c['operation']=='stop' for _,c in self.hosts.calls))

    def test_manual_stop_targets_whole_observation_and_retains_interruption(self):
        for case,mode in [('manual_graceful','graceful'),('manual_force','force')]:
            with self.subTest(case=case):
                self.hosts=FakeHosts(self.bundle)
                self.fixture=Fixture(self.hosts)
                self.output=self.output.parent/case
                report=self.runner(self.suite(case)).run()
                self.assertEqual([r['TEST_RESULT'] for r in report['runs']],['PASS']*3)
                self.assertEqual(report['runs'][0]['final_status']['result'],'INTERRUPTED')
                stops=[c for _,c in self.hosts.calls if c['operation']=='stop']
                self.assertTrue(any(c['mode']==mode for c in stops))

    def test_cleanup_failure_never_rewrites_functional_pass(self):
        self.fixture.bad_cleanup=True
        report=self.runner().run()
        self.assertEqual(report['runs'][0]['TEST_RESULT'],'PASS')
        self.assertEqual(report['runs'][0]['CLEANUP_RESULT'],'FAIL')
        self.assertEqual(report['TEST_RESULT'],'HARNESS_FAIL')
        self.assertEqual(len(report['runs']),1)  # no new dataflow while residue uncertain

    def test_count_mismatch_is_failed_even_with_completed_host_booleans(self):
        self.fixture.bad_counts=True
        report=self.runner().run()
        self.assertEqual(report['runs'][0]['TEST_RESULT'],'FAIL')
        self.assertEqual(report['runs'][0]['FAILURE_CLASSIFICATION'],'PRODUCT_FAIL')
        self.assertIn('count',report['runs'][0]['first_failure']['detail'])
        self.assertEqual(report['runs'][0]['CLEANUP_RESULT'],'PASS')

    def test_gpu_byte_mismatch_cannot_pass_with_host_completion_flags(self):
        original=self.fixture.perform
        def mismatch(operation,context):
            result=original(operation,context)
            if operation=='collect':result['instances'][0]['output_bytes']=63
            return result
        self.fixture.perform=mismatch
        report=self.runner().run()
        self.assertEqual(report['runs'][0]['TEST_RESULT'],'FAIL')

    def test_missing_fixture_capability_is_unsupported_and_dispatches_nothing(self):
        self.fixture.unsupported=True
        report=self.runner().run()
        self.assertEqual([r['TEST_RESULT'] for r in report['runs']],['UNSUPPORTED']*3)
        self.assertEqual(self.hosts.calls,[])
        self.assertEqual(report['TEST_RESULT'],'INCOMPLETE')

    def test_sender_uncertainty_records_first_failure_and_cleans_owned_pipelines(self):
        self.fixture.fail_arm=True
        report=self.runner().run()
        result=report['runs'][0]
        self.assertEqual(result['TEST_RESULT'],'HARNESS_FAIL')
        self.assertEqual(result['FAILURE_CLASSIFICATION'],'HARNESS_FAIL')
        self.assertEqual(result['first_failure']['detail'],'sender launch reply lost')
        self.assertEqual(result['CLEANUP_RESULT'],'PASS')
        self.assertFalse(any(c['operation']=='start' for _,c in self.hosts.calls))
        self.assertIn('cleanup',self.fixture.events)

    def test_missed_immutable_utc_is_environment_blocked_not_product_failure(self):
        self.clock.utc=datetime.datetime(2026,9,12,0,1,tzinfo=datetime.timezone.utc)
        report=self.runner().run()
        self.assertEqual(report['runs'][0]['TEST_RESULT'],'ENV_BLOCKED')
        self.assertEqual(report['TEST_RESULT'],'ENV_BLOCKED')
        self.assertEqual(report['FAILURE_COUNTS']['ENV_BLOCKED'],1)
        self.assertFalse(any(c['operation']=='start' for _,c in self.hosts.calls))

    def test_fixture_identity_error_is_harness_failure(self):
        original=self.fixture.perform
        def wrong(operation,context):
            result=original(operation,context)
            if operation=='check':result['identity']={'source':'foreign'}
            return result
        self.fixture.perform=wrong
        report=self.runner().run()
        self.assertEqual(report['runs'][0]['TEST_RESULT'],'HARNESS_FAIL')
        self.assertEqual(report['TEST_RESULT'],'HARNESS_FAIL')
        self.assertEqual(self.hosts.calls,[])

    def test_missing_sender_health_observation_is_harness_not_input_failure(self):
        original=self.fixture.perform
        def missing(operation,context):
            if operation=='health':return dict(identity=context['identity'],healthy=False,senders=[])
            return original(operation,context)
        self.fixture.perform=missing
        report=self.runner().run()
        self.assertEqual(report['runs'][0]['TEST_RESULT'],'HARNESS_FAIL')

    def test_cleanup_error_does_not_reclassify_first_product_failure(self):
        self.fixture.bad_counts=True;self.fixture.bad_cleanup=True
        report=self.runner().run();case=report['runs'][0]
        self.assertEqual(case['first_failure']['classification'],'PRODUCT_FAIL')
        self.assertEqual(case['FAILURE_CLASSIFICATION'],'PRODUCT_FAIL')
        self.assertEqual(report['FAILURE_COUNTS']['PRODUCT_FAIL'],1)
        self.assertEqual(report['FAILURE_COUNTS']['HARNESS_FAIL'],1)

    def test_real_peer_sender_health_failure_stops_whole_transfer_before_collection(self):
        from scripts.multiserver_acceptance import PeerFixture
        from multiserver_pipeline_runtime_test import FakeSupervisor
        import importlib.util
        path=Path(__file__).parent/'fixtures/multiserver_acceptance_peer.py'
        spec=importlib.util.spec_from_file_location('health_peer',str(path))
        peer=importlib.util.module_from_spec(spec);spec.loader.exec_module(peer)
        root=self.output.parent/'sender';root.mkdir(mode=0o700)
        binary=root/'fpga_sender_sim';binary.write_text('#!/usr/bin/python3\n');binary.chmod(0o700)
        config=dict(schema_version=1,role='sender',server_id='sender',root=str(root/'state'),
            identity=self.suite()['identity'],lifetime_seconds=10,
            binary=dict(path=str(binary),sha256=peer.sha(binary),leaf=True),jobs=[])
        Path(config['root']).mkdir(mode=0o700)
        utc=datetime.datetime.strptime(self.document['observation']['utc_start'],'%Y-%m-%d-%H:%M:%S')
        epoch=datetime.datetime(utc.year,7,1)
        for repetition in range(1,4):
            for index,instance in enumerate(self.bundle['instances']):
                assignment=instance['assignment'];match=instance['deployment']['flow']['match']
                source=dict(schema_version=3,source=dict(ip='127.0.0.1',port=41000+index),
                    destination=dict(ip=match['destination_ip'],port=match['destination_port'],path_mtu=9000),
                    station=dict(station_ids=self.document['observation']['station_ids']),
                    packet=dict(first_channel_id=assignment['first_channel_id'],nchan=assignment['nchan'],
                        npol=1,nsamp_per_packet=512,component_bits=8,sample_interval_ps='1000000'),
                    time=dict(reference_epoch=53,start_seconds=int((utc-epoch).total_seconds()),
                        group_count=2048,mode='PACED',start_utc=self.document['observation']['utc_start']),
                    transmit=dict(target_gbps=1,batch_packets=16,payload_mode='REPEAT_TEMPLATE'),
                    faults=dict(drop_groups=[],duplicate_groups=[],invalid_header_groups=[]))
                cfg=root/('config-{}-{}.json'.format(repetition,index));cfg.write_text(json.dumps(source))
                config['jobs'].append(dict(run_id='run-'+str(repetition),bundle_id=self.bundle['bundle_id'],
                    server_id=instance['server_id'],gpu_id=instance['gpu_id'],observation_sha256=instance['observation_sha256'],
                    config_path=str(cfg),config_sha256=peer.sha(cfg)))
        sessions={};observed=[];collected=[]
        hosts=self.hosts
        class LocalPeerAdapter:
            def send(inner,key,command):
                context=command['context'];operation=command['operation'];run=context['run_id']
                if key[0]=='receiver':
                    if operation=='check':
                        reply=dict(supported=True,coverage=[],receiver_instances=[list(k) for k in hosts.hosts])
                    elif operation=='health':reply=dict(senders=[])
                    elif operation in ('cleanup','retire'):
                        reply=dict(processes_gone=True,resources_gone=True,descendants_gone=True,
                            host_supervisors_gone=True,sender_processes_gone=True,artifacts=[])
                    else:reply=dict(applied=True)
                    role='receiver'
                else:
                    role='sender'
                    if operation=='arm':
                        # Substitute only the Linux process-launch boundary.
                        supervisor=FakeSupervisor();session=peer.SenderSession(config,context,supervisor);session.arm()
                        supervisor.reports[(session.reports[0]['identity']['owner']['generation'],'sender-0')].update(
                            state='EXITED',returncode=7)
                        sessions[run]=session
                        private=peer.PrivateRoot(peer.sender_root(config,context))
                        try:private.write('status.json',dict(phase='RUNNING',**session.collect()))
                        finally:private.close()
                        reply=dict(applied=True)
                    elif operation=='cleanup':
                        session=sessions[run];cleanup=session.cleanup()
                        private=peer.PrivateRoot(peer.sender_root(config,context))
                        try:private.write('status.json',dict(phase='EXITED',cleanup=cleanup,**session.collect()))
                        finally:private.close()
                        reply=peer.sender_exchange(config,context,operation,'/unused/private-config')
                    elif operation=='collect':
                        collected.append(run);reply=peer.sender_exchange(config,context,operation,'/unused/private-config')
                    else:
                        reply=peer.sender_exchange(config,context,operation,'/unused/private-config')
                        if operation=='health':observed.append(reply)
                return dict(reply,identity=context['identity'],run_id=run,role=role)
        fixture=PeerFixture.__new__(PeerFixture);fixture.peers=['sender','receiver'];fixture.adapter=LocalPeerAdapter()
        runner=self.runner();runner.fixture=fixture
        report=runner.run()
        self.assertEqual(report['runs'][0]['TEST_RESULT'],'INPUT_FAIL')
        self.assertEqual(report['TEST_RESULT'],'INPUT_FAIL')
        self.assertTrue(observed)
        self.assertEqual([s['state'] for s in observed[0]['senders']],['EXITED','RUNNING'])
        self.assertEqual(collected,[])
        stopped={key for key,cmd in self.hosts.calls if cmd['operation']=='stop'}
        self.assertEqual(stopped,{('node-a',0),('node-b',0)})
        self.assertTrue(all(s['state']=='EXITED' for s in sessions['run-1'].collect()['senders']))

    def test_repeat_run_does_not_dispatch_or_rewrite_original_evidence(self):
        first=self.runner().run()
        before=(self.output/first['runs'][0]['evidence_path']).read_bytes()
        calls=len(self.hosts.calls)
        second=self.runner(resume=True).run()
        self.assertEqual(second['runs'],first['runs'])
        self.assertEqual(len(self.hosts.calls),calls)
        self.assertEqual((self.output/first['runs'][0]['evidence_path']).read_bytes(),before)

    def test_resume_after_lost_sender_reply_queries_and_cleans_without_replay(self):
        original=self.fixture.perform
        def crash(operation,context):
            if operation=='arm':
                raise SystemExit('controller process crash')
            return original(operation,context)
        self.fixture.perform=crash
        with self.assertRaises(SystemExit):
            self.runner().run()
        before=len([c for _,c in self.hosts.calls if c['operation'] in ('prepare','start')])
        self.fixture.perform=original
        report=self.runner(resume=True).run()
        self.assertEqual(report['runs'][0]['TEST_RESULT'],'INCOMPLETE')
        self.assertEqual(report['runs'][0]['CLEANUP_RESULT'],'PASS')
        self.assertEqual(len([c for _,c in self.hosts.calls if c['operation'] in ('prepare','start')]),before)
        self.assertEqual(self.fixture.events.count('arm'),0)

    def test_single_and_samehost_channel_splits_execute_three_clean_repetitions(self):
        from multiserver_deployment_test import use_second_gpu_on_node_a
        from multiserver_fixture import write_weight_fixture
        for name in ('single','samehost_equal','samehost_extra'):
            with self.subTest(case=name):
                parent=Path(self.tmp_run.name).resolve()/name
                global_path,deployments_path,inventory=write_example_inputs(parent/'inputs')
                document=json.loads(global_path.read_text());deployments=json.loads(deployments_path.read_text())
                if name=='single':
                    document['assignments']=document['assignments'][:1]
                    document['assignments'][0]['nchan']=7
                else:
                    use_second_gpu_on_node_a(deployments,document)
                    if name=='samehost_equal':
                        document['channels']['nchan']=8;document['assignments'][1]['nchan']=4
                        write_weight_fixture(global_path.parent/'weights/global-f7-p1-a4-b2.npy',(8,1,4,2,2),'|i1')
                global_path.write_text(json.dumps(document));deployments_path.write_text(json.dumps(deployments))
                bundle=build_bundle(global_path,deployments_path,parent/'bundle',inventory_path=inventory)
                self.hosts=FakeHosts(bundle);self.fixture=Fixture(self.hosts)
                suite=self.suite(name)
                for item in suite['cases'][0]['repetitions']:
                    item.update(bundle_path=str(parent/'bundle'),global_path=str(parent/'bundle/global-observation.json'))
                self.output=parent/'results'
                with patch('multiserver_controller_test.KEYS',list(self.hosts.hosts)):
                    result=self.runner(suite).run()
                self.assertEqual([r['TEST_RESULT'] for r in result['runs']],['PASS']*3)

    def test_peer_cleanup_attempts_other_owners_after_one_transport_failure(self):
        from scripts.multiserver_acceptance import PeerFixture
        class Adapter:
            def __init__(self):self.owned={'a','b'}
            def send(self,key,command):
                if key[0]=='a':raise OSError('unreachable first peer')
                self.owned.remove('b')
                return dict(identity=command['context']['identity'],run_id='run',role='sender',
                    processes_gone=True,resources_gone=True,descendants_gone=True,
                    host_supervisors_gone=True,sender_processes_gone=True)
        fixture=PeerFixture.__new__(PeerFixture);fixture.peers=['a','b'];fixture.adapter=Adapter()
        result=fixture.perform('cleanup',dict(identity={'source':'fixed'},run_id='run'))
        self.assertFalse(result['sender_processes_gone'])
        self.assertEqual(fixture.adapter.owned,{'a'})
        self.assertEqual(result['failures'][0]['peer'],'a')

    def test_all_ready_barrier_precedes_first_start_in_each_repetition(self):
        report=self.runner(self.suite('all_ready')).run()
        self.assertEqual([r['TEST_RESULT'] for r in report['runs']],['PASS']*3)
        self.assertEqual(self.hosts.before_start_states[::2],[['READY','READY']]*3)

    def test_disconnect_reopens_controller_without_duplicate_prepare_or_start(self):
        report=self.runner(self.suite('disconnect_reconnect')).run()
        self.assertEqual([r['TEST_RESULT'] for r in report['runs']],['PASS']*3)
        self.assertEqual(len([c for _,c in self.hosts.calls if c['operation']=='prepare']),6)
        self.assertEqual(len([c for _,c in self.hosts.calls if c['operation']=='start']),6)

    def test_runtime_failure_leaves_healthy_peer_running_then_completed(self):
        report=self.runner(self.suite('runtime_failure')).run()
        self.assertEqual([r['TEST_RESULT'] for r in report['runs']],['PASS']*3)
        self.assertEqual(report['runs'][0]['final_status']['result'],'PARTIAL_FAILED')
        stops=[key for key,c in self.hosts.calls if c['operation']=='stop']
        self.assertTrue(stops)
        self.assertEqual(set(stops),{('node-a',0)})

    def test_runtime_failure_of_wrong_instance_cannot_pass(self):
        original=self.fixture.perform
        def wrong(operation,context):
            if operation=='inject':
                self.hosts.set_state(('node-b',0),'FAILED',error='unrelated GPU failure')
                return dict(identity=context['identity'],applied=True)
            return original(operation,context)
        self.fixture.perform=wrong
        report=self.runner(self.suite('runtime_failure')).run()
        self.assertTrue(all(r['TEST_RESULT']!='PASS' for r in report['runs']))
        self.assertGreater(sum(report['FAILURE_COUNTS'].values()),0)

    def test_runtime_failure_uses_preinstalled_target_instead_of_first_instance(self):
        self.fixture.fault_target=('node-b',0)
        report=self.runner(self.suite('runtime_failure')).run()
        self.assertEqual([r['TEST_RESULT'] for r in report['runs']],['PASS']*3)
        self.assertEqual(report['runs'][0]['final_status']['failed_instances'],[dict(server_id='node-b',gpu_id=0)])

    def test_runtime_failure_missing_or_mismatched_fixed_proof_cannot_pass(self):
        variants=('missing','owner','generation','role','signal','pid','start','boot','ledger-exit','ledger-owner','duplicate-gpu','plan')
        for variant in variants:
            self.output=self.output.parent/('fault-proof-'+variant)
            self.hosts=FakeHosts(self.bundle);self.fixture=Fixture(self.hosts)
            original=self.fixture.perform
            def tampered(operation,context):
                result=original(operation,context)
                if operation!='collect':return result
                if variant=='missing':result['fault_records']=[];return result
                record=result['fault_records'][0];proof=record['proof']
                if variant=='owner':proof['owner']=dict(proof['owner'],run_id='foreign')
                elif variant=='generation':record['generation']='foreign'
                elif variant=='role':proof['role']='receiver'
                elif variant=='signal':proof['signal']='SIGTERM'
                elif variant=='pid':proof['identity']=dict(proof['identity'],pid=999)
                elif variant=='start':proof['identity']=dict(proof['identity'],start_ticks=999)
                elif variant=='boot':proof['identity']=dict(proof['identity'],boot_id='foreign')
                elif variant=='plan':result['fault_targets'][0]['binding']['server_id']='node-b'
                else:
                    row=next(r for r in result['launches'] if r['server_id']=='node-a')
                    if variant=='ledger-exit':row['processes'][0]['returncode']=7
                    elif variant=='ledger-owner':row['processes'][0]['owner']=dict(row['processes'][0]['owner'],generation='foreign')
                    else:row['processes'].append(copy.deepcopy(row['processes'][0]))
                return result
            self.fixture.perform=tampered
            with self.subTest(variant=variant):
                report=self.runner(self.suite('runtime_failure')).run()
                self.assertTrue(all(r['TEST_RESULT']!='PASS' for r in report['runs']))

    def test_runtime_failure_requires_one_valid_preinstalled_binding_before_dispatch(self):
        for variant in ('missing','duplicate','foreign','boolean-gpu'):
            self.output=self.output.parent/('fault-plan-'+variant)
            self.hosts=FakeHosts(self.bundle);self.fixture=Fixture(self.hosts)
            original=self.fixture.perform
            def invalid(operation,context):
                result=original(operation,context)
                if operation=='check':
                    if variant=='missing':result['fault_targets']=[]
                    elif variant=='duplicate':result['fault_targets']*=2
                    elif variant=='foreign':result['fault_targets'][0]['binding']['server_id']='foreign'
                    else:result['fault_targets'][0]['binding']['gpu_id']=False
                return result
            self.fixture.perform=invalid
            with self.subTest(variant=variant):
                report=self.runner(self.suite('runtime_failure')).run()
                self.assertEqual([r['TEST_RESULT'] for r in report['runs']],['HARNESS_FAIL'])
                self.assertEqual(self.hosts.calls,[])

    def test_failure_before_cleanup_crash_survives_resume(self):
        self.fixture.fail_arm=True
        original=self.fixture.perform
        def crash(operation,context):
            if operation=='cleanup':raise SystemExit('crash during cleanup')
            return original(operation,context)
        self.fixture.perform=crash
        with self.assertRaises(SystemExit):self.runner().run()
        self.fixture.perform=original
        report=self.runner(resume=True).run()
        self.assertEqual(report['runs'][0]['first_failure']['detail'],'sender launch reply lost')
        self.assertEqual(report['runs'][0]['TEST_RESULT'],'HARNESS_FAIL')

    def test_changed_campaign_is_rejected_before_dispatch(self):
        self.runner().run()
        changed=self.suite();changed['identity']['build_id']='different'
        calls=len(self.hosts.calls)
        with self.assertRaises(ValueError):
            self.runner(changed,resume=True).run()
        self.assertEqual(len(self.hosts.calls),calls)

    def test_failure_stops_later_repetitions_but_not_the_next_case(self):
        suite=self.suite('all_ready')
        next_case=self.suite('finite_eod')['cases'][0]
        for item in next_case['repetitions']:item['run_id']='next-'+item['run_id']
        suite['cases'].append(next_case)
        original=self.fixture.perform
        def first_case_failure(operation,context):
            result=original(operation,context)
            if operation=='collect' and context['case']=='all_ready':
                result['instances'][0]['output_bytes']=1
            return result
        self.fixture.perform=first_case_failure
        report=self.runner(suite).run()
        self.assertEqual([r['run_id'] for r in report['runs']],
                         ['run-1','next-run-1','next-run-2','next-run-3'])
        self.assertEqual(report['runs'][0]['CLEANUP_RESULT'],'PASS')
        calls=len(self.hosts.calls)
        resumed=self.runner(suite,resume=True).run()
        self.assertEqual(resumed['runs'],report['runs'])
        self.assertEqual(len(self.hosts.calls),calls)

    def test_cleanup_failure_stops_the_entire_multicase_campaign(self):
        suite=self.suite('all_ready');case=self.suite('finite_eod')['cases'][0]
        for item in case['repetitions']:item['run_id']='next-'+item['run_id']
        suite['cases'].append(case);self.fixture.bad_cleanup=True
        report=self.runner(suite).run()
        self.assertEqual([r['run_id'] for r in report['runs']],['run-1'])
        self.assertEqual(report['runs'][0]['TEST_RESULT'],'PASS')
        self.assertEqual(report['CLEANUP_RESULT'],'FAIL')

    def test_cached_result_must_bind_suite_case_run_and_all_immutable_inputs(self):
        self.runner().run()
        result_path=self.output/'run-2/result.json'
        original=result_path.read_bytes()
        inputs_path=self.output/'run-2/inputs.json'
        original_inputs=inputs_path.read_bytes()
        calls=len(self.hosts.calls);effects=len(self.fixture.events)
        for mutation in ('run','case','suite','identity','inputs','copied','missing-binding'):
            result=json.loads(original)
            inputs=json.loads(original_inputs)
            if mutation=='run':result['run_id']='foreign-run'
            elif mutation=='case':result['case']='manual_force'
            elif mutation=='suite':result.setdefault('binding',{})['suite_id']='foreign-suite'
            elif mutation=='identity':result.setdefault('binding',{})['identity']={'build_id':'foreign'}
            elif mutation=='inputs':inputs['input_identities']['bundle_manifest_sha256']='e'*64
            elif mutation=='copied':result=json.loads((self.output/'run-1/result.json').read_bytes())
            else:result.pop('binding',None)
            result_path.write_text(json.dumps(result));inputs_path.write_text(json.dumps(inputs))
            with self.subTest(mutation=mutation),self.assertRaisesRegex(ValueError,'binding'):
                self.runner(resume=True).run()
            self.assertEqual(len(self.hosts.calls),calls)
            self.assertEqual(len(self.fixture.events),effects)
            result_path.write_bytes(original);inputs_path.write_bytes(original_inputs)

    def test_lost_completed_run_directory_is_not_replayed_on_resume(self):
        import shutil
        self.runner().run()
        calls=len(self.hosts.calls);effects=len(self.fixture.events)
        shutil.rmtree(self.output/'run-2')
        with self.assertRaisesRegex(ValueError,'missing.*evidence'):
            self.runner(resume=True).run()
        self.assertEqual(len(self.hosts.calls),calls)
        self.assertEqual(len(self.fixture.events),effects)

    def test_v2_campaign_cannot_self_declare_a_smaller_required_case_set(self):
        suite=self.suite('all_ready')
        suite.update(schema_version=2,campaign_id='p3-four-instance-functional-v1',
                     required_cases=['all_ready','prepare_rollback','manual_graceful',
                                     'manual_force','runtime_failure','disconnect_reconnect'])
        # A fixed declaration alone does not make missing cases acceptable.
        with self.assertRaisesRegex(ValueError,'required cases'):load_suite(suite)
        suite['required_cases']=['all_ready']
        with self.assertRaisesRegex(ValueError,'required cases'):load_suite(suite)

    def test_invalid_suite_is_rejected_before_any_dispatch(self):
        mutations=[lambda s:s['cases'][0]['repetitions'].pop(),
                   lambda s:s['cases'][0]['repetitions'][1].update(run_id='run-1'),
                   lambda s:s.update(case_timeout_seconds=float('inf')),
                   lambda s:s['cases'][0].update(name='shell'),
                   lambda s:s['cases'][0]['repetitions'][0].update(bundle_path='../relative')]
        for mutate in mutations:
            suite=self.suite();mutate(suite)
            with self.subTest(suite=suite),self.assertRaises(ValueError):
                self.runner(suite).run()
        self.assertEqual(self.hosts.calls,[])

    def test_no_fixture_is_explicitly_unsupported(self):
        runner=self.runner();runner.fixture=None
        report=runner.run()
        self.assertEqual(report['runs'][0]['TEST_RESULT'],'UNSUPPORTED')
        self.assertEqual(self.hosts.calls,[])


class NTEvidenceTest(unittest.TestCase):
    def packet_loss(self):
        self.row['station_accepted_packets'][0]-=1
        self.row['receiver_packets']-=1;self.row['unpack_packets']-=1
        final=self.launch['runtime_evidence']['unpack_result']
        final['station_accepted_packets']=list(self.row['station_accepted_packets'])
        final['storage'].update(accepted_packets=4096124,payload_copy_bytes=16777723904,
            expected_station_packets=4096125,missing_station_packets=1,received_records=4096124,
            duplicate_packets=0,late_packets=0)
        final['payload_copy']['nt_bytes']=16777723904
        self.row['sender_stats']=[dict(schema_version=3,server_id='node-a',gpu_id=0,
            identity=dict(owner=dict(self.owner,generation='sender-generation'),pid=201,pgid=201,sid=201,
                start_ticks=100,uid=1000,boot_id='boot',role='sender-0'),state='EXITED',returncode=0,groups=32769,
            station_ids=list(self.row['station_ids']),expected_packets=4096125,
            expected_payload_bytes=16908804000,stats=dict(sent_packets=4096125,
                scheduled_packets=4096125,payload_bytes=16908804000,failed_packets=0,
                station_ids=list(self.row['station_ids']),station_counts=[dict(station_id=s,
                    sent_packets=32769,scheduled_packets=32769) for s in self.row['station_ids']]))]

    def test_packet_loss_is_deferred_until_all_native_evidence_passes(self):
        from scripts.multiserver_acceptance import PacketLossFailure
        self.packet_loss()
        with self.assertRaises(PacketLossFailure):
            self.runner._verify_collection(self.collection(),self.status,'all_ready',allow_packet_loss=True)
        for mutation in ('bytes','eod','worker','artifact','sender','range','extra','boolean','missing-counter'):
            collection=copy.deepcopy(self.collection());row=collection['instances'][0]
            proof=collection['launches'][0]['runtime_evidence']
            if mutation=='bytes':proof['gpu_result']['output_bytes']-=1
            elif mutation=='eod':proof['unpack_result']['eod']=False
            elif mutation=='worker':proof['processes'][1]['returncode']=1
            elif mutation=='artifact':collection['artifacts'].clear()
            elif mutation=='sender':row['sender_stats'][0]['stats']['sent_packets']-=1
            elif mutation=='range':row['source_sample_range']['end_exclusive']-=512
            elif mutation=='extra':row['station_accepted_packets'][1]+=1
            elif mutation=='boolean':row['station_accepted_packets'][0]=True
            else:del proof['unpack_result']['storage']['missing_station_packets']
            with self.subTest(mutation=mutation),self.assertRaises(ValueError) as caught:
                self.runner._verify_collection(collection,self.status,'all_ready',allow_packet_loss=True)
            self.assertNotIsInstance(caught.exception,PacketLossFailure)

    def test_packet_loss_continuation_requires_clean_normal_lifecycle_and_cleanup(self):
        self.packet_loss();self.runner.continue_packet_loss=True
        self.status.update(phase='FINISHED',result='PASS',unknown_instances=[])
        self.instance.update(possibly_owned=False,cleanup='CONFIRMED')
        failure=dict(type='PacketLossFailure',classification='PRODUCT_FAIL',stage='functional')
        result=dict(case='all_ready',TEST_RESULT='FAIL',CLEANUP_RESULT='PASS',first_failure=failure,
            failures=[failure],collection=self.collection(),final_status=self.status,
            cleanup_evidence={k:True for k in ('processes_gone','descendants_gone','resources_gone','sender_processes_gone')})
        self.assertTrue(self.runner._can_continue_packet_loss(result))
        for mutation in ('cleanup','flag','phase','instance','other-failure','unknown','native'):
            bad=copy.deepcopy(result)
            if mutation=='cleanup':bad['CLEANUP_RESULT']='FAIL'
            elif mutation=='flag':bad['cleanup_evidence']['resources_gone']=False
            elif mutation=='phase':bad['final_status']['result']='FAILED'
            elif mutation=='instance':bad['final_status']['instances'][0]['state']='FAILED'
            elif mutation=='other-failure':bad['failures'].append(dict(classification='HARNESS_FAIL'))
            elif mutation=='unknown':bad['final_status']['unknown_instances']=['node-a']
            else:bad['collection']['launches'][0]['runtime_evidence']['final_complete']=False
            with self.subTest(mutation=mutation):self.assertFalse(self.runner._can_continue_packet_loss(bad))

    def setUp(self):
        from scripts.multiserver_acceptance import P3_NT_SUITE
        self.runner=AcceptanceRunner.__new__(AcceptanceRunner)
        self.runner.normal_only=False
        self.runner.suite=dict(suite_id=P3_NT_SUITE,schema_version=2,identity=dict(build_id='test'))
        self.owner=dict(run_id='run',bundle_id='b'*64,server_id='node-a',gpu_id=0,
            observation_sha256='c'*64,generation='one')
        self.instance=dict(self.owner,state='COMPLETED')
        profile=dict(rings=dict(raw_key='0x3100',compute_key='0x3200',output_key='0x3300'),
            ring_counts=dict(raw=8,compute=48,output=48),
            execution=dict(cuda_mode='STAGED_PIPELINE',cuda_slots=2),
            reservation=dict(host_ram_bytes=1073741824,gpu_vram_bytes=2147483648))
        document=dict(observation=dict(station_ids=list(range(1000,1125)),duration_seconds='16.777728',
            sample_interval_ps=1000000,utc_start='2030-01-01-00:02:00'),
            wire=dict(samples_per_packet=512),time_grid=dict(samples_per_block=16384))
        self.runner.inputs={'run':dict(bundle=dict(instances=[dict(server_id='node-a',gpu_id=0,deployment=profile)]),
            global_document=document,input_identities=dict(frozen='input'))}
        rings=dict(raw=dict(key='0x3100',blocks=8,block_bytes=16512000,header_bytes=4096),
            compute=dict(key='0x3200',blocks=48,block_bytes=16384000,header_bytes=4096),
            output=dict(key='0x3300',blocks=48,block_bytes=4096,header_bytes=4096))
        ids=dict(config_id='a'*64,geometry_id='d'*64)
        counters=dict(requested_mode='non-temporal',effective_mode='non-temporal',nt_bytes=0,cached_bytes=0,store_fence_count=0)
        ready=dict(ids,schema_version=1,pid=101,input_key=0x3100,output_key=0x3200,
            payload_storage='direct-compute-ring',payload_copy=counters,
            storage=dict(payload_storage='direct-compute-ring',private_payload_bytes=0))
        final=copy.deepcopy(ready)
        final.update(ok=True,expected_groups=32769,station_ids=list(range(1000,1125)),
            station_accepted_packets=[32769]*125,station_highest_ordinals=[32768]*125,
            emitted_bytes=16777728000,input_eod=True,eod=True)
        final['payload_copy'].update(nt_bytes=16777728000,store_fence_count=2049)
        final['storage'].update(payload_copy_bytes=16777728000,accepted_packets=4096125,
            direct_ownership_uncertain=False,fail_stop_owner_cleanup_required=False,
            direct_active_reservations=0,direct_adapter_active_reservations=0,
            direct_reserved_blocks=1025,direct_published_blocks=1025,emitted_blocks=1025,emitted_bytes=16777728000)
        gpu=dict(ids,schema_version=1,pid=102,input_key=0x3200,output_key=0x3300,
            ok=True,input_bytes=16777728000,output_bytes=4194432,published_blocks=1025,input_eod=True,output_eod=True)
        report=dict(ids,derived=dict(raw_record_bytes=4128),gpu_pipeline_budget=dict(
            execution_mode='STAGED_PIPELINE',inflight_blocks=2,
            device_memory=dict(planned_device_bytes=1048576,recommended_free_device_bytes=1310720),
            pinned_host_memory=dict(planned_pinned_host_bytes=8192)))
        budget=dict(host_ring_bytes=918826720,pinned_output_bytes=8192,registered_ring_bytes=786432000,
            planned_device_bytes=1048576,recommended_free_device_bytes=1310720,host_runtime_headroom_bytes=154906912)
        self.artifacts={name:dict(path='/task/run/'+name,sha256='f'*64) for name in
            ('unpack.ready','unpack.argv','gpu.argv','unpack.result','gpu.result','gpu.metrics','compiled/validation_report.json',
             'compiled/ring_plan.json','memory-budget.json','live-memory.json')}
        processes=[dict(owner=self.owner,role=role,process=dict(pid=pid),argv=argv,state='EXITED',returncode=0) for role,pid,argv in
            (('unpack',101,['/bin/unpack','--payload-storage','direct-compute-ring','--copy-mode','non-temporal']),
             ('gpu',102,['/bin/gpu']))]
        proof=dict(owner=self.owner,processes=processes,ids=ids,rings=rings,
            ipc=dict(max_readers=8,header_buffers=8,exclusive_create=True),validation_report=report,
            memory_budget=budget,unpack_ready=ready,unpack_result=final,gpu_result=gpu,
            gpu_metrics=dict(input_ring_cuda_registered=True,registered_ring_blocks=48,
                registered_ring_bytes=786432000,input_ring_registration_ns=100,
                input_bytes=16777728000,output_bytes=4194432,published_blocks=1025,
                execution_mode='STAGED_PIPELINE',inflight_blocks=2,blocks=1025,submitted_blocks=1025,
                completed_blocks=1025,input_staging_bytes=0,output_staging_bytes=4194432),
            live_memory=dict(host_available_bytes=4294967296,host_reserved_bytes=1073741824,gpu_free_bytes=3221225472),
            final_complete=True,artifacts=self.artifacts)
        self.launch=dict(runtime_evidence=proof,server_id='node-a',gpu_id=0,generation='one',prepare_count=1,start_count=1)
        self.row=dict(server_id='node-a',gpu_id=0,sender_packets=4096125,receiver_packets=4096125,
            unpack_packets=4096125,input_bytes=16777728000,output_bytes=4194432,
            unpack_output_bytes=16777728000,expected_input_bytes=16777728000,expected_output_bytes=4194432,
            expected_packets=4096125,published_blocks=1025,expected_blocks=1025,eod=True,
            station_ids=list(range(1000,1125)),station_accepted_packets=[32769]*125,
            station_highest_ordinals=[32768]*125,source_sample_range=dict(begin=0,end_exclusive=16777728,
                basis='inferred_from_observed_highest',utc_start='2030-01-01-00:02:00',sample_interval_ps=1000000))
        self.status=dict(run_id='run',bundle_id='b'*64,instances=[self.instance])

    def verify(self,launch=None,instance=None):
        self.runner._verify_nt_launch(launch or self.launch,instance or self.instance,
            dict(run_id='run',bundle_id='b'*64),'all_ready',list(self.artifacts.values()),counts=self.row)

    def collection(self,launch=None):
        return dict(instances=[self.row],launches=[launch or self.launch],artifacts=list(self.artifacts.values()))

    def test_collection_rejects_zero_or_inconsistent_embedded_worker_evidence(self):
        self.runner._verify_collection(self.collection(),self.status,'all_ready')
        for mutation in ('zero','unpack-bytes','unpack-blocks','gpu-bytes','frozen-output'):
            launch=copy.deepcopy(self.launch);proof=launch['runtime_evidence']
            if mutation=='zero':
                unpack=proof['unpack_result']
                unpack.update(expected_groups=0,station_accepted_packets=[0]*125,emitted_bytes=0)
                unpack['storage'].update(accepted_packets=0,payload_copy_bytes=0,emitted_bytes=0,
                    direct_reserved_blocks=0,direct_published_blocks=0,emitted_blocks=0)
                unpack['payload_copy'].update(nt_bytes=0,store_fence_count=0)
                proof['gpu_result'].update(input_bytes=0,output_bytes=0,published_blocks=0)
                proof['gpu_metrics'].update(input_bytes=0,output_bytes=0,published_blocks=0,blocks=0,
                    submitted_blocks=0,completed_blocks=0,output_staging_bytes=0)
            elif mutation=='unpack-bytes':proof['unpack_result']['emitted_bytes']-=4096
            elif mutation=='unpack-blocks':proof['unpack_result']['storage'].update(
                direct_reserved_blocks=1024,direct_published_blocks=1024,emitted_blocks=1024)
            else:
                proof['gpu_result']['output_bytes']-=128
                proof['gpu_metrics'].update(output_bytes=4194304,output_staging_bytes=4194304)
            collection=self.collection(launch)
            if mutation=='frozen-output':
                collection['instances']=[dict(self.row,output_bytes=4194304,expected_output_bytes=4194304)]
            with self.subTest(mutation=mutation),self.assertRaises(ValueError):
                self.runner._verify_collection(collection,self.status,'all_ready')
            case=dict(name='all_ready');item=dict(run_id='run',bundle_path='/task/bundle',global_path='/task/global.json')
            cached=dict(case='all_ready',run_id='run',TEST_RESULT='PASS',binding=self.runner._binding(case,item),
                input_identities=self.runner.inputs['run']['input_identities'],collection=collection,final_status=self.status)
            with tempfile.TemporaryDirectory(prefix='nt-cached-counts-') as directory:
                path=Path(directory)/'result.json';path.write_text(json.dumps(cached))
                with self.subTest(cached_mutation=mutation),self.assertRaises(ValueError):
                    self.runner._cached_result(case,item,path)

    def test_collection_and_cached_pass_reject_missing_worker_eod(self):
        case=dict(name='all_ready');item=dict(run_id='run',bundle_path='/task/bundle',global_path='/task/global.json')
        result=dict(case='all_ready',run_id='run',TEST_RESULT='PASS',binding=self.runner._binding(case,item),
            input_identities=self.runner.inputs['run']['input_identities'],collection=self.collection(),final_status=self.status)
        with tempfile.TemporaryDirectory(prefix='nt-cached-proof-') as directory:
            path=Path(directory)/'result.json';path.write_text(json.dumps(result))
            self.runner._cached_result(case,item,path)
            for role,field in (('unpack_result','input_eod'),('unpack_result','eod'),
                               ('gpu_result','input_eod'),('gpu_result','output_eod')):
                for value in (None,False):
                    bad=copy.deepcopy(result);record=bad['collection']['launches'][0]['runtime_evidence'][role]
                    if value is None:del record[field]
                    else:record[field]=value
                    path.write_text(json.dumps(bad))
                    with self.subTest(role=role,field=field,value=value),self.assertRaises(ValueError):
                        self.runner._cached_result(case,item,path)

    def test_live_memory_observation_must_match_reservations_and_gpu_budget(self):
        self.runner._verify_collection(self.collection(),self.status,'all_ready')
        for field,value in (('host_available_bytes',1073741823),('host_reserved_bytes',1),
                            ('gpu_free_bytes',2147483647),('host_available_bytes',True),
                            ('host_reserved_bytes',None),('gpu_free_bytes',None)):
            launch=copy.deepcopy(self.launch);live=launch['runtime_evidence']['live_memory']
            if value is None:del live[field]
            else:live[field]=value
            with self.subTest(field=field,value=value),self.assertRaises(ValueError):
                self.runner._verify_collection(self.collection(launch),self.status,'all_ready')
        launch=copy.deepcopy(self.launch);del launch['runtime_evidence']['live_memory']
        with self.assertRaises(ValueError):self.runner._verify_collection(self.collection(launch),self.status,'all_ready')

    def test_normal_only_cached_pass_keeps_mode_and_nt_validation(self):
        self.runner.normal_only=True
        case=dict(name='all_ready');item=dict(run_id='run',bundle_path='/task/bundle',global_path='/task/global.json')
        binding=self.runner._binding(case,item)
        self.assertIs(binding.get('normal_only'),True)
        cached=dict(case='all_ready',run_id='run',TEST_RESULT='PASS',binding=binding,
            input_identities=self.runner.inputs['run']['input_identities'],collection=self.collection(),final_status=self.status)
        with tempfile.TemporaryDirectory(prefix='nt-normal-cached-') as directory:
            path=Path(directory)/'result.json';path.write_text(json.dumps(cached))
            self.runner._cached_result(case,item,path)
            cached['collection']['launches'][0]['runtime_evidence']['unpack_ready']['payload_copy']['effective_mode']='memcpy'
            path.write_text(json.dumps(cached))
            with self.assertRaisesRegex(ValueError,'mode'):self.runner._cached_result(case,item,path)

    def test_valid_completed_nt_evidence_is_accepted(self):
        self.verify()

    def test_experiment_collection_requires_native_geometry_and_measured_sender_rate(self):
        self.runner.suite['schema_version']=3
        self.runner.experiment=dict(rate_tolerance_ppm=20000,assignments=[dict(server_id='node-a',gpu_id=0,nchan=4)])
        run=self.runner.inputs['run'];run['global_document']['assignments']=[dict(server_id='node-a',gpu_id=0,nchan=4,first_channel_id=100)]
        run['bundle']['instances'][0]['observation_sha256']=self.owner['observation_sha256']
        run['bundle']['bundle_id']=self.owner['bundle_id']
        self.status.update(phase='FINISHED',result='PASS',unknown_instances=[])
        self.instance.update(possibly_owned=False,cleanup='CONFIRMED')
        profile=run['bundle']['instances'][0]['deployment'];profile.update(
            receiver=dict(destination_mac='02:00:00:00:00:02',device='mlx5_0'),
            flow=dict(match=dict(destination_ip='174.0.1.111',destination_port=10000,protocol='UDP')))
        run['global_document']['observation'].update(observation_id='run',npol=1)
        proof=self.launch['runtime_evidence'];receiver=dict(proof['ids'],schema_version=1,pid=103,
            input_key=0x3100,committed_bytes=16908804000,committed_blocks=1025,eod=True,ok=True)
        proof['receiver_result']=receiver
        plan='/task/run/compiled/resolved_observation.json'
        proof['resolved_receiver']=dict(proof['ids'],samples_per_packet=512,
            observation=dict(run['global_document']['observation'],first_channel_id=100,nchan=4),
            receiver=dict(profile['receiver'],destination_ip='174.0.1.111',destination_port=10000))
        proof['processes'].append(dict(role='receiver',owner=self.owner,process=dict(pid=103),state='EXITED',returncode=0,
            argv=['/bin/receiver','--plan',plan]))
        for name in ('receiver.result','receiver.argv','compiled/resolved_observation.json'):
            self.artifacts[name]=dict(path='/task/run/'+name,sha256='e'*64)
        proof['validation_report']['derived'].update(expected_groups=32769,group_period_ps=512000000,
            payload_bytes=4096,raw_block_bytes=16512000,compute_block_bytes=16384000)
        self.row['sender_stats']=[];run['experiment_senders']={}
        for peer,begin,end,count,rate,digest,ip in (
            ('qtpulsar1',1000,1063,2064447,4.0635,'e'*64,'174.0.1.100'),
            ('qtpulsar2',1063,1125,2031678,3.999,'f'*64,'174.0.1.101')):
            ids=list(range(begin,end));nbytes=count*4128
            run['experiment_senders'][peer]=[dict(server_id='node-a',gpu_id=0,observation_sha256='c'*64,
                config_sha256=digest,source=dict(ip=ip,port=41000),destination=dict(ip='174.0.1.111',port=10000,path_mtu=9000),
                station_ids=ids,target_bps=round(rate*10**9))]
            stats=dict(source_ip=ip,source_port=41000,destination_ip='174.0.1.111',destination_port=10000,
                station_ids=ids,station_counts=[dict(station_id=s,sent_packets=32769,scheduled_packets=32769) for s in ids],
                sent_packets=count,scheduled_packets=count,failed_packets=0,payload_bytes=nbytes,
                target_payload_gbps=rate,elapsed_ns=16777728000)
            self.row['sender_stats'].append(dict(schema_version=3,server_id='node-a',gpu_id=0,
                station_ids=ids,config_sha256=digest,groups=32769,expected_packets=count,expected_payload_bytes=nbytes,
                state='EXITED',returncode=0,identity=dict(owner=dict(self.owner,generation='sender-generation')),
                stats=stats))
        collection=self.collection()
        self.runner._verify_collection(collection,self.status,'all_ready')
        self.assertAlmostEqual(collection['sender_rate']['sum_sender_actual_udp_payload_gbps'],8.0625)
        self.assertEqual(collection['sender_rate']['tolerance_ppm'],20000)
        for extra in ([],[dict(run['bundle']['instances'][0],gpu_id=1)]):
            run['bundle']['instances'].extend(extra)
            terminal=copy.deepcopy(self.status)
            missing=copy.deepcopy(self.collection())
            if not extra:
                terminal['instances']=[];missing.update(instances=[],launches=[])
            with self.subTest(missing='one' if extra else 'all'),self.assertRaisesRegex(ValueError,'participant'):
                self.runner._verify_collection(missing,terminal,'all_ready')
            if extra:run['bundle']['instances'].pop()
        for changed in (dict(observation_sha256='e'*64),dict(state='FAILED'),dict(possibly_owned=True),dict(cleanup='UNKNOWN')):
            terminal=copy.deepcopy(self.status);terminal['instances'][0].update(changed)
            with self.subTest(terminal=changed),self.assertRaisesRegex(ValueError,'participant'):
                self.runner._verify_collection(self.collection(),terminal,'all_ready')
        for mutation in ('slow','no-time','sender-owner','source','unplanned-sender','derived','receiver-bytes','receiver-eod',
                         'receiver-port','receiver-covered-channels','receiver-plan-argv'):
            bad=copy.deepcopy(self.collection());stats=bad['instances'][0]['sender_stats'];native=bad['launches'][0]['runtime_evidence']
            if mutation=='slow':stats[0]['stats']['elapsed_ns']*=2
            elif mutation=='no-time':del stats[0]['stats']['elapsed_ns']
            elif mutation=='sender-owner':stats[0]['identity']['owner']['observation_sha256']='0'*64
            elif mutation=='source':stats[0]['stats']['source_port']+=1
            elif mutation=='unplanned-sender':stats.pop()
            elif mutation=='derived':native['validation_report']['derived']['expected_groups']-=1
            elif mutation=='receiver-bytes':native['receiver_result']['committed_bytes']-=4128
            elif mutation=='receiver-eod':native['receiver_result']['eod']=False
            elif mutation=='receiver-port':native['resolved_receiver']['receiver']['destination_port']+=1
            elif mutation=='receiver-covered-channels':native['resolved_receiver']['observation']['first_channel_id']+=1
            else:native['processes'][-1]['argv'][-1]+='.other'
            with self.subTest(mutation=mutation),self.assertRaises(ValueError):
                self.runner._verify_collection(bad,self.status,'all_ready')
        self.runner.suite.update(endpoints={'node-a':{}},fixture_endpoints={k:{} for k in
            ('node-a','qtpulsar1','qtpulsar2')})
        # No summary is present (e.g. interruption immediately after result.json publication).
        self.runner.inputs['other']=copy.deepcopy(run)
        case=dict(name='all_ready');item=dict(run_id='run',bundle_path='/task/bundle',global_path='/task/global.json')
        flags={k:True for k in ('processes_gone','descendants_gone','resources_gone','sender_processes_gone')}
        identity=self.runner.suite['identity']
        cleanup=dict(flags,identity=identity,failures=[],peers=[dict(flags,peer_id=peer,run_id='run',identity=identity,
            role='receiver' if peer=='node-a' else 'sender') for peer in ('node-a','qtpulsar1','qtpulsar2')])
        result=dict(case='all_ready',run_id='run',TEST_RESULT='PASS',CLEANUP_RESULT='PASS',
            binding=self.runner._binding(case,item),input_identities=run['input_identities'],
            collection=collection,final_status=self.status,cleanup_evidence=cleanup)
        with tempfile.TemporaryDirectory(prefix='experiment-cached-result-') as directory:
            path=Path(directory)/'result.json';path.write_text(json.dumps(result))
            self.runner._cached_result(case,item,path)
            for mutation in ('swap-final','swap-cleanup','false-cleanup','duplicate-peer'):
                bad=copy.deepcopy(result);evidence=bad['cleanup_evidence']
                if mutation=='swap-final':bad['final_status']['run_id']='other'
                elif mutation=='swap-cleanup':evidence['peers'][0]['run_id']='other'
                elif mutation=='false-cleanup':evidence['peers'][0]['resources_gone']=False
                else:evidence['peers'][0]=evidence['peers'][1]
                path.write_text(json.dumps(bad))
                with self.subTest(mutation=mutation),self.assertRaises(ValueError):self.runner._cached_result(case,item,path)

    def test_wrong_mode_identity_bytes_registration_or_missing_artifacts_is_rejected(self):
        for mutation in ('mode','pid','argv','missing-final','fence','registration','artifact','budget'):
            launch=copy.deepcopy(self.launch);proof=launch['runtime_evidence']
            if mutation=='mode':proof['unpack_ready']['payload_copy']['effective_mode']='memcpy'
            elif mutation=='pid':proof['unpack_result']['pid']=999
            elif mutation=='argv':proof['processes'][0]['argv'][-1]='memcpy'
            elif mutation=='missing-final':proof['unpack_result']=None
            elif mutation=='fence':proof['unpack_result']['payload_copy']['store_fence_count']=0
            elif mutation=='registration':proof['gpu_metrics']['registered_ring_blocks']=8
            elif mutation=='artifact':del proof['artifacts']['unpack.ready']
            else:proof['memory_budget']['registered_ring_bytes']*=2
            with self.subTest(mutation=mutation),self.assertRaises(ValueError):self.verify(launch)

    def test_stopped_instance_can_retain_ready_but_cannot_claim_complete_success(self):
        instance=dict(self.instance,state='INTERRUPTED')
        with self.assertRaisesRegex(ValueError,'completeness'):self.verify(instance=instance)
        launch=copy.deepcopy(self.launch);proof=launch['runtime_evidence']
        proof.update(final_complete=False,unpack_result=None,gpu_result=None,gpu_metrics=None)
        self.verify(launch,instance)


class CampaignContractTest(unittest.TestCase):
    """Four-instance geometry is independently built, not a runner-generated fixture."""
    setUpClass=classmethod(RunnerTest.setUpClass.__func__)
    tearDownClass=classmethod(RunnerTest.tearDownClass.__func__)
    sleep=RunnerTest.sleep
    runner=RunnerTest.runner

    def test_unsupported_later_case_stops_campaign_after_the_three_normal_runs(self):
        self.campaign_fixture();original=self.fixture.perform;checks=[]
        def perform(operation,context):
            if operation=='check':
                checks.append(context['case'])
                if context['case']=='prepare_rollback':
                    return dict(identity=context['identity'],supported=False,reason='required peer gate unavailable')
            return original(operation,context)
        self.fixture.perform=perform
        report=self.runner(self.suite()).run()
        self.assertEqual(checks,['all_ready']*3+['prepare_rollback'])
        self.assertEqual(len(report['runs']),4)
        self.assertNotEqual(report['TEST_RESULT'],'PASS')

    def test_normal_failure_at_each_repetition_ends_campaign_and_resume_cannot_bypass(self):
        # A normal failure must not dispatch any later case, even from retained evidence.
        for repetition in (1,2,3):
            self.output=self.output.parent/('normal-fail-'+str(repetition))
            self.hosts=FakeHosts(self.bundle);self.fixture=Fixture(self.hosts)
            self.campaign_fixture();original=self.fixture.perform;checks=[]
            def perform(operation,context):
                if operation=='check':checks.append((context['case'],context['run_id']))
                result=original(operation,context)
                if operation=='collect' and context['run_id']=='all_ready-'+str(repetition):
                    result['instances'][0]['receiver_packets']-=1
                return result
            self.fixture.perform=perform
            report=self.runner(self.suite()).run()
            self.assertEqual(len(report['runs']),repetition)
            self.assertNotEqual(report['TEST_RESULT'],'PASS')
            self.assertEqual(checks,[('all_ready','all_ready-'+str(i)) for i in range(1,repetition+1)])
            effects=len(self.hosts.calls);checks_before=list(checks)
            resumed=self.runner(self.suite(),resume=True).run()
            self.assertEqual(resumed['runs'],report['runs'])
            self.assertEqual(len(self.hosts.calls),effects)
            self.assertEqual(checks,checks_before)

    def test_unsupported_normal_stops_immediately_and_cached_resume_cannot_bypass(self):
        for repetition in (1,2,3):
            with self.subTest(repetition=repetition):
                self.output=self.output.parent/('normal-unsupported-'+str(repetition))
                self.hosts=FakeHosts(self.bundle);self.fixture=Fixture(self.hosts)
                self.campaign_fixture();original=self.fixture.perform;checks=[]
                def perform(operation,context):
                    result=original(operation,context)
                    if operation=='check':
                        checks.append(context['run_id'])
                        if context['run_id']=='all_ready-'+str(repetition):
                            result.update(supported=False,reason='fixture capability absent')
                    return result
                self.fixture.perform=perform
                report=self.runner(self.suite()).run()
                self.assertEqual(len(report['runs']),repetition)
                self.assertEqual(report['runs'][-1]['TEST_RESULT'],'UNSUPPORTED')
                self.assertIsNone(report['runs'][-1]['first_failure'])
                self.assertEqual(checks,['all_ready-'+str(i) for i in range(1,repetition+1)])
                effects=len(self.hosts.calls);checks_before=list(checks)
                resumed=self.runner(self.suite(),resume=True).run()
                self.assertEqual(resumed['runs'],report['runs'])
                self.assertEqual(len(self.hosts.calls),effects)
                self.assertEqual(checks,checks_before)

    def test_cached_incomplete_normal_never_starts_remaining_normal_repetitions(self):
        self.campaign_fixture();original=self.fixture.perform
        def crash(operation,context):
            if operation=='arm':raise SystemExit('controller process crash')
            return original(operation,context)
        self.fixture.perform=crash
        with self.assertRaises(SystemExit):self.runner(self.suite()).run()
        self.fixture.perform=original
        recovered=self.runner(self.suite(),resume=True).run()
        self.assertEqual(len(recovered['runs']),1)
        self.assertEqual(recovered['runs'][0]['TEST_RESULT'],'INCOMPLETE')
        self.assertIsNone(recovered['runs'][0]['first_failure'])
        effects=len(self.hosts.calls);events=list(self.fixture.events)
        resumed=self.runner(self.suite(),resume=True).run()
        self.assertEqual(resumed['runs'],recovered['runs'])
        self.assertEqual(len(self.hosts.calls),effects)
        self.assertEqual(self.fixture.events,events+['retire'])

    def test_campaign_rejects_reordered_cases_before_any_operation(self):
        for field in ('cases','required_cases'):
            suite=self.suite()
            suite[field][0],suite[field][1]=suite[field][1],suite[field][0]
            with self.subTest(field=field),self.assertRaisesRegex(ValueError,'order'):
                self.runner(suite).run()
            self.assertEqual(self.hosts.calls,[])

    def test_a125_30g_real_bundle_passes_exact_geometry_and_rejects_mismatched_shape(self):
        from multiserver_fixture import write_weight_fixture
        base=self.output.parent;inputs=base/'four-inputs'
        global_path=inputs/'global.json'
        # Reuse the independently built deployment/inventory, changing only the approved workload.
        document=copy.deepcopy(self.document)
        document['observation']['station_ids']=list(range(1000,1125))
        global_path.write_text(json.dumps(document))
        write_weight_fixture(inputs/document['processing']['weights']['path'],(15,1,125,2,2),'|i1')
        bundle=build_bundle(global_path,inputs/'deployments.json',base/'a125-bundle',
                            inventory_path=inputs/'inventory.json')
        suite=self.suite();suite['suite_id']='p3-four-instance-30g-a125-v1'
        runner=self.runner(suite)
        with self.assertRaisesRegex(ValueError,'four-instance'):
            runner._campaign_geometry(self.bundle,self.document)
        self.assertEqual(len(runner._campaign_geometry(bundle,document)),4)
        for mutation in ('stations','station-count','shape','legacy-suite','packet'):
            bad_bundle=copy.deepcopy(bundle);bad_document=copy.deepcopy(document)
            if mutation=='stations':bad_document['observation']['station_ids'][-1]=1125
            elif mutation=='station-count':
                bad_document['observation']['station_ids'].pop()
                bad_bundle['weights']['source_shape'][2]=124
            elif mutation=='shape':bad_bundle['weights']['source_shape']=[15,1,4,2,2]
            elif mutation=='legacy-suite':runner=self.runner(self.suite())
            else:bad_document['wire']['samples_per_packet']=256
            with self.subTest(mutation=mutation),self.assertRaisesRegex(ValueError,'four-instance'):
                runner._campaign_geometry(bad_bundle,bad_document)
            runner=self.runner(suite)
        self.bundle=bundle;self.document=document
        self.hosts=FakeHosts(bundle);self.fixture=Fixture(self.hosts)
        self.campaign_fixture()
        for case in suite['cases']:
            for item in case['repetitions']:
                item.update(bundle_path=str(base/'a125-bundle'),
                    global_path=str(base/'a125-bundle/global-observation.json'))
        report=self.runner(suite).run()
        self.assertEqual(report['TEST_RESULT'],'PASS',report['first_failure'])
        self.assertEqual(len(report['runs']),18)
        for row in report['runs'][0]['collection']['instances']:
            self.assertEqual(row['station_ids'],list(range(1000,1125)))
            self.assertEqual(row['receiver_packets'],4096125)

    def test_completed_station_closure_rejects_equal_sum_wrong_counts_and_tail_end(self):
        for mutation in ('equal-sum','tail-end','range-end'):
            self.output=self.output.parent/('station-'+mutation)
            self.hosts=FakeHosts(self.bundle);self.fixture=Fixture(self.hosts)
            self.campaign_fixture();original=self.fixture.perform
            def perform(operation,context):
                result=original(operation,context)
                if operation=='collect' and context['case']=='all_ready':
                    row=result['instances'][0]
                    if mutation=='equal-sum':row['station_accepted_packets']=[32768,32770,32769,32769]
                    elif mutation=='tail-end':row['station_highest_ordinals']=[32767,32768,32768,32768]
                    else:row['source_sample_range']['end_exclusive']-=512
                return result
            self.fixture.perform=perform
            with self.subTest(mutation=mutation):
                report=self.runner(self.suite()).run()
                ready=[r for r in report['runs'] if r['case']=='all_ready']
                self.assertTrue(ready)
                self.assertTrue(all(r['TEST_RESULT']=='FAIL' for r in ready))

    def test_runtime_fault_requires_full_station_closure_only_for_healthy_completed_subset(self):
        self.campaign_fixture()
        report=self.runner(self.suite()).run()
        faults=[r for r in report['runs'] if r['case']=='runtime_failure']
        self.assertEqual([r['TEST_RESULT'] for r in faults],['PASS']*3)
        for result in faults:
            rows=result['collection']['instances']
            self.assertEqual(len(rows),3)
            self.assertTrue(all(r.get('station_highest_ordinals')==[32768]*4 for r in rows))

    def test_cached_completed_pass_without_station_tail_evidence_is_not_reused(self):
        self.campaign_fixture()
        self.runner(self.suite()).run()
        path=self.output/'all_ready-1/result.json'
        value=json.loads(path.read_text())
        del value['collection']['instances'][0]['station_highest_ordinals']
        path.write_text(json.dumps(value))
        with self.assertRaises(ValueError):self.runner(self.suite(),resume=True).run()

    def test_manual_stops_wait_for_all_current_output_and_preserve_trigger(self):
        self.campaign_fixture();original=self.fixture.perform;polls={}
        def perform(operation,context):
            result=original(operation,context)
            if operation=='health' and context.get('require_processed_output'):
                polls[context['run_id']]=polls.get(context['run_id'],0)+1
                if polls[context['run_id']]<3:result['processed_outputs'][-1]['proof']=None
            return result
        self.fixture.perform=perform
        original_sleep=self.sleep
        def sleep(seconds):
            if any(h['state']=='RUNNING' for h in self.hosts.hosts.values()) and getattr(self,'manual_wait',False):
                self.clock.tick+=int(seconds*1e9)
            else:original_sleep(seconds)
        original_perform=self.fixture.perform
        def fixture(operation,context):
            self.manual_wait=context['case'].startswith('manual_')
            return original_perform(operation,context)
        self.fixture.perform=fixture
        self.sleep=sleep
        report=self.runner(self.suite()).run()
        manual=[r for r in report['runs'] if r['case'].startswith('manual_')]
        self.assertEqual([r['TEST_RESULT'] for r in manual],['PASS']*6)
        for result in manual:
            self.assertIn('processed_output_before_stop',result)
            self.assertEqual(len(result['processed_output_before_stop']),4)
            self.assertGreaterEqual(polls[result['run_id']],3)
        cached=self.output/(manual[0]['run_id']+'/result.json')
        value=json.loads(cached.read_text());value.pop('processed_output_before_stop')
        cached.write_text(json.dumps(value))
        with self.assertRaisesRegex(ValueError,'processed output'):
            self.runner(self.suite(),resume=True).run()

    def test_processed_output_projection_rejects_foreign_or_malformed_evidence(self):
        runner=self.runner(self.suite())
        status=dict(run_id='manual_graceful-1',bundle_id=self.bundle['bundle_id'],instances=[])
        for instance in self.bundle['instances']:
            key=(instance['server_id'],instance['gpu_id'])
            self.hosts.hosts[key]['generation']='current'
            status['instances'].append(dict(server_id=key[0],gpu_id=key[1],
                generation='current',observation_sha256=instance['observation_sha256']))
        context=dict(run_id=status['run_id'],bundle_id=status['bundle_id'],require_processed_output=True,identity={})
        good=self.fixture.perform('health',context)
        self.assertEqual(len(runner._processed_outputs(status,good)),4)
        for mutation in ('generation','owner','duplicate','pid','start','bytes','blocks','config','artifact','missing'):
            value=copy.deepcopy(good);row=value['processed_outputs'][0]
            if mutation=='generation':row['owner']['generation']='old'
            elif mutation=='owner':row['owner']['run_id']='foreign'
            elif mutation=='duplicate':value['processed_outputs'].append(copy.deepcopy(row))
            elif mutation=='pid':row['proof']['pid']=999
            elif mutation=='start':row['process_identity']['start_ticks']=True
            elif mutation=='bytes':row['proof']['output_bytes']=0
            elif mutation=='blocks':row['proof']['published_blocks']=True
            elif mutation=='config':row['proof']['config_id']='not-sha'
            elif mutation=='artifact':row.pop('artifact')
            else:row['proof']=None
            with self.subTest(mutation=mutation):
                if mutation=='missing':self.assertIsNone(runner._processed_outputs(status,value))
                else:
                    with self.assertRaises(ValueError):runner._processed_outputs(status,value)

    def test_missing_manual_output_times_out_and_cleanup_cannot_make_it_pass(self):
        self.campaign_fixture();original=self.fixture.perform
        def perform(operation,context):
            self.manual_wait=context['case'].startswith('manual_')
            result=original(operation,context)
            if operation=='health' and context.get('require_processed_output'):
                result['processed_outputs'][-1]['proof']=None
            return result
        self.fixture.perform=perform
        original_sleep=self.sleep
        def sleep(seconds):
            if getattr(self,'manual_wait',False):self.clock.tick+=int(seconds*1e9)
            else:original_sleep(seconds)
        # Exercise only the manual repetition through the real runner; schema2
        # still validates the complete fixed campaign before any effects.
        self.sleep=sleep
        runner=self.runner(self.suite())
        report=runner.run()
        manual=[r for r in report['runs'] if r['case'].startswith('manual_')]
        self.assertTrue(manual)
        self.assertTrue(all(r['TEST_RESULT']!='PASS' for r in manual))
        self.assertTrue(all('processed output' in str(r['first_failure']) for r in manual))

    def setUp(self):
        RunnerTest.setUp(self)
        from multiserver_fixture import write_weight_fixture
        from multiserver_deployment_test import use_second_gpu_on_node_a
        base=self.output.parent
        global_path,profiles_path,inventory_path=write_example_inputs(base/'four-inputs')
        document=json.loads(global_path.read_text());profiles=json.loads(profiles_path.read_text())
        inventory=json.loads(inventory_path.read_text())
        second=copy.deepcopy(document);second_profiles=copy.deepcopy(profiles)
        use_second_gpu_on_node_a(second_profiles,second)
        assignments=[];new_profiles={}
        for host_index,host in enumerate(('node-a','node-b')):
            inventory['hosts'][host_index]['gpus']['1']=copy.deepcopy(inventory['hosts'][0]['gpus']['1'])
            inventory['hosts'][host_index]['gpus']['1']['uuid']='GPU-'+host+'-1'
            for gpu in (0,1):
                name=host+'-'+str(gpu)
                profile=copy.deepcopy(profiles['profiles']['example-'+host+'-gpu0'] if gpu==0
                                      else second_profiles['profiles']['example-node-b-gpu0'])
                profile.update(server_id=host,gpu_id=gpu)
                original=profiles['profiles']['example-'+host+'-gpu0']
                profile['flow']=copy.deepcopy(original['flow'])
                profile['flow']['match']['destination_port']+=gpu
                profile['receiver']=copy.deepcopy(original['receiver'])
                profile['paths']={key:value.replace('node-a-gpu1',host+'-gpu1')
                                  for key,value in profile['paths'].items()}
                new_profiles[name]=profile
                assignments.append(dict(server_id=host,gpu_id=gpu,first_channel_id=100+len(assignments)*4,
                                        nchan=3 if len(assignments)==3 else 4,deployment_profile=name))
        profiles['profiles']=new_profiles
        document['assignments']=assignments
        document['channels'].update(nchan=15,first_center_frequency_hz=1_293_000_000)
        document['observation']['duration_seconds']='16.777728'
        write_weight_fixture(global_path.parent/'weights/global-f7-p1-a4-b2.npy',(15,1,4,2,2),'|i1')
        global_path.write_text(json.dumps(document));profiles_path.write_text(json.dumps(profiles))
        inventory_path.write_text(json.dumps(inventory))
        self.bundle=build_bundle(global_path,profiles_path,base/'four-bundle',inventory_path=inventory_path)
        self.document=json.loads((base/'four-bundle/global-observation.json').read_text())
        self.hosts=FakeHosts(self.bundle);self.fixture=Fixture(self.hosts)
        key_patch=patch('multiserver_controller_test.KEYS',list(self.hosts.hosts))
        key_patch.start();self.addCleanup(key_patch.stop)

    def suite(self):
        cases=[]
        for name in ('all_ready','prepare_rollback','manual_graceful','manual_force',
                     'runtime_failure','disconnect_reconnect'):
            case=RunnerTest.suite(self,name)['cases'][0]
            for index,item in enumerate(case['repetitions']):
                item.update(run_id=name+'-'+str(index+1),bundle_path=str(self.output.parent/'four-bundle'),
                            global_path=str(self.output.parent/'four-bundle/global-observation.json'))
                if name=='prepare_rollback':item['prepare_failure']=dict(server_id='node-b',gpu_id=1,expected_error='BUNDLE_MANIFEST')
            cases.append(case)
        suite=RunnerTest.suite(self)
        suite.update(schema_version=2,campaign_id='p3-four-instance-functional-v1',cases=cases,
                     required_cases=['all_ready','prepare_rollback','manual_graceful','manual_force',
                                     'runtime_failure','disconnect_reconnect'])
        return suite

    def test_declared_campaign_requires_all_six_cases_and_three_unique_runs(self):
        self.assertEqual(len(load_suite(self.suite())['cases']),6)
        for mutation in ('missing','subset','duplicate-case','duplicate-required','duplicate-run','two-runs','extra','wrong-campaign'):
            suite=self.suite()
            if mutation=='missing':suite['cases'].pop()
            elif mutation=='subset':suite['cases'].pop();suite['required_cases'].pop()
            elif mutation=='duplicate-case':suite['cases'][-1]=copy.deepcopy(suite['cases'][0])
            elif mutation=='duplicate-required':suite['required_cases'][-1]='all_ready'
            elif mutation=='duplicate-run':suite['cases'][1]['repetitions'][0]['run_id']='all_ready-1'
            elif mutation=='two-runs':suite['cases'][0]['repetitions'].pop()
            elif mutation=='extra':suite['cases'][0]['name']='finite_eod'
            else:suite['campaign_id']='operator-subset'
            with self.subTest(mutation=mutation),self.assertRaises(ValueError):load_suite(suite)

    def test_campaign_rejects_wrong_geometry_and_nonlast_prepare_target_before_dispatch(self):
        # These are valid legacy bundles; only the approved campaign should reject them.
        for mutation in ('two-instances','wrong-split','gpu-two','assignment-order','duration','rate','block','beam','dtype','rollback-not-last'):
            suite=self.suite();inputs_bundle=copy.deepcopy(self.bundle);document=copy.deepcopy(self.document)
            if mutation=='two-instances':inputs_bundle=copy.deepcopy(type(self).bundle);document=json.loads((self.root/'bundle/global-observation.json').read_text())
            elif mutation=='wrong-split':
                for assignment,first,nchan in zip(document['assignments'],(100,103,107,111),(3,4,4,4)):
                    assignment.update(first_channel_id=first,nchan=nchan)
                for item,assignment in zip(inputs_bundle['instances'],document['assignments']):item['assignment']=copy.deepcopy(assignment)
            elif mutation=='gpu-two':
                document['assignments'][1]['gpu_id']=2;inputs_bundle['instances'][1]['gpu_id']=2
                inputs_bundle['instances'][1]['assignment']['gpu_id']=2
            elif mutation=='assignment-order':inputs_bundle['instances'][0:2]=reversed(inputs_bundle['instances'][0:2])
            elif mutation=='duration':document['observation']['duration_seconds']='1.048576'
            elif mutation=='rate':document['observation']['sample_interval_ps']=500_000
            elif mutation=='block':document['time_grid']['samples_per_block']=8192;inputs_bundle['time_grid']=copy.deepcopy(document['time_grid'])
            elif mutation=='beam':inputs_bundle['weights']['source_shape'][3]=1
            elif mutation=='dtype':inputs_bundle['weights']['dtype']='<i2'
            else:
                for item in suite['cases'][1]['repetitions']:item['prepare_failure'].update(server_id='node-a',gpu_id=1)
            from multiserver_controller_test import reidentify
            from scripts.multiserver_acceptance import canonical
            inputs_bundle['inputs']['global-observation.json']=hashlib.sha256(canonical(document)).hexdigest()
            reidentify(inputs_bundle)
            self.output=self.output.parent/('bad-'+mutation)
            self.inputs_for_test=dict(bundle=inputs_bundle,global_document=document,input_identities=dict(
                bundle_sha256='a'*64,bundle_manifest_sha256='b'*64,global_sha256='c'*64))
            # Resume reads the retained input snapshot rather than reopening installed files.
            for case in suite['cases']:
                for item in case['repetitions']:
                    directory=self.output/item['run_id'];directory.mkdir(parents=True)
                    (directory/'inputs.json').write_text(json.dumps(self.inputs_for_test))
            (self.output/'suite.json').write_text(json.dumps(suite))
            with self.subTest(mutation=mutation),self.assertRaisesRegex(ValueError,'four-instance|last participant'):
                self.runner(suite,resume=True).run()
            self.assertEqual(self.hosts.calls,[])

    def test_rollback_requires_all_three_earlier_ready_owners(self):
        runner=self.runner(self.suite());runner.inputs={}
        target=dict(server_id='node-b',gpu_id=1,expected_error='BUNDLE_MANIFEST')
        # A single earlier READY owner was sufficient for the legacy contract.
        runner._host_trace=[dict(instance=['node-a',0],command={'operation':'prepare'},
            report=dict(state='READY',outcome='APPLIED',generation='g1')),
            dict(instance=['node-b',1],command={'operation':'prepare'},
                 report=dict(state='FAILED',outcome='NOT_APPLIED',generation=None,error='BUNDLE_MANIFEST')),
            dict(instance=['node-a',0],command={'operation':'stop'},
                 report=dict(state='INTERRUPTED',generation='g1',cleanup='CONFIRMED'))]
        runner._active_context={'assignments':self.document['assignments']}
        with self.assertRaisesRegex(ValueError,'three|earlier'):runner._verify_rollback_history(target)

    def campaign_fixture(self):
        original=self.fixture.perform
        roles=('compiler','ring-raw','ring-compute','ring-output','sink','gpu','unpack','receiver')
        def perform(operation,context):
            if operation=='check':
                self.hosts.reject.clear();self.hosts.transform.clear()
                for host in self.hosts.hosts.values():
                    host.update(state='NEW',generation=None,error=None,cleanup='CONFIRMED')
                if context['case']=='prepare_rollback':
                    key=('node-b',1);self.hosts.reject.add((key,'prepare'))
                    self.hosts.set_state(key,'FAILED',error='BUNDLE_MANIFEST',cleanup='CONFIRMED')
                    self.hosts.transform[(key,'prepare')]=lambda report:dict(report,outcome='NOT_APPLIED',error='BUNDLE_MANIFEST')
                if context['case']=='runtime_failure':
                    self.fixture.fault_target=(('node-a',0),('node-b',0),('node-b',1))[
                        int(context['run_id'].rsplit('-',1)[-1])-1]
            result=original(operation,context)
            if operation=='collect':
                station_count=len(context['observation']['station_ids'])
                for row in result['instances']:
                    row.update(station_ids=context['observation']['station_ids'],
                        station_accepted_packets=[32769]*station_count, station_highest_ordinals=[32768]*station_count,
                        sender_packets=32769*station_count, receiver_packets=32769*station_count,
                        unpack_packets=32769*station_count, expected_packets=32769*station_count,
                        source_sample_range=dict(begin=0,end_exclusive=16777728,
                            basis='inferred_from_observed_highest',utc_start=context['observation']['utc_start'],
                            sample_interval_ps=1000000))
            if operation=='collect' and context['case']=='prepare_rollback':
                result['negative_fixtures']=[{'declared':'test double'}]
                for number,row in enumerate(result['launches']):
                    owner=dict(run_id=context['run_id'],server_id=row['server_id'],gpu_id=row['gpu_id'],
                               generation=row['generation'],bundle_id=context['bundle_id'])
                    processes=[]
                    for index,role in enumerate(roles):
                        pid=100+number*10+index
                        processes.append(dict(owner=owner,role=role,state='EXITED',returncode=0,
                            process=dict(pid=pid,start_ticks=1000,boot_id='test-boot',uid=os.getuid(),pgid=pid,sid=pid)))
                    row.update(claim=dict(owner=owner,released=True,cleanup_evidence=dict(owner=owner,
                        processes_gone=True,descendants_gone=True,resources_gone=True)),processes=processes,
                        ipc_absent=True,ring_tokens=[dict(role=role,token=dict(objects=[{'test':'owned'}],
                            identity=dict(processes[index+1]['process'],owner=owner)))
                            for index,role in enumerate(('raw','compute','output'))])
            return result
        self.fixture.perform=perform

    def test_complete_eighteen_run_campaign_passes_and_resume_never_replays(self):
        self.campaign_fixture()
        report=self.runner(self.suite()).run()
        self.assertEqual(len(report['runs']),18,[(r['run_id'],r['first_failure'],r['CLEANUP_RESULT']) for r in report['runs']])
        self.assertEqual([r['TEST_RESULT'] for r in report['runs']],['PASS']*18,
                         [(r['run_id'],r['first_failure']) for r in report['runs']])
        self.assertEqual(report['TEST_RESULT'],'PASS')
        self.assertEqual(report['CLEANUP_RESULT'],'PASS')
        effects=len([c for _,c in self.hosts.calls if c['operation']!='status'])
        resumed=self.runner(self.suite(),resume=True).run()
        self.assertEqual(resumed['runs'],report['runs'])
        self.assertEqual(len([c for _,c in self.hosts.calls if c['operation']!='status']),effects)
        # A skipped final result cannot yield an accepted 17/18 campaign on resume.
        starts=len([c for _,c in self.hosts.calls if c['operation'] in ('prepare','start')])
        (self.output/'all_ready-2/result.json').unlink()
        with self.assertRaisesRegex(ValueError,'missing.*evidence'):
            self.runner(self.suite(),resume=True).run()
        self.assertEqual(len([c for _,c in self.hosts.calls if c['operation'] in ('prepare','start')]),starts)

    def test_runtime_fault_targets_follow_approved_three_repetition_order(self):
        suite=self.suite();runner=self.runner(suite)
        case=suite['cases'][4]
        context=dict(identity=suite['identity'],case='runtime_failure',run_id=case['repetitions'][0]['run_id'])
        for repetition,target in enumerate((('node-a',0),('node-b',0),('node-b',1))):
            self.fixture.fault_target=target
            context['run_id']=case['repetitions'][repetition]['run_id']
            good=self.fixture.fault_plan(context)
            runner._configured_fault([good],self.bundle,self.document,context['run_id'])
            self.fixture.fault_target=('node-a',1)
            bad=self.fixture.fault_plan(context)
            with self.subTest(repetition=repetition),self.assertRaisesRegex(ValueError,'repetition'):
                runner._configured_fault([bad],self.bundle,self.document,context['run_id'])


class NormalOnlyTest(unittest.TestCase):
    setUpClass=classmethod(RunnerTest.setUpClass.__func__)
    tearDownClass=classmethod(RunnerTest.tearDownClass.__func__)
    setUp=CampaignContractTest.setUp
    suite=CampaignContractTest.suite
    campaign_fixture=CampaignContractTest.campaign_fixture
    runner=RunnerTest.runner
    sleep=RunnerTest.sleep

    def test_selected_two_rounds_bind_mode_and_never_claim_three_round_acceptance(self):
        self.campaign_fixture();suite=self.suite()
        report=self.runner(suite,normal_only=True,normal_repetitions=[2,3]).run()
        self.assertEqual([r['run_id'] for r in report['runs']],['all_ready-2','all_ready-3'])
        self.assertEqual(report['TEST_RESULT'],'PASS')
        self.assertTrue(report['selected_repetitions_complete'])
        self.assertFalse(report['normal_three_complete'])
        self.assertEqual(report['not_run_repetitions'],[1])
        self.assertFalse((self.output/'all_ready-1').exists())
        before=len(self.hosts.calls)
        self.assertEqual(self.runner(suite,normal_only=True,normal_repetitions=[2,3],resume=True).run()['runs'],report['runs'])
        for selection in (None,[1,2,3],[3]):
            with self.assertRaisesRegex(ValueError,'mode'):
                self.runner(suite,normal_only=True,normal_repetitions=selection,resume=True).run()
        self.assertEqual(len(self.hosts.calls),before)

    def test_invalid_selection_or_packet_loss_policy_has_no_effects(self):
        for selection in ([],[3,2],[2,2],[0],[True],'23'):
            with self.subTest(selection=selection),self.assertRaises(ValueError):
                self.runner(self.suite(),normal_only=True,normal_repetitions=selection)
        with self.assertRaises(ValueError):self.runner(self.suite(),normal_repetitions=[2,3])
        with self.assertRaises(ValueError):self.runner(self.suite(),continue_packet_loss=True)
        with self.assertRaises(ValueError):self.runner(self.suite(),normal_only=True,continue_packet_loss=True)
        self.assertFalse(self.output.exists())

    def test_cli_runs_exactly_three_normal_repetitions_and_resume_stays_selected(self):
        import io
        from contextlib import redirect_stdout
        from scripts import multiserver_acceptance as entry
        self.campaign_fixture();original=self.fixture.perform;contexts=[]
        def perform(operation,context):
            contexts.append((operation,context['case']))
            return original(operation,context)
        self.fixture.perform=perform
        suite=self.suite();path=self.output.parent/'suite.json';path.write_text(json.dumps(suite))
        def factory(source,output,**options):
            self.assertEqual(str(self.output),output)
            return self.runner(source,**options)
        output=io.StringIO()
        with patch.object(entry,'AcceptanceRunner',side_effect=factory),redirect_stdout(output),patch.object(sys,'argv',
                ['multiserver_acceptance.py','--suite',str(path),'--output',str(self.output),'--normal-only']):
            code=entry.main()
        report=json.loads(output.getvalue())
        self.assertEqual(code,0)
        self.assertEqual(report['TEST_RESULT'],'PASS')
        self.assertEqual(report['scope'],'NORMAL_ONLY')
        self.assertEqual(report['selected_cases'],['all_ready'])
        self.assertIs(report['full_campaign_complete'],False)
        self.assertEqual(report['not_run_cases'],{name:'NOT_RUN' for name in suite['required_cases'][1:]})
        self.assertEqual(report['required_cases'],suite['required_cases'])
        self.assertEqual([r['run_id'] for r in report['runs']],['all_ready-1','all_ready-2','all_ready-3'])
        self.assertTrue(report['retirement']['host_supervisors_gone'])
        self.assertEqual({case for _,case in contexts},{'all_ready'})
        self.assertEqual([op for op,_ in contexts].count('arm'),3)
        self.assertNotIn('inject',self.fixture.events)
        self.assertFalse(any(c['operation']=='stop' for _,c in self.hosts.calls))
        self.assertEqual(json.loads((self.output/'suite.json').read_text()),suite)
        self.assertTrue(all(r['binding']['normal_only'] is True for r in report['runs']))
        before=len(self.hosts.calls);contexts.clear()
        resumed=self.runner(suite,normal_only=True,resume=True).run()
        self.assertEqual(resumed['runs'],report['runs'])
        self.assertEqual(len(self.hosts.calls),before)
        self.assertTrue(all(op=='retire' and case=='all_ready' for op,case in contexts))
        self.assertFalse(any((self.output/item['run_id']).exists() for case in suite['cases'][1:] for item in case['repetitions']))

    def test_normal_first_failure_stops_repetitions_and_retires(self):
        for repetition in (1,2,3):
            self.output=self.output.parent/('only-failure-'+str(repetition))
            self.hosts=FakeHosts(self.bundle);self.fixture=Fixture(self.hosts)
            self.campaign_fixture();original=self.fixture.perform;checks=[]
            def perform(operation,context):
                if operation=='check':checks.append(context['run_id'])
                result=original(operation,context)
                if operation=='collect' and context['run_id']=='all_ready-'+str(repetition):
                    result['instances'][0]['receiver_packets']-=1
                return result
            self.fixture.perform=perform
            report=self.runner(self.suite(),normal_only=True).run()
            self.assertEqual(len(report['runs']),repetition)
            self.assertNotEqual(report['TEST_RESULT'],'PASS')
            self.assertEqual(checks,['all_ready-'+str(i) for i in range(1,repetition+1)])
            self.assertEqual(report['CLEANUP_RESULT'],'PASS')
            self.assertTrue(report['retirement']['host_supervisors_gone'])
            self.assertEqual(self.fixture.events[-1],'retire')
            self.assertNotIn('inject',self.fixture.events)

    def test_real_failure_cleanup_stop_is_preserved_in_normal_mode(self):
        self.campaign_fixture();self.fixture.fail_arm=True
        report=self.runner(self.suite(),normal_only=True).run()
        self.assertEqual(len(report['runs']),1)
        self.assertNotEqual(report['TEST_RESULT'],'PASS')
        self.assertEqual({key for key,c in self.hosts.calls if c['operation']=='stop'},set(self.hosts.hosts))
        self.assertEqual(report['CLEANUP_RESULT'],'PASS')
        self.assertTrue(report['retirement']['host_supervisors_gone'])
        before=len(self.hosts.calls);arms=self.fixture.events.count('arm')
        resumed=self.runner(self.suite(),normal_only=True,resume=True).run()
        self.assertEqual(resumed['runs'],report['runs'])
        self.assertEqual(len(self.hosts.calls),before)
        self.assertEqual(self.fixture.events.count('arm'),arms)

    def test_resume_cannot_switch_execution_mode_in_either_direction(self):
        for first in (False,True):
            self.output=self.output.parent/('mode-'+str(first))
            self.hosts=FakeHosts(self.bundle);self.fixture=Fixture(self.hosts);self.campaign_fixture()
            report=self.runner(self.suite(),normal_only=first).run()
            self.assertEqual(report['TEST_RESULT'],'PASS')
            self.assertEqual(len(report['runs']),3 if first else 18)
            if not first:
                (self.output/'execution-mode.json').unlink()  # Pre-switch legacy full output.
                before=len(self.hosts.calls)
                self.assertEqual(self.runner(self.suite(),resume=True).run()['runs'],report['runs'])
                self.assertEqual(len(self.hosts.calls),before)
            before=len(self.hosts.calls);events=list(self.fixture.events)
            with self.assertRaisesRegex(ValueError,'mode'):
                self.runner(self.suite(),normal_only=not first,resume=True).run()
            self.assertEqual(len(self.hosts.calls),before)
            self.assertEqual(self.fixture.events,events)
            (self.output/'execution-mode.json').write_text(json.dumps(dict(normal_only=int(first))))
            with self.assertRaisesRegex(ValueError,'mode'):
                self.runner(self.suite(),normal_only=first,resume=True).run()

    def test_interrupted_initial_publication_cannot_resume_as_full(self):
        from scripts import multiserver_acceptance as entry
        self.campaign_fixture();original=entry._write_new;writes=[]
        def crash_after_first(path,value):
            original(path,value);writes.append(Path(path).name)
            if len(writes)==1:raise SystemExit('interrupted between initial publications')
        with patch.object(entry,'_write_new',side_effect=crash_after_first),self.assertRaises(SystemExit):
            self.runner(self.suite(),normal_only=True).run()
        self.assertEqual(self.hosts.calls,[])
        self.assertEqual(self.fixture.events,[])
        with self.assertRaisesRegex(ValueError,'mode|nonexistent'):
            self.runner(self.suite(),resume=True).run()
        self.assertEqual(self.hosts.calls,[])
        self.assertEqual(self.fixture.events,[])

    def test_normal_only_rejects_schema1_and_nonboolean_options_before_effects(self):
        suite=RunnerTest.suite(self,'all_ready')
        with self.assertRaisesRegex(ValueError,'schema2'):
            self.runner(suite,normal_only=True)
        for value in (1,'true',None):
            with self.subTest(value=value),self.assertRaises(ValueError):self.runner(self.suite(),normal_only=value)
        self.assertFalse(self.output.exists())
        path=self.output.parent/'schema1.json';path.write_text(json.dumps(suite))
        result=subprocess.run([sys.executable,'-B',str(Path(__file__).resolve().parents[1]/'scripts/multiserver_acceptance.py'),
            '--suite',str(path),'--output',str(self.output),'--normal-only'],capture_output=True,text=True,timeout=10)
        self.assertEqual(result.returncode,1,result.stderr)
        self.assertEqual(json.loads(result.stdout)['TEST_RESULT'],'HARNESS_FAIL')
        self.assertFalse(self.output.exists())
        self.assertEqual(self.hosts.calls,[])


class PacketLossCampaignTest(unittest.TestCase):
    """Actual generator/controller/validator path, with external hardware facts."""
    def setUp(self):
        from multiserver_campaign_fixture_test import CampaignFixtureTest
        CampaignFixtureTest.setUp(self)
        CampaignFixtureTest.generate(self,normal_repetitions=getattr(self,'selection',[2,3]),
            qths1_only=getattr(self,'qths1_only',False),
            normal_only=getattr(self,'normal_only',False),
            duration_seconds='60' if getattr(self,'qths1_only',False) else '16.777728')
        self.suite=load_suite(self.output/'suite.json');self.campaign=self.output
        self.output=self.root/'results';self.clock=FakeClock()
        first=self.suite['cases'][0]['repetitions'][0]
        self.hosts=FakeHosts(json.loads((Path(first['bundle_path'])/'bundle.json').read_text()))
        self.fixture=Fixture(self.hosts);self.mutation=None;original=self.fixture.perform
        def perform(operation,context):
            if operation=='health' and self.mutation=='sender':
                from scripts.multiserver_acceptance import SenderFailure
                raise SenderFailure('sender exited abnormally')
            if operation=='check':
                self.hosts.bundle=json.loads((self.campaign/'inputs'/context['run_id']/'bundle/bundle.json').read_text())
                for instance in self.hosts.bundle['instances']:
                    self.hosts.hosts[(instance['server_id'],instance['gpu_id'])].update(
                        state='NEW',generation=None,observation_sha256=instance['observation_sha256'])
            result=original(operation,context)
            if operation=='collect':
                result.update(instances=[],launches=[],artifacts=[])
                for instance in self.hosts.bundle['instances']:
                    native=NTEvidenceTest();native.setUp();native.packet_loss()
                    profile=instance['deployment'];channels=next(a['nchan'] for a in context['assignments']
                        if (a['server_id'],a['gpu_id'])==(instance['server_id'],instance['gpu_id']))
                    owner={k:instance[k] if k in instance else context[k] for k in
                        ('run_id','bundle_id','server_id','gpu_id','observation_sha256')}
                    owner['generation']=self.hosts.hosts[(instance['server_id'],instance['gpu_id'])]['generation']
                    row=native.row;launch=native.launch;proof=launch['runtime_evidence']
                    launch.update(server_id=owner['server_id'],gpu_id=owner['gpu_id'],generation=owner['generation'])
                    row.update(server_id=owner['server_id'],gpu_id=owner['gpu_id'])
                    row['source_sample_range']['utc_start']=context['observation']['utc_start']
                    for k in ('input_bytes','expected_input_bytes','unpack_output_bytes','output_bytes','expected_output_bytes'):
                        row[k]=row[k]*channels//4
                    sender=row['sender_stats'][0]
                    sender.update(server_id=owner['server_id'],gpu_id=owner['gpu_id'],expected_payload_bytes=4096125*(channels*1024+32))
                    sender['identity']['owner']=dict(owner,generation='sender-generation')
                    sender['stats']['payload_bytes']=sender['expected_payload_bytes']
                    proof['owner']=owner
                    for process in proof['processes']:process['owner']=owner
                    for role in ('raw','compute','output'):
                        ring=proof['rings'][role];ring['key']=profile['rings'][role+'_key']
                        ring['block_bytes']=((channels*1024+32)*4000 if role=='raw' else ring['block_bytes']*channels//4)
                    for key,role in (('unpack_ready','unpack'),('unpack_result','unpack'),('gpu_result','gpu')):
                        proof[key]['input_key']=int(proof['rings']['compute' if role=='gpu' else 'raw']['key'],16)
                        proof[key]['output_key']=int(proof['rings']['output' if role=='gpu' else 'compute']['key'],16)
                    unpack=proof['unpack_result'];unpack['emitted_bytes']=row['input_bytes']
                    unpack['storage'].update(emitted_bytes=row['input_bytes'],payload_copy_bytes=4096124*channels*1024)
                    unpack['payload_copy']['nt_bytes']=unpack['storage']['payload_copy_bytes']
                    proof['validation_report']['derived']['raw_record_bytes']=channels*1024+32
                    proof['validation_report']['gpu_pipeline_budget']['pinned_host_memory']['planned_pinned_host_bytes']=proof['rings']['output']['block_bytes']*2
                    for k in ('input_bytes','output_bytes'):proof['gpu_result'][k]=row[k];proof['gpu_metrics'][k]=row[k]
                    proof['gpu_metrics']['output_staging_bytes']=row['output_bytes']
                    registered=proof['rings']['compute']['block_bytes']*48
                    proof['gpu_metrics']['registered_ring_bytes']=registered
                    from scripts.multiserver.pipeline_runtime import direct_memory_budget
                    proof['memory_budget']=direct_memory_budget(proof['validation_report'],proof['rings'],profile,proof['ipc'])
                    proof['live_memory']=dict(host_available_bytes=128*1024**3,gpu_free_bytes=24*1024**3,
                        host_reserved_bytes=sum(i['deployment']['reservation']['host_ram_bytes'] for i in self.hosts.bundle['instances'] if i['server_id']==owner['server_id']))
                    result['instances'].append(row);result['launches'].append(launch)
                    result['artifacts'].extend(native.artifacts.values())
                if self.mutation=='worker':result['launches'][-1]['runtime_evidence']['processes'][1]['returncode']=1
            if operation=='cleanup' and self.mutation=='cleanup':result['resources_gone']=False
            return result
        self.fixture.perform=perform
        self.keys=patch('multiserver_controller_test.KEYS',tuple(self.hosts.hosts));self.keys.start();self.addCleanup(self.keys.stop)

    def run_campaign(self,cli=False,**options):
        def sleep(seconds):
            self.clock.tick+=int(seconds*1e9)
            for key,host in self.hosts.hosts.items():
                if host['state']=='RUNNING':self.hosts.set_state(key,'COMPLETED',cleanup='CONFIRMED',evidence=dict(
                    target_data_complete=True,output_published=True,eod_complete=True))
        runner=AcceptanceRunner(self.suite,self.output,host_adapter=self.hosts,fixture=self.fixture,
            utc_now=self.clock.utc_now,monotonic_ns=self.clock.monotonic_ns,sleep=sleep,
            normal_only=True,normal_repetitions=getattr(self,'selection',[2,3]),**options)
        if not cli:return runner.run()
        import io
        from contextlib import redirect_stdout
        from scripts import multiserver_acceptance as entry
        output=io.StringIO()
        with patch.object(entry,'AcceptanceRunner',return_value=runner) as factory,redirect_stdout(output),patch.object(sys,'argv',
                ['multiserver_acceptance.py','--suite',str(self.campaign/'suite.json'),'--output',str(self.output),
                 '--normal-only','--normal-repetitions','2','3','--continue-packet-loss']):
            code=entry.main()
        self.assertEqual(code,2)
        self.assertEqual(factory.call_args.kwargs['normal_repetitions'],[2,3])
        self.assertTrue(factory.call_args.kwargs['continue_packet_loss'])
        return json.loads(output.getvalue())

    def test_packet_loss_continues_both_selected_rounds_and_retains_failed_results_on_resume(self):
        report=self.run_campaign(continue_packet_loss=True,cli=True)
        self.assertEqual([r['run_id'] for r in report['runs']],['p3-all-ready-2','p3-all-ready-3'])
        self.assertEqual([r['TEST_RESULT'] for r in report['runs']],['FAIL','FAIL'])
        self.assertEqual(report['TEST_RESULT'],'FAIL');self.assertTrue(report['selected_repetitions_complete'])
        self.assertFalse(report['normal_three_complete']);self.assertFalse((self.output/'p3-all-ready-1').exists())
        self.assertTrue(all(r['first_failure']['type']=='PacketLossFailure' for r in report['runs']))
        before=len(self.hosts.calls)
        self.assertEqual(self.run_campaign(continue_packet_loss=True,resume=True)['runs'],report['runs'])
        self.assertEqual(len(self.hosts.calls),before)
        with self.assertRaisesRegex(ValueError,'mode'):self.run_campaign(resume=True)
        path=self.output/'p3-all-ready-2/result.json';bad=json.loads(path.read_text())
        bad['collection']['launches'][-1]['runtime_evidence']['gpu_result']['output_eod']=False
        path.write_text(json.dumps(bad))
        with self.assertRaisesRegex(ValueError,'packet-loss'):self.run_campaign(continue_packet_loss=True,resume=True)
        self.assertEqual(len(self.hosts.calls),before)

    def test_packet_loss_without_policy_stops_at_first_selected_round(self):
        report=self.run_campaign()
        self.assertEqual(len(report['runs']),1);self.assertEqual(report['TEST_RESULT'],'FAIL')

    def test_packet_loss_with_later_worker_failure_stops(self):
        self.mutation='worker';report=self.run_campaign(continue_packet_loss=True)
        self.assertEqual(len(report['runs']),1);self.assertEqual(report['TEST_RESULT'],'HARNESS_FAIL')
        self.assertNotEqual(report['runs'][0]['first_failure']['type'],'PacketLossFailure')

    def test_packet_loss_with_cleanup_failure_stops(self):
        self.mutation='cleanup';report=self.run_campaign(continue_packet_loss=True)
        self.assertEqual(len(report['runs']),1);self.assertEqual(report['CLEANUP_RESULT'],'FAIL')
        self.assertEqual(report['TEST_RESULT'],'FAIL')

    def test_sender_failure_with_policy_stops_and_keeps_input_classification(self):
        self.mutation='sender';report=self.run_campaign(continue_packet_loss=True)
        self.assertEqual(len(report['runs']),1);self.assertEqual(report['TEST_RESULT'],'INPUT_FAIL')


class NormalOnlyPacketLossCampaignTest(unittest.TestCase):
    normal_only=True
    selection=[1,2,3]
    setUp=PacketLossCampaignTest.setUp
    run_campaign=PacketLossCampaignTest.run_campaign

    def test_declared_normal_suite_keeps_three_results_and_never_completes_full_campaign(self):
        report=self.run_campaign(continue_packet_loss=True)
        self.assertEqual([r['run_id'] for r in report['runs']],
            ['p3-all-ready-1','p3-all-ready-2','p3-all-ready-3'])
        self.assertEqual(report['TEST_RESULT'],'FAIL')
        self.assertTrue(report['selected_repetitions_complete'])
        self.assertFalse(report['full_campaign_complete'])
        self.assertEqual(report['required_cases'],['all_ready'])
        self.assertEqual(report['not_run_cases'],{name:'NOT_RUN' for name in (
            'prepare_rollback','manual_graceful','manual_force','runtime_failure','disconnect_reconnect')})
        before=len(self.hosts.calls)
        self.assertEqual(self.run_campaign(continue_packet_loss=True,resume=True)['runs'],report['runs'])
        self.assertEqual(len(self.hosts.calls),before)
        (self.output/'p3-all-ready-2/result.json').unlink()
        with self.assertRaisesRegex(ValueError,'missing.*evidence'):
            self.run_campaign(continue_packet_loss=True,resume=True)
        self.assertEqual(len(self.hosts.calls),before)


class Qths1PacketLossCampaignTest(unittest.TestCase):
    qths1_only=True
    selection=[1,2,3]
    run_campaign=PacketLossCampaignTest.run_campaign

    def setUp(self):
        PacketLossCampaignTest.setUp(self)
        previous=self.fixture.perform
        def perform(operation,context):
            result=previous(operation,context)
            if operation!='collect':return result
            for row,launch in zip(result['instances'],result['launches']):
                # Independent 60s oracle: ceil(60e6/512), 3662 full blocks + 2048 samples.
                proof=launch['runtime_evidence'];unpack=proof['unpack_result'];storage=unpack['storage']
                row.update(sender_packets=14648500,receiver_packets=14648499,unpack_packets=14648499,
                    input_bytes=60000256000,unpack_output_bytes=60000256000,expected_input_bytes=60000256000,
                    output_bytes=15000064,expected_output_bytes=15000064,expected_packets=14648500,
                    published_blocks=3663,expected_blocks=3663,
                    station_accepted_packets=[117187]+[117188]*124,station_highest_ordinals=[117187]*125)
                row['source_sample_range']['end_exclusive']=60000256
                unpack.update(expected_groups=117188,station_accepted_packets=list(row['station_accepted_packets']),
                    station_highest_ordinals=list(row['station_highest_ordinals']),emitted_bytes=60000256000)
                storage.update(payload_copy_bytes=60000251904,accepted_packets=14648499,expected_station_packets=14648500,
                    missing_station_packets=1,received_records=14648499,direct_reserved_blocks=3663,
                    direct_published_blocks=3663,emitted_blocks=3663,emitted_bytes=60000256000)
                unpack['payload_copy'].update(nt_bytes=60000251904,store_fence_count=7325)
                proof['gpu_result'].update(input_bytes=60000256000,output_bytes=15000064,published_blocks=3663)
                proof['gpu_metrics'].update(input_bytes=60000256000,output_bytes=15000064,published_blocks=3663,
                    blocks=3663,submitted_blocks=3663,completed_blocks=3663,output_staging_bytes=15000064)
                original=row['sender_stats'][0];row['sender_stats']=[]
                for index,(ids,packets,payload) in enumerate(((list(range(1000,1063)),7382844,30476380032),
                        (list(range(1063,1125)),7265656,29992627968))):
                    sender=copy.deepcopy(original)
                    sender.update(groups=117188,station_ids=ids,expected_packets=packets,expected_payload_bytes=payload)
                    sender['identity'].update(pid=201+index,pgid=201+index,sid=201+index,role='sender-'+str(index))
                    sender['stats'].update(station_ids=ids,sent_packets=packets,scheduled_packets=packets,payload_bytes=payload,
                        station_counts=[dict(station_id=station,sent_packets=117188,scheduled_packets=117188) for station in ids])
                    row['sender_stats'].append(sender)
            return result
        self.fixture.perform=perform

    def test_all_three_qths1_rounds_execute_and_keep_loss_failures_and_duration_on_resume(self):
        report=self.run_campaign(continue_packet_loss=True)
        self.assertEqual([r['run_id'] for r in report['runs']],['p3-qths1-60s-all-ready-'+str(n) for n in (1,2,3)])
        self.assertEqual([r['TEST_RESULT'] for r in report['runs']],['FAIL']*3)
        self.assertTrue(report['selected_repetitions_complete']);self.assertFalse(report['normal_three_complete'])
        self.assertEqual(report['CLEANUP_RESULT'],'PASS')
        for run in report['runs']:
            self.assertEqual(run['first_failure']['type'],'PacketLossFailure')
            self.assertEqual(run['duration']['requested_seconds'],'60')
            self.assertEqual(run['duration']['effective_seconds'],'60.000256')
            self.assertEqual(len(run['collection']['instances']),2)
        self.assertEqual({key[0] for key,_ in self.hosts.calls},{'qths1'})
        self.assertEqual(self.fixture.events.count('arm'),3);self.assertNotIn('inject',self.fixture.events)
        before=len(self.hosts.calls)
        self.assertEqual(self.run_campaign(continue_packet_loss=True,resume=True)['runs'],report['runs'])
        self.assertEqual(len(self.hosts.calls),before)

    def test_cached_qths1_duration_cannot_claim_exact_60s(self):
        report=self.run_campaign(continue_packet_loss=True)
        path=self.output/report['runs'][0]['evidence_path']
        result=json.loads(path.read_text());result['duration']['effective_seconds']='60'
        path.write_text(json.dumps(result))
        before=len(self.hosts.calls)
        with self.assertRaisesRegex(ValueError,'duration'):
            self.run_campaign(continue_packet_loss=True,resume=True)
        self.assertEqual(len(self.hosts.calls),before)

    test_packet_loss_with_cleanup_failure_stops=PacketLossCampaignTest.test_packet_loss_with_cleanup_failure_stops
    test_packet_loss_with_later_worker_failure_stops=PacketLossCampaignTest.test_packet_loss_with_later_worker_failure_stops
    test_sender_failure_with_policy_stops_and_keeps_input_classification=PacketLossCampaignTest.test_sender_failure_with_policy_stops_and_keeps_input_classification


class TransportRunnerTest(unittest.TestCase):
    setUpClass=classmethod(RunnerTest.setUpClass.__func__)
    tearDownClass=classmethod(RunnerTest.tearDownClass.__func__)
    setUp=RunnerTest.setUp
    suite=RunnerTest.suite
    sleep=RunnerTest.sleep
    runner=RunnerTest.runner
    def test_actual_transport_subprocess_and_host_journal_cleanup(self):
        self.transport_case(False)

    def test_actual_transport_failure_cleans_exact_host_journal_owners(self):
        self.transport_case(True)

    def transport_case(self,fail):
        from scripts.multiserver.transport import SSHHostAdapter
        from scripts.multiserver.host_agent import PrivateRoot, instance_key
        from scripts.multiserver.ownership import HostJournal
        from multiserver_host_test import deployment
        configs={};endpoints={}
        for server in ('node-a','node-b'):
            root=self.output.parent/server;root.mkdir(mode=0o700)
            config=deployment(root)
            config['instances']=[]
            for n in range(1,4):
                inst=next(i for i in self.bundle['instances'] if i['server_id']==server)
                resource=deployment(root)['instances'][0]['resources']
                config['instances'].append(dict(run_id='run-'+str(n),bundle_id=self.bundle['bundle_id'],
                    server_id=server,gpu_id=0,observation_sha256=inst['observation_sha256'],
                    resources=resource,bundle_path=str(self.root/'bundle')))
            path=root/'host.json';path.write_text(json.dumps(config));path.chmod(0o600)
            configs[server]=config
            endpoints[server]=dict(ssh_host=server,python_path=sys.executable,
                host_entrypoint=str(Path(__file__).resolve()),known_hosts_file='/fixed/known_hosts',deployment_path=str(path))
        adapter=SSHHostAdapter(endpoints,ssh_path='/usr/bin/ssh',timeout_seconds=3)
        original=subprocess.Popen
        def local_peer(argv,**kwargs):
            import shlex
            remote=shlex.split(argv[-1]);path=remote[remote.index('--deployment')+1]
            return original([sys.executable,'-B',str(Path(__file__).resolve()),'--host-peer',path],**kwargs)
        original_perform=self.fixture.perform
        def fixture_perform(operation,context):
            if operation=='collect':
                for server,config in configs.items():
                    installed=next(i for i in config['instances'] if i['run_id']==context['run_id'])
                    root=PrivateRoot(config['root'])
                    try:snapshot=root.read('instance-'+instance_key(installed))
                    finally:root.close()
                    self.hosts.hosts[(server,0)].update(state=snapshot['state'],generation=snapshot['owner']['generation'])
                    journal=HostJournal(Path(config['root'])/'journal.sqlite')
                    try:self.assertTrue(journal.load(snapshot['owner'])['released'])
                    finally:journal.close()
            return original_perform(operation,context)
        self.fixture.perform=fixture_perform
        self.fixture.fail_arm=fail
        runner=self.runner();runner.adapter=adapter
        with patch('scripts.multiserver.transport.subprocess.Popen',side_effect=local_peer):
            result=runner.run()
        self.assertEqual([r['TEST_RESULT'] for r in result['runs']],['HARNESS_FAIL'] if fail else ['PASS']*3)
        self.assertEqual([r['CLEANUP_RESULT'] for r in result['runs']],['PASS']*(1 if fail else 3))
        for config in configs.values():
            import sqlite3
            connection=sqlite3.connect(str(Path(config['root'])/'journal.sqlite'))
            try:
                records=[json.loads(r[0]) for r in connection.execute('SELECT document FROM owners')]
                self.assertEqual(len(records),1 if fail else 3)
                self.assertTrue(all(r['released'] for r in records))
                self.assertEqual([sum(a['command']['operation']=='start' for a in r['actions'].values()) for r in records],
                                 [0] if fail else [1]*3)
            finally:connection.close()


def host_peer(path):
    from multiserver.host_agent import HostAgent, PrivateRoot
    from multiserver.ownership import HostJournal
    config=json.loads(Path(path).read_text());command=json.load(sys.stdin)
    class Runtime:
        def state(self,owner):
            root=PrivateRoot(config['root'])
            try:return root.read('runtime-'+owner['generation'])
            finally:root.close()
        def save(self,owner,value):
            root=PrivateRoot(config['root'])
            try:root.write('runtime-'+owner['generation'],value)
            finally:root.close()
            return value
        def prepare(self,owner,bundle_path):
            return self.save(owner,dict(sequence=1,state='READY',cleanup='PENDING',evidence=dict(
                target_data_complete=False,output_published=False,eod_complete=False),error=None,outcome='APPLIED',polls=0))
        def start(self,owner,utc_start,duration_seconds):
            value=self.state(owner);value.update(sequence=value['sequence']+1,state='RUNNING')
            self.save(owner,value);return {k:v for k,v in value.items() if k!='polls'}
        def observe(self,owner):
            value=self.state(owner);value['sequence']+=1;value['polls']+=1
            if value['state']=='RUNNING' and value['polls']>=2:
                value.update(state='COMPLETED',cleanup='CONFIRMED',evidence=dict(
                    target_data_complete=True,output_published=True,eod_complete=True))
            return self.report(owner,self.save(owner,value))
        def stop(self,owner,mode,timeout_seconds):
            value=self.state(owner);value.update(sequence=value['sequence']+1,state='INTERRUPTED',cleanup='CONFIRMED')
            return self.report(owner,self.save(owner,value))
        def report(self,owner,value):
            result={k:v for k,v in value.items() if k!='polls'}
            if value['cleanup']=='CONFIRMED':
                installed=next(i for i in config['instances'] if i['run_id']==owner['run_id'])
                result['cleanup_evidence']=dict(owner=owner,resources=installed['resources'],
                    processes_gone=True,descendants_gone=True,resources_gone=True)
            return result
    runtime=Runtime();prepare=runtime.prepare
    def without_polls(*args):return {k:v for k,v in prepare(*args).items() if k!='polls'}
    runtime.prepare=without_polls
    journal=HostJournal(Path(config['root'])/'journal.sqlite')
    try:
        result=HostAgent(journal,object(),runtime,config).handle(command)
        print(json.dumps(result))
    finally:journal.close()


class SenderPeerTest(unittest.TestCase):
    def test_first_output_rejects_foreign_stale_unsafe_and_zero_proof(self):
        owner=dict(run_id='run',bundle_id='b'*64,server_id='node-a',gpu_id=0,
                   observation_sha256='c'*64,generation='current')
        directory=self.root/'proof-run';directory.mkdir(mode=0o700)
        (directory/'owner.json').write_text(json.dumps(owner))
        compiled=directory/'compiled';compiled.mkdir()
        (compiled/'validation_report.json').write_text(json.dumps(dict(config_id='a'*64,geometry_id='d'*64)))
        (compiled/'ring_plan.json').write_text(json.dumps(dict(rings=dict(
            compute=dict(key='0x1200'),output=dict(key='0x1300')))))
        fingerprint=dict(pid=123,start_ticks=99,boot_id='boot',uid=os.getuid(),pgid=123,sid=123)
        processes=[dict(owner=owner,role='gpu',process=fingerprint,state='RUNNING',returncode=None)]
        marker=directory/'gpu.first-output'
        reader=getattr(self.peer,'read_processed_output',None)
        self.assertIsNotNone(reader,'live processed-output proof reader missing')
        with patch.object(self.peer,'_read_process',return_value=fingerprint):
            self.assertIsNone(reader(owner,processes,directory)['proof'])
            good=dict(schema_version=1,pid=123,config_id='a'*64,geometry_id='d'*64,
                generation='current',input_key=0x1200,output_key=0x1300,output_bytes=64,published_blocks=1)
            for mutation in ('valid','generation','pid','config','input','output','zero','bool','blocks','extra','unsafe','reused-pid','foreign-owner','symlink','hardlink'):
                value=copy.deepcopy(good);ledger=copy.deepcopy(processes)
                if marker.exists() or marker.is_symlink():marker.unlink()
                if mutation=='generation':value['generation']='old'
                elif mutation=='pid':value['pid']=999
                elif mutation=='config':value['config_id']='f'*64
                elif mutation=='input':value['input_key']=0x1100
                elif mutation=='output':value['output_key']=0x1400
                elif mutation=='zero':value['output_bytes']=0
                elif mutation=='bool':value['output_bytes']=True
                elif mutation=='blocks':value['published_blocks']=False
                elif mutation=='extra':value['foreign']='x'
                elif mutation=='foreign-owner':ledger[0]['owner']=dict(owner,generation='old')
                marker.write_text(json.dumps(value));marker.chmod(0o600)
                if mutation=='unsafe':marker.chmod(0o644)
                if mutation in ('symlink','hardlink'):
                    target=directory/('target-'+mutation);marker.rename(target)
                    if mutation=='symlink':marker.symlink_to(target)
                    else:os.link(target,marker)
                observed=dict(fingerprint,start_ticks=100) if mutation=='reused-pid' else fingerprint
                with self.subTest(mutation=mutation),patch.object(self.peer,'_read_process',return_value=observed):
                    if mutation=='valid':
                        row=reader(owner,ledger,directory)
                        self.assertEqual(row['proof'],good)
                        self.assertEqual(row['process_identity'],dict(fingerprint,owner=owner,role='gpu'))
                    else:
                        with self.assertRaises((ValueError,OSError)):reader(owner,ledger,directory)

    def patch_fault_compiler(self,fixture):
        # The fixed peer imports the other package namespace. Patch that exact
        # class only for hardware-bound fault unit cases, not production timing.
        compiler_patch=patch.object(self.peer.PipelineRuntime,'_run_compiler',
            side_effect=lambda session,argv,timeout:fixture.compile(argv))
        compiler_patch.start();fixture.addCleanup(compiler_patch.stop)

    def setUp(self):
        import importlib.util
        path=Path(__file__).resolve().parent/'fixtures/multiserver_acceptance_peer.py'
        self.assertTrue(path.exists(),'fixed sender peer missing')
        spec=importlib.util.spec_from_file_location('acceptance_peer',str(path))
        self.peer=importlib.util.module_from_spec(spec);spec.loader.exec_module(self.peer)
        self.tmp=tempfile.TemporaryDirectory(prefix='ms-i1-peer-')
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name).resolve()
        self.binary=self.root/'fpga_sender_sim'
        self.binary.write_text('#!/usr/bin/env python3\nprint(123)\n')
        self.binary.chmod(0o700)
        config=dict(schema_version=3,source=dict(ip='127.0.0.1',port=41000),
            destination=dict(ip='127.0.0.1',port=4010,path_mtu=9000),station=dict(station_ids=[1000]),
            packet=dict(first_channel_id=100,nchan=4,npol=1,nsamp_per_packet=512,
                        component_bits=8,sample_interval_ps='1000000'),
            time=dict(reference_epoch=60,start_seconds=0,mode='PACED',start_utc='2030-01-01-00:00:00',group_count=2048),
            transmit=dict(target_gbps=0.1,batch_packets=16,payload_mode='REPEAT_TEMPLATE'),
            faults=dict(drop_groups=[],duplicate_groups=[],invalid_header_groups=[]))
        self.config_path=self.root/'sender.json';self.config_path.write_text(json.dumps(config))
        self.context=dict(identity=dict(source_revision='2b746a4',source_manifest_sha256='c'*64,build_id='fixed'),
            suite_id='suite',run_id='run',case='finite_eod',bundle_id='d'*64,
            observation=dict(utc_start='2030-01-01-00:00:00',duration_seconds='1.048576',
                             station_ids=[1000],npol=1,sample_interval_ps=1000000),
            samples_per_packet=512,destinations=[dict(server_id='host',gpu_id=0,
                match=dict(destination_ip='127.0.0.1',destination_port=4010))],assignments=[dict(server_id='host',gpu_id=0,first_channel_id=100,nchan=4)])
        sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
        self.config=dict(schema_version=1,role='sender',server_id='qtp1',root=str(self.root/'state'),
            identity=self.context['identity'],lifetime_seconds=2,binary=dict(path=str(self.binary),sha256=sha(self.binary),leaf=True),
            jobs=[dict(run_id='run',bundle_id='d'*64,server_id='host',gpu_id=0,observation_sha256='e'*64,
                       config_path=str(self.config_path),config_sha256=sha(self.config_path))])

    def test_fixed_sender_validates_allocation_and_refuses_changed_bytes_before_launch(self):
        checked=self.peer.check_sender(self.config,self.context)
        self.assertEqual(checked[0]['argv'],[str(self.binary),str(self.config_path)])
        self.config_path.write_text('{}')
        with self.assertRaises(ValueError):
            self.peer.check_sender(self.config,self.context)
        self.assertFalse((self.root/'state').exists())

    def test_wrong_destination_channel_or_start_refused(self):
        original=json.loads(self.config_path.read_text())
        for field,value in [('nchan',5),('nsamp_per_packet',1024)]:
            cfg=copy.deepcopy(original);cfg['packet'][field]=value
            self.config_path.write_text(json.dumps(cfg))
            self.config['jobs'][0]['config_sha256']=hashlib.sha256(self.config_path.read_bytes()).hexdigest()
            with self.assertRaises(ValueError):self.peer.check_sender(self.config,self.context)

    def test_runtime_failure_is_not_falsely_equated_with_sender_stop(self):
        context=dict(self.context,case='runtime_failure')
        result=self.peer.check(self.config,context)
        self.assertTrue(result['supported'])  # sender is valid, receiver must own fault

    def test_pipeline_fault_uses_only_retained_gpu_identity_and_target_owner(self):
        from multiserver_pipeline_runtime_test import RuntimeTest
        fixture=RuntimeTest(methodName='runTest')
        fixture.setUp()
        self.patch_fault_compiler(fixture)
        try:
            config=copy.deepcopy(fixture.config)
            config['runtime']['kind']='pipeline-fixture'
            config['runtime']['fault']=[dict(run_id='run',server_id='node-a',gpu_id=0,
                                           after_running_seconds=0.01,role='gpu')]
            runtime=self.peer.FaultPipelineRuntime(config,fixture.supervisor,journal=fixture.journal,
                platform=fixture.platform,utc_now=lambda:fixture.clock)
            fixture.runtime.close();fixture.runtime=runtime
            fixture.addCleanup(runtime.close)
            self.assertEqual(fixture.prepare()['state'],'READY')
            fixture.start()
            fixture.clock=datetime.datetime(2026,9,12,tzinfo=datetime.timezone.utc)+datetime.timedelta(seconds=.02)
            observed=runtime.observe(fixture.owner)
            self.assertEqual(observed['state'],'FAILED')
            import signal
            self.assertIn(('one','gpu',signal.SIGKILL),fixture.supervisor.signals)
            proof=json.loads((fixture.root/'runs/node-a-gpu0/fault.json').read_text())
            self.assertEqual(proof['owner'],fixture.owner)
            count=len(fixture.supervisor.signals)
            runtime.observe(fixture.owner)
            self.assertEqual(len(fixture.supervisor.signals),count)
        finally:
            fixture.doCleanups()

    def test_fixed_host_wrapper_enters_real_cli_and_refuses_client_overrides(self):
        from multiserver_host_test import deployment, command
        host=deployment(self.root/'host')
        host['runtime']=dict(kind='pipeline-fixture',binaries={},environment={},ipc={},
            ready_timeout_seconds=1,drain_timeout_seconds=1,poll_interval_seconds=.01,fault={})
        path=self.root/'host.json';path.write_text(json.dumps(host));path.chmod(0o600)
        peer_path=Path(self.peer.__file__)
        for payload in [command('status'),dict(command('status'),development_fixture=True),
                        dict(command('status'),deployment='/client/path')]:
            result=subprocess.run([sys.executable,'-B',str(peer_path),'--deployment',str(path)],
                input=json.dumps(payload),text=True,capture_output=True,timeout=4)
            if len(payload)==9:
                self.assertEqual(result.returncode,0,result.stderr)
                self.assertEqual(json.loads(result.stdout)['state'],'NEW')
            else:self.assertNotEqual(result.returncode,0)

    def test_negative_bundle_requires_one_declared_private_independent_deviation(self):
        from multiserver_pipeline_runtime_test import RuntimeTest
        import shutil
        fixture=RuntimeTest(methodName='runTest');fixture.setUp()
        try:
            self.assertTrue(hasattr(self.peer,'negative_fixture'),'negative bundle identity validator missing')
            baseline=fixture.bundle_path;negative=self.root/'negative'
            shutil.copytree(baseline,negative)
            selected=fixture.bundle['instances'][1]
            relative=selected['path']+'/observation.json';file=negative/relative
            original=self.peer.sha(file);file.write_bytes(file.read_bytes()+b'\n')
            installed=dict(run_id='run',bundle_id=fixture.bundle['bundle_id'],server_id='node-b',gpu_id=0,
                observation_sha256=selected['observation_sha256'],bundle_path=str(negative))
            declaration=dict(schema_version=1,run_id='run',bundle_id=fixture.bundle['bundle_id'],server_id='node-b',gpu_id=0,
                expected_error='BUNDLE_MANIFEST',baseline_manifest_sha256=self.peer.sha(baseline/'MANIFEST.sha256'),
                relative_path=relative,original_sha256=original,negative_sha256=self.peer.sha(file))
            sidecar=Path(str(negative)+'.acceptance-negative.json')
            sidecar.write_text(json.dumps(declaration));sidecar.chmod(0o600)
            context=dict(self.context,bundle_id=fixture.bundle['bundle_id'],case='prepare_rollback',
                bundle_manifest_sha256=declaration['baseline_manifest_sha256'],
                prepare_failure=dict(server_id='node-b',gpu_id=0,expected_error='BUNDLE_MANIFEST'))
            proof=self.peer.negative_fixture(installed,context,[str(baseline)])
            self.assertEqual(proof['negative_sha256'],declaration['negative_sha256'])
            self.assertEqual(self.peer.sha(baseline/relative),original)
            sidecar.write_text(json.dumps(dict(declaration,gpu_id=False)))
            with self.assertRaises(ValueError):self.peer.negative_fixture(installed,context,[str(baseline)])
            sidecar.write_text(json.dumps(declaration))
            other=negative/'global-observation.json';before=other.read_bytes();other.write_bytes(before+b'\n')
            with self.assertRaises(ValueError):self.peer.negative_fixture(installed,context,[str(baseline)])
            other.write_bytes(before)
            file.rename(negative/'moved')
            file.symlink_to(negative/'moved')
            with self.assertRaises(ValueError):self.peer.negative_fixture(installed,context,[str(baseline)])
            file.unlink();(negative/'moved').rename(file)
            os.link(str(file),str(self.root/'shared-modified-file'))
            with self.assertRaises(ValueError):self.peer.negative_fixture(installed,context,[str(baseline)])
            sidecar.unlink()
            with self.assertRaises(ValueError):self.peer.negative_fixture(installed,context,[str(baseline)])
        finally:fixture.doCleanups()

    def test_three_real_controller_host_runtime_prepare_rollbacks_have_allocation_and_reap_proof(self):
        self.real_controller_prepare_rollback()

    def test_prepare_rollback_compiler_deadline_reaps_and_stops_before_negative_target(self):
        self.real_controller_prepare_rollback(compiler_delay=3)

    def real_controller_prepare_rollback(self,compiler_delay=0):
        from multiserver_pipeline_runtime_test import RuntimeTest, FakeSupervisor, FakePlatform, local_retained_supervisor
        from scripts.multiserver.host_agent import HostAgent
        from scripts.multiserver.pipeline_runtime import PipelineRuntime
        import shutil
        fixture=RuntimeTest(methodName='runTest');fixture.setUp()
        try:
            peer_owner,_=fixture.add_peer()
            templates=[fixture.journal.load(owner)['resources'] for owner in (fixture.owner,peer_owner)]
            for owner,resources in zip((fixture.owner,peer_owner),templates):
                fixture.journal.release(owner,dict(owner=owner,resources=resources,processes_gone=True,
                    descendants_gone=True,resources_gone=True))
            config=copy.deepcopy(fixture.config);config['instances']=[]
            suite=RunnerTest.suite(self,'prepare_rollback')
            # Reuse the bounded suite shape with this test's real, per-run bundles.
            suite['identity']=self.context['identity']
            profiles_path=fixture.root/'peer-inputs/deployments.json'
            for number,item in enumerate(suite['cases'][0]['repetitions'],1):
                profiles=json.loads(profiles_path.read_text())
                profiles['profiles']['example-node-a-gpu0']['cpu']['unpack']=[1,6]
                for index,profile in enumerate(profiles['profiles'].values()):
                    profile['paths']['run_dir']='runs/rollback-{}-gpu{}'.format(number,index)
                profiles_path.write_text(json.dumps(profiles))
                good=fixture.root/('rollback-bundle-'+str(number))
                bundle=build_bundle(fixture.root/'peer-inputs/global.json',profiles_path,good,
                    inventory_path=fixture.root/'peer-inputs/inventory.json')
                bad=fixture.root/('negative-bundle-'+str(number));shutil.copytree(good,bad)
                relative=bundle['instances'][1]['path']+'/observation.json'
                changed=bad/relative;original=self.peer.sha(changed);changed.write_bytes(changed.read_bytes()+b'\n')
                sidecar=Path(str(bad)+'.acceptance-negative.json')
                sidecar.write_text(json.dumps(dict(schema_version=1,run_id=item['run_id'],bundle_id=bundle['bundle_id'],
                    server_id='node-a',gpu_id=1,expected_error='BUNDLE_MANIFEST',
                    baseline_manifest_sha256=self.peer.sha(good/'MANIFEST.sha256'),relative_path=relative,
                    original_sha256=original,negative_sha256=self.peer.sha(changed))))
                sidecar.chmod(0o600)
                item.update(bundle_path=str(good),global_path=str(good/'global-observation.json'),
                    prepare_failure=dict(server_id='node-a',gpu_id=1,expected_error='BUNDLE_MANIFEST'))
                for index,instance in enumerate(bundle['instances']):
                    resources=copy.deepcopy(templates[index])
                    resources['run_dir']=str(fixture.root/instance['deployment']['paths']['run_dir'])
                    config['instances'].append(dict(run_id=item['run_id'],bundle_id=bundle['bundle_id'],
                        server_id='node-a',gpu_id=index,observation_sha256=instance['observation_sha256'],
                        bundle_path=str(good if index==0 else bad),resources=resources))
            base=fixture.root
            fixture.resolver_patch.stop()
            stub=base/'finite-compiler'
            tests_path=str(Path(__file__).resolve().parent)
            repository=str(Path(__file__).resolve().parents[1])
            stub.write_text('#!'+str(Path(sys.executable).resolve())+'\n'+
                'import sys\n'+
                ('import time;time.sleep('+str(compiler_delay)+')\n' if compiler_delay else '')+
                'sys.path.insert(0, '+repr(repository)+')\n'+
                'sys.path.insert(0, '+repr(tests_path)+')\n'+
                'from multiserver_pipeline_runtime_test import RuntimeTest\n'+
                'result=RuntimeTest.compile(None,sys.argv)\n'+
                'sys.stdout.write(result.stdout)\n'+
                'sys.exit(result.returncode)\n')
            stub.chmod(0o700)
            config['runtime']['binaries']['compiler']=dict(path=str(stub),sha256=self.peer.sha(stub),leaf=True)
            # A local finite child needs a realistic test deadline; product
            # defaults and failure behavior remain untouched.
            config['runtime']['ready_timeout_seconds']=2
            retained_context=local_retained_supervisor(base/'processes')
            retained=retained_context.__enter__()
            fixture.addCleanup(retained_context.__exit__,None,None,None)
            class Supervisor(FakeSupervisor):
                def __init__(inner):
                    super(Supervisor,inner).__init__()
                    inner.retained_compiler=retained
                def persist(inner):
                    for (generation,role),report in inner.reports.items():
                        directory=base/'processes'/(generation+'-'+role);directory.mkdir(parents=True,exist_ok=True)
                        identity=report['identity']
                        process={k:v for k,v in identity.items() if k not in ('owner','role')}
                        (directory/'launch.json').write_text(json.dumps(dict(version=1,owner=identity['owner'],role=role,
                            argv=['/fixed/test-binary'],cwd=str(base),env={},state=report['state'],
                            process=process,returncode=report['returncode'],error=None)))
                def launch(inner,*args):
                    if args[1]=='compiler':
                        owner,role,argv,cwd,env=args
                        # Exercise real retained supervision without macOS
                        # sandbox shebang startup delay on a fresh script.
                        return retained.launch(owner,role,[str(Path(sys.executable).resolve()),'-B']+argv,cwd,env)
                    result=super(Supervisor,inner).launch(*args);inner.persist();return result
                def inspect(inner,*args):
                    if args[0]['role']=='compiler':return retained.inspect(*args)
                    result=super(Supervisor,inner).inspect(*args);inner.persist();return result
                def signal(inner,*args):
                    if args[0]['role']=='compiler':return retained.signal(*args)
                    result=super(Supervisor,inner).signal(*args);inner.persist();return result
                def wait(inner,*args):
                    if args[0]['role']=='compiler':return retained.wait(*args)
                    return super(Supervisor,inner).wait(*args)
            class Platform(FakePlatform):
                def capture_ring(inner,ring,report,footprint):
                    token=super(Platform,inner).capture_ring(ring,report,footprint)
                    token['objects']=[dict(kind=o['kind'],metadata=dict(key=o['key'],
                        object_id=index,cpid=report['identity']['pid'])) for index,o in enumerate(footprint)]
                    return token
            supervisor=Supervisor();platform=Platform()
            config.update(root=str(base),stop_timeout_seconds=.03,request_timeout_seconds=.1)
            runtime=PipelineRuntime(config,supervisor,journal=fixture.journal,platform=platform,utc_now=lambda:fixture.clock)
            fixture.runtime.close();fixture.addCleanup(runtime.close)
            agent=HostAgent(fixture.journal,supervisor,runtime,config)
            deployment_path=base/'host-deployment.json';deployment_path.write_text(json.dumps(config));deployment_path.chmod(0o600)
            audit=dict(schema_version=1,role='receiver',server_id='receiver',root=str(base/'audits'),
                identity=suite['identity'],host_deployment_path=str(deployment_path),host_deployment_sha256=self.peer.sha(deployment_path))
            peer=self.peer
            class Hosts:
                def send(inner,key,command):return agent.handle(command)
            class RollbackFixture:
                def perform(inner,operation,context):
                    if operation=='check':
                        checked=peer.check(audit,context)
                        return dict(identity=context['identity'],supported=True,
                            negative_fixtures=[checked['negative_fixture']])
                    if operation=='retire':
                        runtime.close();return dict(identity=context['identity'],host_supervisors_gone=True)
                    with patch.object(peer.LinuxPlatform,'_objects',return_value={}):
                        result=peer.receiver_collect(audit,context,cleanup=operation=='cleanup')
                    return dict(result,identity=context['identity'])
            runner=AcceptanceRunner(suite,base/'campaign',host_adapter=Hosts(),fixture=RollbackFixture(),
                utc_now=lambda:fixture.clock)
            report=runner.run()
            compiler_launches=[json.loads(path.read_text()) for path in (base/'processes').glob('*/launch.json')
                               if json.loads(path.read_text())['role']=='compiler']
            self.assertTrue(compiler_launches)
            for launch in compiler_launches:
                self.assertEqual(launch['argv'][:3],[str(Path(sys.executable).resolve()),'-B',str(stub)])
            if compiler_delay:
                self.assertEqual(len(report['runs']),1)
                first=report['runs'][0]
                self.assertEqual(first['TEST_RESULT'],'FAIL')
                self.assertEqual(first['CLEANUP_RESULT'],'PASS')
                self.assertIn('COMPILER_TIMEOUT',first['final_status']['instances'][0]['errors'][0])
                self.assertEqual(first['final_status']['instances'][1]['state'],'NEW')
                self.assertEqual([entry['instance'] for entry in runner._host_trace
                    if entry['command']['operation']=='prepare'],[['node-a',0]])
                self.assertEqual([(launch['state'],launch['returncode']) for launch in compiler_launches],[('EXITED',-9)])
                self.assertEqual(platform.owned,[])
                self.assertEqual(platform.removed,[])
                return
            self.assertEqual([r['TEST_RESULT'] for r in report['runs']],['PASS']*3,
                             [(r['first_failure'],r['final_status']) for r in report['runs']])
            self.assertEqual([r['CLEANUP_RESULT'] for r in report['runs']],['PASS']*3)
            self.assertEqual(len(platform.owned),9)
            self.assertEqual(len(platform.removed),9)
            compiler_pids={next(p for p in run['collection']['launches'][0]['processes']
                                if p['role']=='compiler')['process']['pid'] for run in report['runs']}
            children=list(supervisor.retained_compiler._children.values())
            self.assertEqual({child.pid for child in children},compiler_pids)
            self.assertEqual([child.returncode for child in children],[0,0,0])
            validator=AcceptanceRunner(suite,base/'validation-only',host_adapter=Hosts(),fixture=RollbackFixture())
            first=report['runs'][0]
            trace=[json.loads(line) for line in (base/'campaign/run-1/events.jsonl').read_text().splitlines()]
            validator._host_trace=[{k:e[k] for k in ('instance','command','report')}
                                   for e in trace if e['event']=='host_report']
            ready=validator._verify_rollback_history(suite['cases'][0]['repetitions'][0]['prepare_failure'])
            compiled=copy.deepcopy(first['collection'])
            compiled_owner=next(r for r in compiled['launches'] if r['gpu_id']==0)
            self.assertEqual(len(compiled_owner['processes']),8)
            validator._verify_rollback_resources(ready,compiled)
            for failure in ('missing','running','nonzero','duplicate','foreign-role','foreign-owner','reused-identity'):
                broken=copy.deepcopy(compiled)
                row=next(r for r in broken['launches'] if r['gpu_id']==0)
                candidate=next(p for p in row['processes'] if p['role']=='compiler')
                if failure=='missing':row['processes'].remove(candidate)
                elif failure=='running':candidate.update(state='RUNNING',returncode=None)
                elif failure=='nonzero':candidate['returncode']=7
                elif failure=='duplicate':row['processes'].append(copy.deepcopy(candidate))
                elif failure=='foreign-role':candidate['role']='unknown-helper'
                elif failure=='foreign-owner':candidate['owner']=dict(candidate['owner'],generation='foreign')
                else:candidate['process']=copy.deepcopy(next(p for p in row['processes'] if p['role']!='compiler')['process'])
                with self.subTest(compiler=failure),self.assertRaises(ValueError):
                    validator._verify_rollback_resources(ready,broken)
            for field in ('processes','ring_tokens','ipc_absent','claim'):
                broken=copy.deepcopy(first['collection'])
                row=next(r for r in broken['launches'] if r['gpu_id']==0)
                row.pop(field)
                with self.subTest(missing=field),self.assertRaises(ValueError):
                    validator._verify_rollback_resources(ready,broken)
            validator._host_trace=[e for e in validator._host_trace if e['command']['operation']!='stop']
            with self.assertRaises(ValueError):
                validator._verify_rollback_history(suite['cases'][0]['repetitions'][0]['prepare_failure'])
            audit_path=next(Path(a['path']) for a in first['collection']['artifacts']
                            if Path(a['path']).name.startswith('collect-'))
            context=json.loads(audit_path.read_text())['context']
            changed=Path(first['negative_fixture']['negative_root'])/first['negative_fixture']['relative_path']
            changed.write_bytes(changed.read_bytes()+b'additional undeclared change\n')
            with patch.object(peer.LinuxPlatform,'_objects',return_value={}),self.assertRaises(ValueError):
                peer.receiver_collect(audit,context)
        except BaseException as error:
            # Keep the first failing host/compiler/cleanup record before the
            # fixture's TemporaryDirectory cleanup removes the original tree.
            retained_root=Path(__file__).resolve().parents[1]/'.superpowers/sdd/2026-09-12-multi-server-control-roadmap'
            retained_root.mkdir(parents=True,exist_ok=True)
            evidence=Path(tempfile.mkdtemp(prefix='rollback-failure-',dir=str(retained_root)))
            shutil.copytree(fixture.root,evidence/'fixture')
            (evidence/'failure.json').write_text(json.dumps(dict(test=self.id(),error=repr(error),
                source_root=str(fixture.root),report=locals().get('report'),
                host_trace=locals().get('runner')._host_trace if 'runner' in locals() else [],
                cleanup=dict(owned=locals().get('platform').owned if 'platform' in locals() else [],
                             removed=locals().get('platform').removed if 'platform' in locals() else [])),
                sort_keys=True,indent=2))
            print('ROLLBACK_FAILURE_EVIDENCE='+str(evidence),file=sys.stderr)
            raise
        finally:fixture.doCleanups()

    def test_paced_sender_budget_must_fit_original_data_interval(self):
        cfg=json.loads(self.config_path.read_text());cfg['transmit']['target_gbps']=0.001
        self.config_path.write_text(json.dumps(cfg))
        self.config['jobs'][0]['config_sha256']=hashlib.sha256(self.config_path.read_bytes()).hexdigest()
        with self.assertRaises(ValueError):self.peer.check_sender(self.config,self.context)

    def receiver_fixture(self):
        from multiserver_host_test import deployment, command
        from multiserver.host_agent import HostAgent, PrivateRoot, instance_key
        from multiserver.ownership import HostJournal
        root=self.root/'receiver';root.mkdir(mode=0o700)
        host=deployment(root);installed=host['instances'][0]
        installed.update(bundle_id='d'*64)
        cmd=command();cmd.update({k:installed[k] for k in ('run_id','bundle_id','server_id','gpu_id','observation_sha256')})
        snapshot=HostAgent._initial(cmd);owner=snapshot['owner']
        snapshot.update(state='COMPLETED',cleanup='CONFIRMED')
        private=PrivateRoot(str(root))
        try:private.write('instance-'+instance_key(installed),snapshot)
        finally:private.close()
        journal=HostJournal(root/'journal.sqlite')
        try:
            journal.claim(owner,installed['resources'])
            journal.release(owner,dict(owner=owner,resources=installed['resources'],processes_gone=True,
                                       descendants_gone=True,resources_gone=True))
        finally:journal.close()
        directory=Path(installed['resources']['run_dir']);(directory/'compiled').mkdir(parents=True)
        ids=dict(config_id='a'*64,geometry_id='b'*64)
        records={'receiver':dict(pid=100,committed_bytes=128,eod=True),
                 'unpack':dict(pid=101,station_accepted_packets=[2],emitted_bytes=256,eod=True),
                 'gpu':dict(pid=102,input_bytes=256,output_bytes=128,published_blocks=2,output_eod=True)}
        for role,value in records.items():
            (directory/(role+'.result')).write_text(json.dumps(dict(ids,**value)))
            proc=root/'processes'/role;proc.mkdir(parents=True)
            (proc/'launch.json').write_text(json.dumps(dict(owner=owner,role=role,state='EXITED',returncode=0,
                                                           process=dict(pid=value['pid'],start_ticks=10,boot_id='test-boot',
                                                               uid=os.getuid(),pgid=value['pid'],sid=value['pid']))))
        (directory/'compiled/validation_report.json').write_text(json.dumps(dict(ids,derived=dict(raw_record_bytes=64,expected_groups=2))))
        (directory/'compiled/ring_plan.json').write_text(json.dumps(dict(rings=dict(
            compute=dict(block_bytes=128),output=dict(block_bytes=64)))))
        path=self.root/'host-audit.json';path.write_text(json.dumps(host));path.chmod(0o600)
        config=dict(schema_version=1,role='receiver',server_id='host',root=str(self.root/'audits'),identity=self.context['identity'],
                    host_deployment_path=str(path),host_deployment_sha256=hashlib.sha256(path.read_bytes()).hexdigest())
        return config,dict(self.context,samples_per_block=512),directory

    def test_receiver_audit_reads_exact_product_identity_and_checks_actual_residue(self):
        config,context,directory=self.receiver_fixture()
        journal=directory.parent/'journal.sqlite'
        before=journal.read_bytes()
        result=self.peer.receiver_collect(config,context)
        self.assertEqual(result['instances'][0]['receiver_packets'],2)
        self.assertEqual(journal.read_bytes(),before)
        with patch.object(self.peer.LinuxPlatform,'_objects',return_value={}):
            self.assertTrue(self.peer.receiver_collect(config,context,True)['resources_gone'])
        value=json.loads((directory/'gpu.result').read_text());value['pid']=999
        (directory/'gpu.result').write_text(json.dumps(value))
        with self.assertRaises(ValueError):self.peer.receiver_collect(config,context)

    def test_receiver_collection_retains_observed_station_tail_and_original_artifact_identity(self):
        config,context,directory=self.receiver_fixture()
        path=directory/'unpack.result';unpack=json.loads(path.read_text())
        unpack.update(station_ids=[1000],station_highest_ordinals=[1])
        path.write_text(json.dumps(unpack))
        row=self.peer.receiver_collect(config,context)['instances'][0]
        self.assertEqual(row.get('station_ids'),[1000])
        self.assertEqual(row.get('station_accepted_packets'),[2])
        self.assertEqual(row.get('station_highest_ordinals'),[1])
        self.assertEqual(row.get('source_sample_range'),dict(begin=0,end_exclusive=1024,
            basis='inferred_from_observed_highest',utc_start=context['observation']['utc_start'],
            sample_interval_ps=1000000))
        self.assertEqual(row.get('unpack_result_artifact'),dict(path=str(path),sha256=hashlib.sha256(path.read_bytes()).hexdigest()))

    def test_receiver_collector_reads_and_validates_fixed_fault_against_gpu_ledger(self):
        config,context,directory=self.receiver_fixture()
        path=Path(config['host_deployment_path']);host=json.loads(path.read_text())
        host['runtime']=dict(kind='pipeline-fixture',fault=[dict(run_id='run',server_id='host',gpu_id=0,
            after_running_seconds=.01,role='gpu')])
        path.write_text(json.dumps(host));config['host_deployment_sha256']=self.peer.sha(path)
        private=self.peer.PrivateRoot(host['root'])
        installed=host['instances'][0];name='instance-'+self.peer.instance_key(installed)
        try:
            snapshot=private.read(name);snapshot['state']='FAILED';private.write(name,snapshot)
        finally:private.close()
        owner=snapshot['owner'];ledger=Path(host['root'])/'processes/gpu/launch.json'
        process=json.loads(ledger.read_text());process['returncode']=-9;ledger.write_text(json.dumps(process))
        proof=dict(owner=owner,identity=dict(process['process'],owner=owner,role='gpu'),role='gpu',signal='SIGKILL')
        fault=directory/'fault.json';fault.write_text(json.dumps(proof))
        context.update(case='runtime_failure',target=['uninstalled-client-target',99])
        result=self.peer.receiver_collect(config,context)
        self.assertIn('fault_records',result)
        self.assertEqual(result['fault_records'][0]['proof'],proof)
        self.assertEqual(result['fault_records'][0]['artifact']['sha256'],self.peer.sha(fault))
        self.assertEqual(result['fault_targets'][0]['binding']['server_id'],'host')
        self.assertEqual(result['fault_targets'][0]['binding']['gpu_id'],0)
        for field,value in [('owner',dict(owner,generation='foreign')),('role','receiver'),('signal','SIGTERM'),
                            ('identity',dict(proof['identity'],pid=999))]:
            fault.write_text(json.dumps(dict(proof,**{field:value})))
            with self.subTest(field=field),self.assertRaises(ValueError):self.peer.receiver_collect(config,context)
        with patch.object(self.peer.LinuxPlatform,'_objects',return_value={}):
            self.assertTrue(self.peer.receiver_collect(config,context,True)['resources_gone'])
        fault.write_text(json.dumps(proof));process['returncode']=7;ledger.write_text(json.dumps(process))
        with self.assertRaises(ValueError):self.peer.receiver_collect(config,context)
        fault.unlink()
        with self.assertRaises(ValueError):self.peer.receiver_collect(config,context)

    def test_fault_schema_refuses_invalid_targets_and_delay_before_effects(self):
        from multiserver_pipeline_runtime_test import RuntimeTest
        fixture=RuntimeTest(methodName='runTest');fixture.setUp()
        try:
            config=copy.deepcopy(fixture.config);config['runtime']['kind']='pipeline-fixture'
            fault=dict(run_id='run',server_id='node-a',gpu_id=0,after_running_seconds=.01,role='gpu')
            values=[[],[fault]*4,[fault,fault],fault,[dict(fault,run_id='absent')]]
            values += [[dict(fault,after_running_seconds=v)] for v in (True,float('nan'),float('inf'),-.1,2.0)]
            for value in values:
                with self.subTest(fault=value),self.assertRaises(ValueError):
                    self.peer.FaultPipelineRuntime(dict(config,runtime=dict(config['runtime'],fault=value)),
                        fixture.supervisor,journal=fixture.journal,platform=fixture.platform)
            self.assertEqual(fixture.supervisor.launches,[])
        finally:fixture.doCleanups()

    def test_fixed_fault_does_not_stop_samehost_healthy_gpu(self):
        from multiserver_pipeline_runtime_test import RuntimeTest
        fixture=RuntimeTest(methodName='runTest');fixture.setUp()
        self.patch_fault_compiler(fixture)
        try:
            owner,path=fixture.add_peer()
            config=copy.deepcopy(fixture.runtime.config);config['runtime']['kind']='pipeline-fixture'
            config['runtime']['fault']=[dict(run_id='run',server_id='node-a',gpu_id=0,after_running_seconds=.01,role='gpu')]
            runtime=self.peer.FaultPipelineRuntime(config,fixture.supervisor,journal=fixture.journal,
                platform=fixture.platform,utc_now=lambda:fixture.clock)
            fixture.runtime.close();fixture.runtime=runtime;fixture.addCleanup(runtime.close)
            self.assertEqual(fixture.prepare()['state'],'READY')
            self.assertEqual(runtime.prepare(owner,str(path))['state'],'READY')
            fixture.start();runtime.start(owner,'2026-09-12-00:00:00','1.048576')
            fixture.clock=datetime.datetime(2026,9,12,tzinfo=datetime.timezone.utc)+datetime.timedelta(seconds=.02)
            self.assertEqual(runtime.observe(fixture.owner)['state'],'FAILED')
            self.assertEqual(runtime.observe(owner)['state'],'RUNNING')
            self.assertFalse(any(generation=='two' for generation,_,_ in fixture.supervisor.signals))
        finally:fixture.doCleanups()

    def test_three_failure_lifecycles_reuse_one_journal_and_runtime_after_release(self):
        from multiserver_pipeline_runtime_test import RuntimeTest
        from scripts.multiserver.host_agent import HostAgent
        fixture=RuntimeTest(methodName='runTest');fixture.setUp()
        self.patch_fault_compiler(fixture)
        try:
            fixture.journal.release(fixture.owner,dict(owner=fixture.owner,resources=fixture.resources,
                processes_gone=True,descendants_gone=True,resources_gone=True))
            config=copy.deepcopy(fixture.config);config['runtime']['kind']='pipeline-fixture'
            config['runtime']['fault']=[];config['instances']=[]
            for n in range(1,4):
                deployments_path=fixture.root/'inputs/deployments.json'
                profiles=json.loads(deployments_path.read_text())
                profiles['profiles']['example-node-a-gpu0']['paths']['run_dir']='runs/fault-'+str(n)
                deployments_path.write_text(json.dumps(profiles))
                path=fixture.root/('fault-bundle-'+str(n))
                bundle=build_bundle(fixture.root/'inputs/global.json',deployments_path,path,
                    inventory_path=fixture.root/'inputs/inventory.json')
                instance=bundle['instances'][0]
                resources=copy.deepcopy(fixture.resources);resources['run_dir']=str(fixture.root/('runs/fault-'+str(n)))
                installed=dict(run_id='run-'+str(n),bundle_id=bundle['bundle_id'],server_id='node-a',gpu_id=0,
                    observation_sha256=instance['observation_sha256'],bundle_path=str(path),resources=resources)
                config['instances'].append(installed)
                config['runtime']['fault'].append(dict(run_id=installed['run_id'],server_id='node-a',gpu_id=0,
                    after_running_seconds=.01,role='gpu'))
            config.update(root=str(fixture.root),stop_timeout_seconds=.03,request_timeout_seconds=.1)
            runtime=self.peer.FaultPipelineRuntime(config,fixture.supervisor,journal=fixture.journal,
                platform=fixture.platform,utc_now=lambda:fixture.clock)
            fixture.runtime.close();fixture.addCleanup(runtime.close)
            agent=HostAgent(fixture.journal,fixture.supervisor,runtime,config)
            for installed in config['instances']:
                fixture.clock=datetime.datetime(2026,9,11,tzinfo=datetime.timezone.utc)
                binding={k:installed[k] for k in ('run_id','bundle_id','server_id','gpu_id','observation_sha256')}
                prepared=agent.handle(dict(binding,operation='prepare',action_id=installed['run_id']+'-p',expected_generation=None))
                self.assertEqual(prepared['state'],'READY',prepared)
                generation=prepared['generation']
                agent.handle(dict(binding,operation='start',action_id=installed['run_id']+'-s',expected_generation=generation,
                    utc_start='2026-09-12-00:00:00',duration_seconds='1.048576'))
                fixture.clock=datetime.datetime(2026,9,12,tzinfo=datetime.timezone.utc)+datetime.timedelta(seconds=.02)
                observed=agent.handle(dict(binding,operation='status',action_id='query',expected_generation=generation,pending_action_ids=[]))
                self.assertEqual((observed['state'],observed['cleanup']),('FAILED','CONFIRMED'))
                self.assertTrue(fixture.journal.load(dict(binding,generation=generation))['released'])
        finally:fixture.doCleanups()

    def test_three_trusted_fault_targets_share_one_runtime_without_config_replacement(self):
        from multiserver_pipeline_runtime_test import RuntimeTest
        fixture=RuntimeTest(methodName='runTest');fixture.setUp()
        try:
            config=copy.deepcopy(fixture.config)
            config['runtime']['kind']='pipeline-fixture'
            config['runtime']['fault']=[]
            original=copy.deepcopy(config['instances'][0])
            config['instances']=[]
            for n in range(1,4):
                installed=dict(original,run_id='run-'+str(n));config['instances'].append(installed)
                config['runtime']['fault'].append(dict(run_id=installed['run_id'],server_id='node-a',gpu_id=0,
                    after_running_seconds=.01,role='gpu'))
            runtime=self.peer.FaultPipelineRuntime(config,fixture.supervisor,journal=fixture.journal,
                platform=fixture.platform,utc_now=lambda:fixture.clock)
            try:
                for n in range(1,4):self.assertTrue(runtime._target(dict(fixture.owner,run_id='run-'+str(n))))
                self.assertFalse(runtime._target(dict(fixture.owner,run_id='healthy-run')))
            finally:runtime.close()
        finally:fixture.doCleanups()

    def test_real_host_factory_constructs_only_fixed_fault_runtime(self):
        from multiserver_pipeline_runtime_test import RuntimeTest
        from multiserver_host import build_runtime
        fixture=RuntimeTest(methodName='runTest');fixture.setUp()
        try:
            config=copy.deepcopy(fixture.config)
            config['runtime']['binaries']['gpu_probe']=copy.deepcopy(config['runtime']['binaries']['compiler'])
            config['runtime']['kind']='pipeline-fixture'
            config['runtime']['fault']=[dict(run_id='run',server_id='node-a',gpu_id=0,
                                           after_running_seconds=.01,role='gpu')]
            with self.assertRaises(ValueError):build_runtime(config,fixture.supervisor,journal=fixture.journal)
            runtime=build_runtime(config,fixture.supervisor,True,journal=fixture.journal)
            try:self.assertEqual(type(runtime).__name__,'FaultPipelineRuntime')
            finally:runtime.close()
        finally:fixture.doCleanups()

    def test_real_peer_fixture_inject_dispatches_both_roles_without_sender_effects(self):
        from scripts.multiserver_acceptance import PeerFixture
        from scripts.multiserver.transport import SSHHostAdapter
        receiver,context,_=self.receiver_fixture()
        host_path=Path(receiver['host_deployment_path'])
        host=json.loads(host_path.read_text())
        host['runtime']=dict(kind='pipeline-fixture',fault=[dict(
            run_id='run',server_id='host',gpu_id=0,after_running_seconds=.01,role='gpu')])
        host_path.write_text(json.dumps(host))
        receiver['host_deployment_sha256']=hashlib.sha256(host_path.read_bytes()).hexdigest()
        paths={}
        for name,config in [('sender',self.config),('receiver',receiver)]:
            path=self.root/(name+'-peer.json')
            path.write_text(json.dumps(config));path.chmod(0o600)
            paths[name]=path
        endpoints={name:dict(ssh_host=name,python_path=sys.executable,
            host_entrypoint=str(self.peer.__file__),known_hosts_file='/fixed/known_hosts',
            deployment_path=str(path)) for name,path in paths.items()}
        fixture=PeerFixture(dict(fixture_endpoints=endpoints,ssh_path='/usr/bin/ssh',transport_timeout_seconds=3))
        # The receiver peer ID is deployment-selected; use the actual configured IDs.
        sender=json.loads(paths['sender'].read_text());sender['server_id']='sender'
        paths['sender'].write_text(json.dumps(sender))
        receiver['server_id']='receiver';paths['receiver'].write_text(json.dumps(receiver))
        context.update(case='runtime_failure',target=['uninstalled-client-target',99])
        original=subprocess.Popen
        def local_peer(argv,**kwargs):
            import shlex
            remote=shlex.split(argv[-1])
            return original(remote,**kwargs)
        before=host_path.read_bytes()
        with patch('scripts.multiserver.transport.subprocess.Popen',side_effect=local_peer):
            checked=fixture.perform('check',context)
            result=fixture.perform('inject',context)
        self.assertEqual(len(checked['fault_targets']),1)
        self.assertEqual(checked['fault_targets'][0]['binding']['server_id'],'host')
        self.assertEqual(checked['fault_targets'][0]['binding']['gpu_id'],0)
        self.assertTrue(result['applied'])
        self.assertFalse(Path(self.config['root']).exists())
        self.assertEqual(host_path.read_bytes(),before)

    def test_retained_supervisor_exact_stop_and_reap(self):
        from multiserver_pipeline_runtime_test import FakeSupervisor
        supervisor=FakeSupervisor()
        session=self.peer.SenderSession(self.config,self.context,supervisor)
        session.arm()
        self.assertEqual(supervisor.launches[0][2],[str(self.binary),str(self.config_path)])
        result=session.cleanup()
        self.assertTrue(result['sender_processes_gone'])
        self.assertEqual(supervisor.signals[0][1],'sender-0')
        session.arm()  # permanent deduplication after cleanup
        self.assertEqual(len(supervisor.launches),1)

    def test_sender_daemon_first_nonzero_exit_immediately_reaps_live_peer(self):
        from multiserver_pipeline_runtime_test import FakeSupervisor
        config=copy.deepcopy(self.config);config['jobs'].append(copy.deepcopy(config['jobs'][0]))
        class Supervisor(FakeSupervisor):
            def launch(inner,*args):
                report=super(Supervisor,inner).launch(*args)
                if args[1]=='sender-0':
                    inner.reports[(report['identity']['owner']['generation'],'sender-0')].update(state='EXITED',returncode=7)
                return report
            def close(inner):
                if any(r['state']=='RUNNING' for r in inner.reports.values()):
                    raise AssertionError('unreaped sender child')
        Path(config['root']).mkdir(mode=0o700)
        supervisor=Supervisor();private=self.peer.PrivateRoot(self.peer.sender_root(config,self.context))
        try:private.write('launch.json',dict(config=config,context=self.context,token='fixed'))
        finally:private.close()
        with patch.object(self.peer,'ProcessSupervisor',return_value=supervisor), \
             patch.object(self.peer,'_read_process',return_value={'pid':123}), \
             patch.object(self.peer.time,'sleep',side_effect=AssertionError('waited despite failed station')):
            self.peer.sender_daemon(config,self.context,'fixed')
        self.assertTrue(any(role=='sender-1' for _,role,_ in supervisor.signals))

    @unittest.skipUnless(sys.platform=='linux','detached peer lifecycle requires Linux /proc')
    def test_real_sender_daemon_reconnect_does_not_launch_twice_and_retires(self):
        utc=datetime.datetime.now(datetime.timezone.utc)+datetime.timedelta(seconds=3)
        utc=utc.replace(microsecond=0)
        context=copy.deepcopy(self.context);context['observation']['utc_start']=utc.strftime('%Y-%m-%d-%H:%M:%S')
        cfg=json.loads(self.config_path.read_text());cfg['time']['start_utc']=context['observation']['utc_start']
        epoch_start=utc.replace(month=1 if utc.month<=6 else 7,day=1,hour=0,minute=0,second=0)
        cfg['time'].update(reference_epoch=(utc.year-2000)*2+(utc.month>6),start_seconds=int((utc-epoch_start).total_seconds()))
        self.config_path.write_text(json.dumps(cfg));self.config['jobs'][0]['config_sha256']=hashlib.sha256(self.config_path.read_bytes()).hexdigest()
        self.binary.write_text('#!/usr/bin/python3\nimport json\nprint(json.dumps({"sent_packets":2048}))\n')
        self.config['binary']['sha256']=hashlib.sha256(self.binary.read_bytes()).hexdigest()
        self.config['lifetime_seconds']=10
        path=self.root/'peer.json';path.write_text(json.dumps(self.config));path.chmod(0o600)
        def call(operation):
            command=dict(schema_version=1,operation=operation,server_id='qtp1',gpu_id=0,context=context)
            result=subprocess.run([sys.executable,'-B',str(self.peer.__file__),'--deployment',str(path)],
                input=json.dumps(command),capture_output=True,text=True,timeout=15)
            self.assertEqual(result.returncode,0,result.stderr)
            return json.loads(result.stdout)
        call('arm');first=call('collect')['senders'][0]['identity']
        call('arm');second=call('collect')['senders'][0]['identity']
        self.assertEqual(first,second)
        self.assertTrue(call('cleanup')['sender_processes_gone'])
        self.assertTrue(call('retire')['host_supervisors_gone'])

    @unittest.skipUnless(sys.platform=='linux','retained B2 requires Linux /proc')
    def test_real_sender_child_reaped_without_adoption_or_pid_kill(self):
        from scripts.multiserver.processes import ProcessSupervisor
        self.binary.write_text('#!/usr/bin/python3\nimport json\nprint(json.dumps({"sent_packets":2048}))\n')
        self.config['binary']['sha256']=hashlib.sha256(self.binary.read_bytes()).hexdigest()
        supervisor=ProcessSupervisor(str(self.root/'processes'))
        session=self.peer.SenderSession(self.config,self.context,supervisor)
        try:
            session.arm()
            import time
            limit=time.monotonic()+2
            while session.collect()['senders'][0]['state']=='RUNNING' and time.monotonic()<limit:
                time.sleep(0.01)
            self.assertEqual(session.collect()['senders'][0]['stats']['sent_packets'],2048)
            self.assertTrue(session.cleanup()['sender_processes_gone'])
        finally:
            session.cleanup();supervisor.close()


if __name__=='__main__':
    if len(sys.argv)>1 and sys.argv[1]=='--host-peer':host_peer(sys.argv[2])
    else:unittest.main()
