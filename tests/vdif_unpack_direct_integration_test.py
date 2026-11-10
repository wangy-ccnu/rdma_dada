"""Portable fixture/ownership policy tests; never allocate IPC or run a server."""
import importlib.util
import pathlib
import sys
import tempfile
import unittest
import subprocess
from types import SimpleNamespace
ROOT=pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from scripts.vdif_unpack_direct_integration import fixture, choose_keys, verify_payload, Session
from scripts.vdif_unpack_direct_integration import select_worker_cpus
from scripts import vdif_unpack_direct_integration as runner

COMPILER = None

class DirectIntegrationFixtureTest(unittest.TestCase):
    def test_second_header_failure_fixture_keeps_worker_alive_after_first(self):
        obs,records,expected=fixture(ROOT,0x400,52,'second-header-invalid')
        self.assertFalse(obs['processing']['run_once'])
        self.assertEqual(len(records),52*2*40)
        self.assertEqual(len(expected),52*16)

    def test_second_header_mutates_only_config_id_without_changing_capacity(self):
        header=(b'CONFIG_ID '+b'a'*64+b'\nEXPECTED_GROUPS 52\n').ljust(4096,b'\0')
        changed=runner.invalid_second_header(header)
        self.assertEqual(len(changed),4096)
        self.assertNotEqual(changed,header)
        self.assertEqual(sum(a!=b for a,b in zip(header,changed)),1)
        self.assertEqual(changed.split(b'\n')[1],b'EXPECTED_GROUPS 52')
        with self.assertRaises(ValueError):
            runner.invalid_second_header(b'EXPECTED_GROUPS 52\n')

    def test_failed_second_open_rejects_previous_transfer_eod(self):
        valid=dict(ok=False,input_eod=False,eod=False)
        runner.verify_second_transfer_failure(valid)
        for field in ('ok','input_eod','eod'):
            with self.subTest(field=field):
                with self.assertRaisesRegex(ValueError,'PRODUCT_FAIL'):
                    runner.verify_second_transfer_failure(dict(valid,**{field:True}))
                absent=dict(valid);del absent[field]
                with self.assertRaisesRegex(ValueError,'PRODUCT_FAIL'):
                    runner.verify_second_transfer_failure(absent)

    def test_variable_payload_reordered_fixture_has_independent_compact_oracle(self):
        for size in (8,24,64,72,4096,4104):
            obs,records,expected=fixture(ROOT,0x400,27,'reordered',payload_bytes=size)
            self.assertEqual(obs['wire']['samples_per_packet'],size//4)
            self.assertEqual(len(records),27*2*(32+size))
            self.assertEqual(len(expected),27*2*size)
            self.assertEqual(expected[:size],bytes(i&255 for i in range(size)))
            # Last partial block uses a one-group plane, not a 26-group stride.
            self.assertEqual(expected[-size:],bytes((26*32+8+i)&255 for i in range(size)))
            self.assertNotEqual(records[:32],fixture(ROOT,0x400,27,'partial',payload_bytes=size)[1][:32])

    def test_variable_payload_fixture_carries_timestamp_across_second(self):
        import struct
        _,records,_=fixture(ROOT,0x400,1000,'partial',payload_bytes=4096)
        words=struct.unpack('<8I',records[-4128:-4096])
        self.assertEqual(words[0],1001)
        self.assertEqual(words[1]&0xffffff,22)

    def test_missing_per_second_verifier_requires_enabled_output_and_exact_counts(self):
        line='VDIF missing per second: second_index=0 vdif_seconds=1000 missing='
        with self.subTest('requested diagnostic cannot disappear'):
            with self.assertRaisesRegex(ValueError,'PRODUCT_FAIL'):
                runner.verify_missing_per_second('', 'missing', 1)
        with self.subTest('missing group has two Station packets'):
            self.assertEqual(runner.verify_missing_per_second(line+'2\n','missing',1),
                             [(0,1000,2)])
        with self.subTest('wrong missing count is rejected'):
            with self.assertRaisesRegex(ValueError,'PRODUCT_FAIL'):
                runner.verify_missing_per_second(line+'0\n','missing',1)
        with self.subTest('two successful transfers each emit diagnostics'):
            self.assertEqual(runner.verify_missing_per_second((line+'0\n')*2,'continuous',2),
                             [(0,1000,0),(0,1000,0)])

    def test_observed_sparse_cpus_select_four_stably_and_reject_three(self):
        with self.subTest('stable sparse selection'):
            self.assertEqual(select_worker_cpus([41,3,24,11,18]),[3,11,18,24])
        with self.subTest('insufficient allowed CPUs'):
            with self.assertRaisesRegex(ValueError,'ENV_BLOCKED'):
                select_worker_cpus({3,18,41})

    def test_insufficient_cpu_admission_blocks_before_binary_or_ipc_effects(self):
        import io
        import json
        from contextlib import redirect_stdout
        from unittest.mock import patch
        argv=['integration']
        for name in ('worker','compiler','fixture','probe','dada-db','dada-dbdisk','source','output-dir'):
            argv+=['--'+name,'/absent-before-cpu-admission/'+name]
        argv+=['--source-thread-id','coordinator-test']
        output=io.StringIO()
        with patch.object(runner.sys,'argv',argv), patch.object(runner.sys,'platform','linux'), \
             patch.object(runner.os,'sched_getaffinity',return_value={3,18,41},create=True), \
             patch.object(runner,'Session',side_effect=AssertionError('IPC session must not start')), \
             redirect_stdout(output):
            self.assertEqual(runner.main(),1)
        result=json.loads(output.getvalue())
        self.assertEqual(result['TEST_RESULT'],'ENV_BLOCKED')
        self.assertEqual(result['CLEANUP_RESULT'],'NOT_STARTED')

    def test_every_compact_tail_has_independent_atfp_bytes(self):
        for tail in range(1,27):
            with tempfile.TemporaryDirectory() as d:
                obs,records,expected=fixture(ROOT,0x400,26+tail,'partial')
                self.assertEqual(obs['blocks']['compute_ring_blocks'],48)
                self.assertEqual(obs['blocks']['window_blocks'],33)
                self.assertEqual(len(records),(26+tail)*2*40)
                self.assertEqual(len(expected),(26+tail)*16)
                # Antenna1's first tail payload begins after the tail0 plane.
                offset=26*16+tail*8
                self.assertEqual(expected[offset:offset+8],bytes((26*32+8+i)&255 for i in range(8)))
                verify_payload(b'x'*4096+expected,expected)
                with self.assertRaises(ValueError):verify_payload(b'x'*4096+expected+b'garbage',expected)
    def test_unknown_key_families_never_selected(self):
        ipc=dict(max_readers=8,header_buffers=8,exclusive_create=True)
        from scripts.unpack_direct_ipc import ring_footprint
        collision=ring_footprint(dict(key='0x400',blocks=48,block_bytes=416,header_bytes=4096),ipc)[-1]
        keys=choose_keys({(collision['kind'],collision['key']):{}},ipc,candidates=[0x400,0x500])
        self.assertEqual(keys,0x500)
        with self.assertRaises(ValueError):choose_keys({('sem',0x10400):{}},ipc,candidates=[0x400])
    def test_missing_and_held_fault_inputs_remain_explicit(self):
        obs,records,expected=fixture(ROOT,0x400,27,'missing')
        self.assertEqual(len(expected),27*16)
        self.assertEqual(expected[3*8:4*8],b'\0'*8)
        _,held,_=fixture(ROOT,0x400,900,'cancel')
        self.assertEqual(len(held),52*40)
        _,bad,_=fixture(ROOT,0x400,900,'invalid')
        self.assertEqual(len(bad),52*40+1)

    def test_owned_child_is_reaped_before_cleanup_and_partial_creation_stays_unknown(self):
        class Platform:
            def remove_ring(self, token):
                return True
        with tempfile.TemporaryDirectory() as d:
            session=Session(pathlib.Path(d),Platform(),{})
            child=session.spawn([sys.executable,'-c','import time; time.sleep(30)'],'child')
            session.allocation_uncertain=True
            self.assertEqual(session.cleanup(),'UNKNOWN')
            self.assertIsNotNone(child.poll())
            # Reaping a child does not prove a partial IPC allocation absent.
            self.assertEqual(session.cleanup(),'UNKNOWN')

    def test_cleanup_inspection_error_cannot_erase_test_outcome(self):
        class Platform:
            def remove_ring(self, token):
                raise OSError('cannot verify object fingerprint')
        with tempfile.TemporaryDirectory() as d:
            session=Session(pathlib.Path(d),Platform(),{})
            session.rings=[{'identity':'owned token'}]
            self.assertEqual(session.cleanup(),'UNKNOWN')

    def test_scoped_watchdog_reaps_only_its_unresponsive_child(self):
        import signal
        import time
        with tempfile.TemporaryDirectory() as d:
            directory=pathlib.Path(d)
            session=Session(directory,SimpleNamespace(),{})
            ready=directory/'child-ready'
            code='import signal,time,pathlib; signal.signal(signal.SIGTERM,signal.SIG_IGN); pathlib.Path({!r}).touch(); time.sleep(30)'.format(str(ready))
            child=session.spawn([sys.executable,'-c',code],'unresponsive')
            try:
                deadline=time.monotonic()+3
                while not ready.exists() and time.monotonic()<deadline:
                    time.sleep(.01)
                self.assertTrue(ready.exists())
                self.assertEqual(session.stop(child,.05),-signal.SIGKILL)
                self.assertIsNotNone(child.poll())
            finally:
                if child.poll() is None:
                    child.kill();child.wait(timeout=3)
                session.cleanup()

    def test_small_fixture_is_accepted_by_actual_observation_compiler(self):
        if COMPILER is None:
            self.skipTest('requires explicit portable --compiler')
        import json
        with tempfile.TemporaryDirectory() as d:
            path=pathlib.Path(d)
            for size in (8,24,64,72,4096,4104):
                obs,_,_=fixture(ROOT,0x400,27,'partial',payload_bytes=size)
                (path/'observation.json').write_text(json.dumps(obs))
                result=subprocess.run([str(COMPILER),'--config',str(path/'observation.json'),
                    '--output-dir',str(path/str(size))],capture_output=True,text=True,timeout=10)
                self.assertEqual(result.returncode,0,result.stdout+result.stderr)
                rings=json.loads((path/str(size)/'ring_plan.json').read_text())['rings']
                self.assertEqual(rings['raw']['block_bytes'],52*(32+size))
                self.assertEqual(rings['compute']['block_bytes'],52*size)
                self.assertEqual(rings['compute']['blocks'],48)
                header=(path/str(size)/'raw.header').read_bytes()
                changed=runner.invalid_second_header(header)
                self.assertEqual(len(changed),len(header))
                self.assertEqual(sum(a!=b for a,b in zip(header,changed)),1)

if __name__=='__main__':
    import argparse
    parser=argparse.ArgumentParser()
    parser.add_argument('--compiler',type=pathlib.Path)
    args,rest=parser.parse_known_args()
    COMPILER=args.compiler
    unittest.main(argv=[sys.argv[0]]+rest)
