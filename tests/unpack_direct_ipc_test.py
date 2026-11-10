"""Portable tests for creator-bound cleanup; no real IPC allocations."""
import importlib.abc
import os
from pathlib import Path
import subprocess
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.unpack_direct_ipc import LinuxPlatform, ring_footprint, _sync_bytes


class IpcOwnershipTest(unittest.TestCase):
    def setUp(self):
        self.platform = LinuxPlatform({})
        self.platform.libc = SimpleNamespace(shmctl=Mock(return_value=0),
                                             semctl=Mock(return_value=0))
        self.creator = 1234
        self.ring = dict(key='0x400', blocks=1, block_bytes=416, header_bytes=4096)
        self.ipc = dict(max_readers=8, header_buffers=8, exclusive_create=True)
        self.footprint = ring_footprint(self.ring, self.ipc)
        self.rows = {}
        for index, item in enumerate(self.footprint):
            kind = item['kind']
            row = dict(key=item['key'], uid=os.getuid(), cuid=os.getuid(),
                       ctime=123456, perms=0o600)
            row[kind+'id'] = index+100
            if kind == 'shm':
                row.update(size=item['size'], cpid=self.creator, nattch=0)
            else:
                row['nsems'] = item['nsems']
            self.rows[(kind,item['key'])] = row
        self.report = dict(state='EXITED', returncode=0, identity=dict(pid=self.creator))
        self.platform._objects = lambda: self.rows

    def token(self):
        return self.platform.capture_ring(self.ring,self.report,self.footprint)

    def assert_no_removal(self):
        self.platform.libc.shmctl.assert_not_called()
        self.platform.libc.semctl.assert_not_called()

    def test_explicit_native_geometry_and_reader_gap(self):
        self.assertGreater(_sync_bytes(self.ipc), 0)
        self.assertEqual(self.footprint[0]['size'],_sync_bytes(self.ipc)+5)
        data = [r for r in self.footprint if r.get('size')==416]
        self.assertEqual(data,[dict(kind='shm',key=0xa0400,size=416)])
        with self.assertRaisesRegex(ValueError,'overflows'):
            ring_footprint(dict(self.ring,key='0xfffffff0'),self.ipc)

    def test_creation_requires_successful_creator_and_exact_geometry(self):
        for field,value in (('cpid',4321),('uid',os.getuid()+1),
                            ('cuid',os.getuid()+1),('size',1)):
            with self.subTest(field=field):
                key=next(key for key in self.rows if key[0]=='shm')
                old=self.rows[key][field]
                self.rows[key][field]=value
                with self.assertRaises(ValueError): self.token()
                self.rows[key][field]=old
        for report in (dict(self.report,state='RUNNING'),
                       dict(self.report,returncode=1)):
            with self.assertRaises(ValueError):
                self.platform.capture_ring(self.ring,report,self.footprint)
        self.assert_no_removal()

    def test_replacement_or_attached_object_forbids_any_cleanup(self):
        for field,value in (('shmid',999),('cpid',999),('ctime',999),
                            ('uid',os.getuid()+1),('nattch',1),('perms',0o1600)):
            with self.subTest(field=field):
                token=self.token()
                key=next(key for key in self.rows if key[0]=='shm')
                old=self.rows[key][field]
                self.rows[key][field]=value
                self.assertFalse(self.platform.remove_ring(token))
                self.assert_no_removal()
                self.rows[key][field]=old

    def test_replaced_semaphore_forbids_cleanup(self):
        token=self.token()
        key=next(key for key in self.rows if key[0]=='sem')
        self.rows[key]['semid']+=1000
        self.assertFalse(self.platform.remove_ring(token))
        self.assert_no_removal()

    def test_object_replaced_between_preflight_and_removal_is_retained(self):
        token=self.token()
        original=self.rows
        replaced={k:dict(v) for k,v in original.items()}
        key=next(k for k in replaced if k[0]=='shm')
        replaced[key]['shmid']+=1000
        self.platform._objects=Mock(side_effect=[original,replaced])
        self.assertFalse(self.platform.remove_ring(token))
        self.assert_no_removal()

    def test_cleanup_uses_captured_object_ids_not_keys(self):
        token=self.token()
        original=self.rows
        # One global admission check, one refresh per object, then absence proof.
        self.platform._objects=Mock(side_effect=[original]*(len(token['objects'])+1)+[{}])
        self.assertTrue(self.platform.remove_ring(token))
        self.assertEqual(self.platform.libc.shmctl.call_args_list[0].args,
                         (100,0,None))
        self.assertEqual(self.platform.libc.semctl.call_args_list[0].args,
                         (101,0,0))

    def test_locked_memory_is_mutable_but_destroy_pending_is_forbidden(self):
        token=self.token()
        for key,row in self.rows.items():
            if key[0]=='shm': row['perms']|=0o2000
        self.assertTrue(all(self.platform._matches_cleanup(
            item['kind'],self.rows[(item['kind'],item['metadata']['key'])],
            item['metadata']) for item in token['objects']))
        self.rows[next(k for k in self.rows if k[0]=='shm')]['perms']|=0o1000
        self.assertFalse(self.platform.remove_ring(token))
        self.assert_no_removal()

    def test_import_guard_rejects_multiserver_dependency(self):
        code = """
import importlib.abc, sys
class Guard(importlib.abc.MetaPathFinder):
    def find_spec(self,fullname,path=None,target=None):
        if fullname=='scripts.multiserver' or fullname.startswith('scripts.multiserver.'):
            raise RuntimeError('forbidden multiserver dependency')
sys.meta_path.insert(0,Guard())
from scripts import unpack_direct_ipc, vdif_unpack_direct_integration
assert not any(n.startswith('scripts.multiserver') for n in sys.modules)
"""
        result=subprocess.run([sys.executable,'-B','-c',code],cwd=ROOT,
                              capture_output=True,text=True,timeout=10)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)

    def test_pending_delete_private_key_still_owns_captured_id(self):
        token=self.token()
        token['objects']=token['objects'][:1]
        item=token['objects'][0]
        row=dict(self.rows[('shm',item['metadata']['key'])],
                 key=0,perms=0o1600,nattch=1)
        self.platform._objects=lambda:{('shm',0):row}
        self.assertFalse(self.platform.remove_ring(token))
        self.assert_no_removal()

    def test_inventory_retains_multiple_private_key_object_ids(self):
        tables={
            'shm': 'key shmid perms size cpid nattch uid cuid ctime\n'
                   '0 17 1600 416 1234 1 1000 1000 123456\n'
                   '0 18 1600 416 1234 1 1000 1000 123456\n',
            'sem': 'key semid perms nsems uid cuid ctime\n',
        }
        with patch.object(Path,'read_text',lambda path:tables[path.name]):
            objects=LinuxPlatform._objects()
        self.assertEqual({row['shmid'] for row in objects.values()
                          if 'shmid' in row},{17,18})

    def test_pending_delete_between_admission_and_delete_forbids_cleanup(self):
        token=self.token()
        token['objects']=token['objects'][:1]
        original=self.rows
        item=token['objects'][0]
        row=dict(original[('shm',item['metadata']['key'])],
                 key=0,perms=0o1600,nattch=1)
        self.platform._objects=Mock(side_effect=[original,{('shm',0):row},{}])
        self.assertFalse(self.platform.remove_ring(token))
        self.assert_no_removal()

    def test_successful_rmid_with_racing_attachment_is_not_confirmed(self):
        token=self.token()
        token['objects']=token['objects'][:1]
        item=token['objects'][0]
        original={('shm',item['metadata']['key']):
                  self.rows[('shm',item['metadata']['key'])]}
        pending={('shm',0):dict(next(iter(original.values())),
                               key=0,perms=0o1600,nattch=1)}
        self.platform._objects=Mock(side_effect=[original,original,pending])
        self.assertFalse(self.platform.remove_ring(token))
        self.platform.libc.shmctl.assert_called_once_with(
            item['metadata']['shmid'],0,None)


if __name__ == '__main__':
    unittest.main()
