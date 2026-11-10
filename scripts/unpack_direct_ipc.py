"""Standalone PSRDADA ABI/creator-bound SysV ownership safety.

Extracted from committed 8bdcb01 IPC boundary only; no controller runtime.
Cleanup uses captured object IDs and immutable fingerprints, never key-only destroy.
"""
import ctypes
import os
from pathlib import Path

def _sync_bytes(ipc):
    """Native ipcsync_t ABI of the explicitly verified PSRDADA build."""
    u=ctypes.c_uint64; readers=ipc['max_readers']; transfers=ipc['header_buffers']
    class Sync(ctypes.Structure):
        _fields_=[('semkey_connect',ctypes.c_int),('semkey_data',ctypes.c_int*readers),
                  ('nbufs',u),('bufsz',u),('w_buf_next',u),('w_buf_curr',u),
                  ('w_state',ctypes.c_int),('w_xfer',u),('r_bufs',u*readers),
                  ('r_states',ctypes.c_int*readers),('r_xfers',u*readers),
                  ('n_readers',ctypes.c_uint),('s_buf',u*transfers),('s_byte',u*transfers),
                  ('eod',ctypes.c_char*transfers),('e_buf',u*transfers),('e_byte',u*transfers),
                  ('on_device_id',ctypes.c_int)]
    return ctypes.sizeof(Sync)


def ring_footprint(ring, ipc):
    """Exact one-reader PSRDADA families, including the compiled MAX reader gap.

    Semaphores are allocated for n_readers=1, but buffer keys skip ALL
    IPCBUF_READERS slots. Header uses IPCBUF_XFERS buffers, not data nbufs.
    """
    result = []
    key = int(ring['key'], 16)
    for base, count, size in ((key, ring['blocks'], ring['block_bytes']),
                              (key + 1, ipc['header_buffers'], ring['header_bytes'])):
        result += [dict(kind='shm', key=base, size=_sync_bytes(ipc)+count*(1+ctypes.sizeof(ctypes.c_int))),
                   dict(kind='sem', key=base+0x10000, nsems=2),
                   dict(kind='sem', key=base+0x20000, nsems=5)]
        result += [dict(kind='shm', key=base+(ipc['max_readers']+2+i)*0x10000, size=size)
                   for i in range(count)]
    if any(not 0 < item['key'] <= 0xffffffff for item in result):
        raise ValueError('IPC key family overflows uint32 key_t identity')
    return result


class LinuxPlatform:
    """Narrow Linux OS boundary. Tests replace this, never launch real hardware.

    One-shot exclusive dada_db allocation avoids its key-reconnect destroy path.
    Destruction uses captured SysV object IDs, after immutable metadata checks.
    Failed/partial creation cannot establish semaphore creator ownership and is
    deliberately retained UNKNOWN; no -d or -w cleanup is attempted.
    """
    def __init__(self, binaries):
        self.binaries = binaries
        self.libc = ctypes.CDLL(None, use_errno=True)

    @staticmethod
    def _objects():
        result = {}
        for kind in ('shm', 'sem'):
            lines = Path('/proc/sysvipc/' + kind).read_text().splitlines()
            names = lines[0].split()
            for line in lines[1:]:
                row = dict(zip(names, line.split()))
                row = {k: int(v, 8 if k == 'perms' else 10) for k, v in row.items()}
                row['key'] &= 0xffffffff
                result[(kind, row['key'])] = row
                # IPC_RMID can change a still-attached shm key to zero.
                # Preserve every ID even when several rows share that key.
                result[(kind+'id', row[kind+'id'])] = row
        return result

    def ensure_absent(self, footprint):
        objects = self._objects()
        if any((item['kind'], item['key']) in objects for item in footprint):
            raise ValueError('FOREIGN_IPC')

    @staticmethod
    def _fingerprint(kind, row):
        fields = ('key', kind+'id', 'uid', 'cuid', 'ctime', 'perms')
        fields += ('size', 'cpid') if kind == 'shm' else ('nsems',)
        return {k: row[k] for k in fields}

    @classmethod
    def _matches_cleanup(cls, kind, row, expected):
        actual = cls._fingerprint(kind, row)
        # Linux SHM_LOCKED is mutable lock state, not an access permission.
        # SHM_DEST and all other high bits remain forbidden, including in tokens.
        allowed = 0o2777 if kind == 'shm' else 0o777
        if any(type(mode) is not int or mode < 0 or mode & ~allowed
               for mode in (actual['perms'], expected.get('perms'))):
            return False
        return (dict(actual, perms=actual['perms'] & 0o777) ==
                dict(expected, perms=expected['perms'] & 0o777))

    def capture_ring(self, ring, report, footprint):
        if report['state'] != 'EXITED' or report['returncode'] != 0:
            raise ValueError('ring creation not authoritative')
        objects = self._objects()
        captured = []
        for item in footprint:
            row = objects.get((item['kind'], item['key']))
            if row is None or row['uid'] != os.getuid() or row['cuid'] != os.getuid():
                raise ValueError('ring ownership incomplete')
            if item['kind'] == 'shm':
                if row['cpid'] != report['identity']['pid'] or (item['size'] is not None and row['size'] != item['size']):
                    raise ValueError('ring creator/geometry mismatch')
            elif row['nsems'] != item['nsems']:
                raise ValueError('ring semaphore geometry mismatch')
            captured.append(dict(kind=item['kind'], metadata=self._fingerprint(item['kind'], row)))
        return dict(ring=ring, identity=report['identity'], objects=captured)

    def remove_ring(self, token):
        # Object-id operations cannot reconnect to a foreign object at the key.
        objects=self._objects()
        for item in token['objects']:
            kind,expected=item['kind'],item['metadata']
            safe,row=self._cleanup_target(objects,kind,expected)
            if not safe:
                return False
        for item in token['objects']:
            kind, expected = item['kind'], item['metadata']
            safe,row=self._cleanup_target(self._objects(),kind,expected)
            if not safe:
                return False
            if row is None:
                continue
            if kind == 'shm':
                status = self.libc.shmctl(expected['shmid'], 0, None)  # Linux IPC_RMID
            else:
                status = self.libc.semctl(expected['semid'], 0, 0)
            if status != 0:
                return False
        remaining = self._objects()
        return all(self._row_by_id(remaining,item['kind'],item['metadata']) is None
                   and (item['kind'],item['metadata']['key']) not in remaining
                   for item in token['objects'])

    @staticmethod
    def _row_by_id(objects, kind, expected):
        field=kind+'id'
        return next((row for row in objects.values()
                     if row.get(field)==expected[field]),None)

    @classmethod
    def _cleanup_target(cls, objects, kind, expected):
        keyed=objects.get((kind,expected['key']))
        if keyed is not None and not cls._matches_cleanup(kind,keyed,expected):
            return False,None
        row=cls._row_by_id(objects,kind,expected)
        if row is None:
            return True,None
        return (cls._matches_cleanup(kind,row,expected)
                and (kind!='shm' or row['nattch']==0)),row
