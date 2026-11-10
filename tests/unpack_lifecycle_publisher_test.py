"""Portable tests of the tiny POSIX lifecycle publisher only."""
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

class PortableLifecyclePublisherTest(unittest.TestCase):
    """Actual shared POSIX publisher, without PSRDADA/CUDA or product binaries."""
    @classmethod
    def setUpClass(cls):
        compiler=shutil.which('c++')
        if compiler is None:
            raise unittest.SkipTest('portable C++ compiler unavailable')
        cls.temp=tempfile.TemporaryDirectory(prefix='ms07c-publisher-build-')
        cls.addClassCleanup(cls.temp.cleanup)
        root=Path(cls.temp.name).resolve()
        source=root/'publisher.cpp'
        source.write_text('''#include "rdma_dada/control/lifecycle_json.h"
#include <string>
#include <unistd.h>
int main(int argc, char** argv) {
    if (argc != 2 && argc != 3) return 2;
    const std::string path(argv[1]);
    const std::string temporary=path+".tmp."+std::to_string(getpid());
    if (argc == 3 && symlink(argv[2], temporary.c_str()) != 0) return 2;
    const bool ok=rdma_dada::control::PublishLifecycleJson(path,"{\\\"value\\\":1}\\n");
    if (argc == 3) unlink(temporary.c_str());
    return ok ? 0 : 1;
}
''')
        cls.binary=root/'publisher'
        include=Path(__file__).resolve().parents[1]/'include'
        cls.build=subprocess.run([compiler,'-std=c++11','-I'+str(include),str(source),'-o',str(cls.binary)],
                                 stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,timeout=30)

    def setUp(self):
        self.assertEqual(self.build.returncode,0,self.build.stderr)
        temporary=tempfile.TemporaryDirectory(prefix='ms07c-publisher-')
        self.addCleanup(temporary.cleanup)
        self.root=Path(temporary.name).resolve()
        self.path=self.root/'record.json'

    def publish(self,path=None,*extra):
        return subprocess.run([str(self.binary),str(self.path if path is None else path)]+list(extra),
                              stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=5).returncode

    def test_publish_private_complete_record_and_remove_temporary(self):
        self.assertEqual(self.publish(),0)
        self.assertEqual(self.path.read_bytes(),b'{"value":1}\n')
        self.assertEqual(self.path.stat().st_mode & 0o777,0o600)
        self.assertEqual(self.path.stat().st_nlink,1)
        self.assertEqual(list(self.root.iterdir()),[self.path])

    def test_existing_record_is_not_replaced(self):
        self.path.write_bytes(b'original')
        self.assertEqual(self.publish(),1)
        self.assertEqual(self.path.read_bytes(),b'original')
        self.assertEqual(list(self.root.iterdir()),[self.path])

    def test_destination_symlink_and_target_are_preserved(self):
        victim=self.root/'victim';victim.write_bytes(b'foreign')
        self.path.symlink_to(victim)
        self.assertEqual(self.publish(),1)
        self.assertTrue(self.path.is_symlink())
        self.assertEqual(victim.read_bytes(),b'foreign')
        self.assertFalse(list(self.root.glob('record.json.tmp.*')))

    def test_temporary_symlink_is_never_followed(self):
        victim=self.root/'victim';victim.write_bytes(b'foreign')
        self.assertEqual(self.publish(self.path,str(victim)),1)
        self.assertEqual(victim.read_bytes(),b'foreign')
        self.assertFalse(self.path.exists())

    def test_optional_empty_path_has_no_effect(self):
        self.assertEqual(self.publish(''),0)
        self.assertEqual(list(self.root.iterdir()),[])

    def test_missing_parent_fails_without_publication(self):
        self.assertEqual(self.publish(self.root/'missing'/'record.json'),1)
        self.assertEqual(list(self.root.iterdir()),[])



if __name__ == '__main__':
    unittest.main()
