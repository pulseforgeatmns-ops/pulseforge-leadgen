"""Falsify a green launcher and tampered browser or policy evidence."""
from importlib.util import module_from_spec, spec_from_file_location
import os
from pathlib import Path
import tempfile
import unittest

def load(name):
    spec = spec_from_file_location(name,Path(__file__).with_name(name+'.py'))
    mod = module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


policy = load('policy-evidence')
named = load('named-evidence')
green = """TAP version 13
# Subtest: example
ok 1 - example
1..1
# tests 1
# suites 0
# pass 1
# fail 0
# cancelled 0
# skipped 0
# todo 0
# duration_ms 1.0
"""


class Policy(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.data = self.root/'jobs'
        self.data.mkdir()
        self.start = self.root/'start'
        self.start.touch()
        self.command = self.data/'max.command'
        self.command.write_text('exact\n')
        self.tap = self.data/'max.tap'
        self.tap.write_text(green)
        self.child = self.data/'max.rc'
        self.child.write_text('0\n')
        self.log = self.root/'launcher.log'
        self.log.write_text('max 0 21.2\n')
        self.rc = self.root/'launcher.rc'
        self.rc.write_text('0\n')

    def verify(self):
        policy.receipts(self.data,self.log,self.rc,self.start,{'max':('exact',1800)})
        policy.tap_inventory(self.tap.read_text(),(1,))

    def test_good(self):
        self.verify()

    def test_green_launcher_red_child(self):
        stamp = self.child.stat()
        self.child.write_text('1\n')
        os.utime(self.child,ns=(stamp.st_atime_ns,stamp.st_mtime_ns))
        with self.assertRaisesRegex(ValueError,'failed child'):
            self.verify()

    def test_timeout_and_missing_duplicate_or_wrong_command(self):
        for text, expected in [('max 124 1800.0\n','timed-out'),
                               ('max 0 1800.0\n','timed-out'),('','missing'),
                               ('max 0 1\nmax 0 1\n','duplicate')]:
            with self.subTest(text=text):
                self.log.write_text(text)
                self.rc.touch()
                with self.assertRaisesRegex(ValueError,expected):
                    self.verify()
        self.log.write_text('max 0 1\n')
        self.rc.touch()
        stamp=self.command.stat()
        self.command.write_text('modified\n')
        os.utime(self.command,ns=(stamp.st_atime_ns,stamp.st_mtime_ns))
        with self.assertRaisesRegex(ValueError,'wrong workflow command'):
            self.verify()

    def test_stale_and_duplicate_artifacts(self):
        duplicate=self.data/'max-copy.rc'
        duplicate.touch()
        with self.assertRaisesRegex(ValueError,'duplicate job artifacts'):
            self.verify()
        duplicate.unlink()
        os.utime(self.tap,ns=(1,1))
        with self.assertRaisesRegex(ValueError,'stale or misordered'):
            self.verify()

    def test_truncated_tap_with_green_child(self):
        stamp=self.tap.stat()
        self.tap.write_text(green.rsplit('# duration_ms',1)[0])
        os.utime(self.tap,ns=(stamp.st_atime_ns,stamp.st_mtime_ns))
        with self.assertRaisesRegex(ValueError,'incomplete'):
            self.verify()


class NamedBrowser(unittest.TestCase):
    def test_reject_swapped_invocation(self):
        identity={'token':'different','driver':'original'}
        with self.assertRaisesRegex(ValueError,'foreign'):
            named.bound([{'kind':'named-invocation','binding':identity}], identity|{'token':'expected'})

    def test_reject_blanked_names(self):
        binding={'token':'run'}
        rows=[{'kind':'named-binding','binding':binding,'rows':[{'tenant':1,'name':' '},{'tenant':10,'name':'Fiction ten'}]}]
        with self.assertRaisesRegex(ValueError,'blank'):
            named.validate_original(rows,binding)

    def test_reject_missing_named_visits(self):
        binding={'token':'run'}
        fixture = [{'tenant':1,'name':'Fiction one','company':'1'}, {'tenant':10,'name':'Fiction ten','company':'10'}]
        with self.assertRaisesRegex(ValueError,'incomplete'):
            named.validate_original([{'kind':'named-binding','binding':binding,'rows':fixture}],binding)


if __name__=='__main__':
    unittest.main()
