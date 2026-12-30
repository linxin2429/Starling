import base64
import hashlib
import io
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from go_cache import Cache, serve


def message(key, value=None):
    def encoded(data):
        return base64.b64encode(hashlib.sha256(data).digest()).decode()
    req = dict(ID=1, Command="get", ActionID=encoded(key))
    if value is not None:
        req.update(Command="put", OutputID=encoded(value), BodySize=len(value))
    return req


def body(value):
    return io.BytesIO(b'\n"' + base64.b64encode(value) + b'"\n')


class CacheTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir="tmp")
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name).resolve()
        self.tree = self.directory / "tree"
        self.tree.mkdir()
        self.marker = self.tree / ".git"
        self.marker.touch()
        self.db = sqlite3.connect(self.directory / "index.sqlite")
        self.addCleanup(self.db.close)
        self.cache = Cache(self.db, self.directory, self.tree)

    def put(self, key, data):
        return Path(self.cache.request(message(key, data), body(data))["DiskPath"])

    def test_removed_tree_replaced_by_file(self):
        cached = self.put(b"a", b"old")
        self.cache.flush()
        with patch("go_cache.identity", side_effect=PermissionError("denied")):
            with self.assertRaises(PermissionError):
                self.cache.collect()
        self.assertTrue(cached.exists())
        self.marker.unlink()
        self.tree.rmdir()
        self.tree.touch()
        self.cache.collect()
        self.assertFalse(cached.exists())

    def test_failure_and_retry(self):
        key = b"a"
        old = self.put(key, b"old")
        self.cache.flush()
        new = b"x" * 300001
        with self.assertRaisesRegex(ValueError, "长度"):
            self.cache.request(message(key, new), io.BytesIO(b'"AAAA'))
        with self.assertRaisesRegex(ValueError, "摘要"):
            self.cache.request(message(key, b"new"), body(b"bad"))
        with patch("os.replace", side_effect=OSError("rename")):
            with self.assertRaisesRegex(OSError, "rename"):
                self.put(key, new)
        self.assertEqual(list(self.cache.objects.iterdir()), [old])
        # 同一工作树当天再次写入不会修改 refs。在事务提交时拒绝，验证映射也回滚。
        def reject_commit(operation, action, *_):
            if operation == sqlite3.SQLITE_TRANSACTION and action == "COMMIT":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        self.db.set_authorizer(reject_commit)
        fresh = self.put(key, new)
        with self.assertRaisesRegex(sqlite3.DatabaseError, "not authorized"):
            self.cache.flush()
        self.db.set_authorizer(lambda *_: sqlite3.SQLITE_OK)
        self.assertFalse(self.db.in_transaction)
        other = Cache(self.db, self.directory, self.tree)
        self.assertEqual(other.request(message(key), None)["DiskPath"], str(old))
        self.cache.flush()
        self.assertEqual(other.request(message(key), None)["DiskPath"], str(fresh))
        self.assertEqual(fresh.read_bytes(), new)

    def test_last_reader(self):
        # 另一进程已取得文件，但尚未提交命中记录。原路径重新建树也不能提前回收。
        shared = self.put(b"a", b"shared")
        private = self.put(b"b", b"private")
        self.cache.flush()
        other = self.directory / "other"
        other.mkdir()
        (other / ".git").touch()
        with subprocess.Popen([sys.executable, "-B", "-c",
                               "from go_cache import *; serve(Path(sys.argv[1]),Path(sys.argv[2]),sys.stdin.buffer)",
                               self.directory, other], cwd="scripts", stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
            try:
                self.assertIn("get", json.loads(proc.stdout.readline())["KnownCommands"])
                proc.stdin.write(json.dumps(message(b"a")).encode() + b"\n")
                proc.stdin.flush()
                self.assertEqual(json.loads(proc.stdout.readline())["DiskPath"], str(shared))
                self.marker.rename(self.tree / "old")
                self.marker.touch()
                with patch("go_cache.reply"):
                    serve(self.directory, self.tree, io.BytesIO())
                self.assertTrue(private.exists())
                proc.stdin.close()
                self.assertEqual(proc.wait(10), 0)
            finally:
                if proc.poll() is None:
                    proc.kill()
        self.assertTrue(shared.exists())
        self.assertFalse(private.exists())
        # 两个不同输入有相同输出，回收被中断后仍可重试。
        replacement = Cache(self.db, self.directory, self.tree)
        replacement.request(message(b"c", b"shared"), body(b"shared"))
        replacement.flush()
        (other / ".git").unlink()
        replacement.collect()
        self.assertEqual(shared.read_bytes(), b"shared")
        self.marker.unlink()
        with patch("os.unlink", side_effect=OSError("unlink")):
            with self.assertRaisesRegex(OSError, "unlink"):
                replacement.collect()
        replacement.collect()
        self.assertFalse(shared.exists())

if __name__ == "__main__":
    unittest.main()
