import base64
import contextlib
import datetime
import fcntl
import hashlib
import json
import os
import re
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path


# 缓存协议见 Go 的 cmd/go/internal/cacheprog。输出文件名只来自已验证的 SHA-256。
def receive(stream, size, digest, directory):
    if size < 0 or len(digest) != 32:
        raise ValueError("Go 缓存长度或摘要格式无效")
    path = directory / digest.hex()
    with tempfile.NamedTemporaryFile(dir=directory, prefix=".part-", delete=False) as out:
        tmp = Path(out.name)
        try:
            actual = hashlib.sha256()
            if size:
                # Go 1.27 在 JSON 编码器的换行后又加了一个空行。
                first = stream.read(1)
                if first == b"\n":
                    first = stream.read(1)
                if first != b'"':
                    raise ValueError("缺少 Go 缓存正文")
                remaining = size
                while remaining:
                    n = min(remaining, 192 * 1024)
                    chunk = base64.b64decode(stream.read((n + 2) // 3 * 4), validate=True)
                    if len(chunk) != n:
                        raise ValueError("Go 缓存长度不符")
                    out.write(chunk)
                    actual.update(chunk)
                    remaining -= n
                if stream.read(2) != b'"\n':
                    raise ValueError("Go 缓存正文未结束")
            if actual.digest() != digest:
                raise ValueError("Go 缓存摘要不符")
            out.close()
            os.replace(tmp, path)
        finally:
            with contextlib.suppress(FileNotFoundError):
                tmp.unlink()
    return path


def identity(root):
    # 主工作树的 .git 目录时间会随提交变化。关联工作树使用 Git 创建的 .git 文件区分同路径重建。
    info = (root / ".git").lstat()
    return f"{info.st_dev}:{info.st_ino}:" + (str(info.st_ctime_ns) if stat.S_ISREG(info.st_mode) else "")


class Cache:
    def __init__(self, db, directory, root):
        self.db = db
        self.objects = directory / "objects"
        self.objects.mkdir(exist_ok=True)
        if self.objects.is_symlink():
            raise ValueError("缓存对象目录不能是符号链接")
        self.owner = identity(root)
        self.pending = {}
        self.used = set()
        db.executescript("""
            CREATE TABLE IF NOT EXISTS owners(id INTEGER PRIMARY KEY, path TEXT, token TEXT UNIQUE);
            CREATE TABLE IF NOT EXISTS actions(id INTEGER PRIMARY KEY, key BLOB UNIQUE, digest BLOB,
                                               size INTEGER, created INTEGER);
            CREATE INDEX IF NOT EXISTS outputs ON actions(digest);
            CREATE TABLE IF NOT EXISTS refs(owner INTEGER, action INTEGER, used INTEGER,
                                             PRIMARY KEY(owner,action)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS sweep(day INTEGER);
        """)
        with db:
            db.execute("INSERT OR IGNORE INTO owners(path,token) VALUES (?,?)", (str(root), self.owner))
            self.owner = db.execute("SELECT id FROM owners WHERE token=?", (self.owner,)).fetchone()[0]

    def flush(self):
        if not self.used:
            return
        now = int(time.time())
        with self.db:
            # 保持已有 action 的行号，其他工作树仍引用该行。
            self.db.executemany("""
                INSERT OR REPLACE INTO actions(id,key,digest,size,created)
                VALUES ((SELECT id FROM actions WHERE key=?),?,?,?,?)
            """, ((key, key, *value) for key, value in self.pending.items()))
            self.db.executemany("""
                INSERT OR REPLACE INTO refs(owner,action,used)
                SELECT ?1,a.id,?2 FROM actions a LEFT JOIN refs r ON r.owner=?1 AND r.action=a.id
                WHERE a.key=?3 AND (r.used IS NULL OR r.used < ?2)
            """, ((self.owner, now // 86400, key) for key in self.used))
        self.pending.clear()
        self.used.clear()

    def request(self, req, stream):
        key = base64.b64decode(req["ActionID"], validate=True)
        if req["Command"] == "get":
            row = self.pending.get(key) or self.db.execute(
                "SELECT digest,size,created FROM actions WHERE key=?", (key,)).fetchone()
            if not row:
                return {"Miss": True}
            digest, size, created = row
            path = self.objects / digest.hex()
            try:
                info = path.lstat()
            except FileNotFoundError:
                return {"Miss": True}
            if not stat.S_ISREG(info.st_mode) or info.st_size != size:
                raise ValueError(f"Go 缓存文件异常 {path}")
        elif req["Command"] == "put":
            digest = base64.b64decode(req["OutputID"], validate=True)
            size = req.get("BodySize", 0)
            path = receive(stream, size, digest, self.objects)
            created = int(time.time())
            self.pending[key] = digest, size, created
        else:
            raise ValueError("未知 Go 缓存命令")
        self.used.add(key)
        if len(self.used) >= 512:
            self.flush()
        return {"DiskPath": str(path), "Size": size, "OutputID": base64.b64encode(digest).decode(),
                "Time": datetime.datetime.fromtimestamp(created, datetime.timezone.utc).isoformat()}

    def collect(self):
        # 仅在所有协议进程都释放文件后清理。在删除文件前提交引用变更，中断后允许整轮重试。
        stale = []
        for owner, path, token in self.db.execute("SELECT id,path,token FROM owners"):
            try:
                if identity(Path(path)) == token:
                    continue
            except (FileNotFoundError, NotADirectoryError):
                pass
            stale.append((owner,))
        today = int(time.time()) // 86400
        if not stale and self.db.execute("SELECT day FROM sweep").fetchone() == (today,):
            return
        with self.db:
            self.db.execute("DELETE FROM sweep")
            self.db.executemany("DELETE FROM refs WHERE owner=?", stale)
            self.db.executemany("DELETE FROM owners WHERE id=?", stale)
            self.db.execute("DELETE FROM refs WHERE used < ?", (today - 5,))
            self.db.execute("DELETE FROM actions WHERE id NOT IN (SELECT action FROM refs)")
        fd = os.open(self.objects, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY)
        try:
            with os.scandir(fd) as files:
                for item in files:
                    if re.fullmatch("[0-9a-f]{64}", item.name):
                        if self.db.execute("SELECT 1 FROM actions WHERE digest=? LIMIT 1",
                                           (bytes.fromhex(item.name),)).fetchone():
                            continue
                    elif not re.fullmatch(r"\.part-[a-z0-9_]{8}", item.name):
                        continue
                    os.unlink(item.name, dir_fd=fd)
        finally:
            os.close(fd)
        with self.db:
            self.db.execute("INSERT INTO sweep VALUES (?)", (today,))


def reply(request_id, **fields):
    print(json.dumps({"ID": request_id, **fields}), flush=True)


def serve(directory, root, stream):
    directory.mkdir(parents=True, exist_ok=True)
    with open(directory / "lock", "a") as lock, contextlib.closing(
        sqlite3.connect(directory / "index.sqlite", timeout=60)
    ) as db:
        fcntl.flock(lock, fcntl.LOCK_SH)
        cache = Cache(db, directory, root)
        reply(0, KnownCommands=["get", "put", "close"])
        close_id = None
        for line in stream:
            if not line.strip():
                continue
            req = json.loads(line)
            if req["Command"] == "close":
                close_id = req["ID"]
                break
            reply(req["ID"], **cache.request(req, stream))
        try:
            cache.flush()
            fcntl.flock(lock, fcntl.LOCK_UN)
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                pass  # 仍有其他读写者，最后退出的进程负责回收。
            else:
                cache.collect()
        except (sqlite3.Error, OSError) as exc:
            # Go 在 close 期间容许协程直接读到 EOF。须在关闭之前回传失败。
            if close_id is not None:
                reply(close_id, Err=str(exc))
            raise
        if close_id is not None:
            reply(close_id)


if __name__ == "__main__":
    source = Path(__file__).resolve().parents[1]
    common = subprocess.check_output(["git", "-C", source, "rev-parse", "--path-format=absolute",
                                      "--git-common-dir"]).rstrip(b"\n")
    namespace = hashlib.sha256(common).hexdigest()
    serve(Path(os.environ["GOCACHE"]) / "starling-v1" / namespace, source, sys.stdin.buffer)
