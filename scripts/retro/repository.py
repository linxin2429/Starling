"""只读访问已提交的对象，不调用工作树中的脚本。"""
import os
from pathlib import Path
import re
import subprocess

RECORD = re.compile(r"docs/([0-9]{4})-[A-Za-z0-9_-]+\.md")
REGISTER = "docs/open-issues.md"


class Repo:
    def __init__(self, root):
        self.root = Path(root).resolve(strict=True)
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        self.env.update(GIT_OPTIONAL_LOCKS="0", GIT_NO_LAZY_FETCH="1",
                        GIT_ALLOW_PROTOCOL="", GIT_NO_REPLACE_OBJECTS="1",
                        GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
                        GIT_TERMINAL_PROMPT="0", LC_ALL="C")
        if self.line("rev-parse", "--is-inside-work-tree") != "true":
            raise ValueError("请指定普通 Git 工作树")
        self.root = Path(self.line("rev-parse", "--show-toplevel")).resolve()
        if self.line("rev-parse", "--is-shallow-repository") != "false":
            raise ValueError("浅克隆无法保证历史完整，请使用完整本地仓库")
        if self.run("config", "--local", "--get-regexp",
                    r"^(extensions\.partialclone|remote\..*\.promisor)$", absent=True):
            raise ValueError("不支持部分克隆，避免隐式拉取缺少的对象")

    def run(self, *args, data=None, absent=False):
        cmd = ["git", "--no-pager", "-c", "core.fsmonitor=false", "-c",
               "core.hooksPath=" + os.devnull, "-c", "log.showSignature=false", *args]
        p = subprocess.run(cmd, cwd=self.root, env=self.env, input=data or b"",
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
        if absent and p.returncode == 1:
            return b""
        if p.returncode:
            raise ValueError(f"Git {args[0]} 失败，请核对仓库、历史及本地对象")
        return p.stdout

    def line(self, *args):
        return self.run(*args).decode().removesuffix("\n")

    def check_output(self, path):
        path = Path(path).absolute()
        parent = path.parent.resolve(strict=True)
        if not parent.is_dir() or path.name in ("", ".", ".."):
            raise ValueError("输出目录的父目录必须已存在")
        out = parent / path.name
        if out.exists() or out.is_symlink():
            raise ValueError("输出路径已存在，拒绝覆盖")
        roots = [self.root, Path(self.line("rev-parse", "--absolute-git-dir")),
                 Path(self.line("rev-parse", "--path-format=absolute", "--git-common-dir"))]
        for part in self.run("worktree", "list", "--porcelain", "-z").split(b"\0"):
            if part.startswith(b"worktree "):
                roots.append(Path(os.fsdecode(part[9:])))
        if any(out.is_relative_to(r.resolve()) for r in roots):
            raise ValueError("请将输出放在仓库及所有工作树之外")
        return out

    def resolve(self, ref):
        if not re.fullmatch(r"[\w/][\w./+-]*(?:[~^][0-9]*)*", ref) or ".." in ref:
            raise ValueError("仅接受单个分支、标签、提交或祖先引用")
        return self.line("rev-parse", "--verify", "--end-of-options", ref + "^{commit}")

    def history(self, span):
        if span.count("..") != 1 or "..." in span:
            raise ValueError("必须使用 BASE..END")
        start, end = map(self.resolve, span.split(".."))
        main = self.resolve("refs/heads/main")
        chain = self.line("rev-list", "--first-parent", main).splitlines()
        if start not in chain or end not in chain or chain.index(start) < chain.index(end):
            raise ValueError("两个端点须在本地 main 的第一父链上，且顺序正确")
        return start, end, main, list(reversed(chain[chain.index(end):chain.index(start)]))

    def commit(self, sha):
        parents, date, message = self.line(
            "show", "-s", "--no-notes", "--format=%P%x00%cI%x00%B", sha, "--"
        ).split("\0", 2)
        parents = parents.split()
        # NUL 分隔，避免空格、制表符和换行破坏文件名。
        raw = self.run("diff-tree", "-r", "--name-status", "--no-commit-id",
                       "--no-ext-diff", "--no-textconv", "--ignore-submodules=none",
                       "-M50%", "-l0", "-z", parents[0], sha, "--")
        parts = iter(raw.decode().split("\0")[:-1])
        files = []
        for status in parts:
            change = {"status": status}
            if status.startswith(("R", "C")):
                change["old_path"] = next(parts)
            change["path"] = next(parts)
            files.append(change)
        return dict(sha=sha, parents=parents, committed_at=date, message=message.strip(),
                    files=files, refs=sorted(set(
                        m.group() for ln in message.splitlines() if ln.startswith("Refs:")
                        for m in RECORD.finditer(ln))))

    def docs(self, sha):
        docs = {}
        for row in self.run("ls-tree", "-z", sha, "docs/").split(b"\0"):
            if not row:
                continue
            meta, name = row.split(b"\t", 1)
            path = name.decode()
            if path == REGISTER or RECORD.fullmatch(path):
                mode, kind, oid = meta.decode().split()
                if kind != "blob" or mode == "120000":
                    raise ValueError("记录或清单必须为普通文件")
                docs[path] = oid
        return docs

    def read_blobs(self, oids):
        if not oids:
            return {}
        raw = self.run("cat-file", "--batch", data="".join(s + "\n" for s in oids).encode())
        pos = 0
        result = {}
        for oid in oids:
            stop = raw.index(b"\n", pos)
            key, kind, size = raw[pos:stop].decode().split()
            if key != oid or kind != "blob":
                raise ValueError("文档对象不完整")
            pos = stop + 1
            result[key] = raw[pos:pos + int(size)].decode("utf-8-sig")
            pos += int(size) + 1
        return result
