import fcntl
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path


def select_modules(modules):
    shard = os.environ.get("SHARD")
    if "MODULES" in os.environ:
        if shard:
            sys.exit("MODULES 和 SHARD 不能同时指定")
        wanted = set(os.environ["MODULES"].split())
        missing = wanted.difference(modules)
        if not wanted or missing:
            sys.exit(f"MODULES 为空或包含未知模块：{' '.join(sorted(missing))}")
        return [name for name in modules if name in wanted]
    if not shard:
        return modules
    if not re.fullmatch(r"[1-9][0-9]*/[1-9][0-9]*", shard):
        sys.exit("SHARD 的格式为 <序号>/<总数>，例如 1/3")
    index, total = map(int, shard.split("/"))
    if index > total or index > len(modules):
        sys.exit(f"SHARD={shard} 超出范围或没有可运行的模块")
    return modules[index - 1::total]


@contextmanager
def lock(directory, label):
    # 锁目录的 inode 必须稳定。只关闭本进程的描述符，显式解锁会影响仍在运行的 Go 子进程。
    directory.mkdir(exist_ok=True)
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(f">> 等待{label}结束", file=sys.stderr, flush=True)
            fcntl.flock(fd, fcntl.LOCK_EX)
        yield fd
    finally:
        os.close(fd)


def workspace_modules(root, go):
    result = subprocess.run([*go, "list", "-m", "-f", "{{.Dir}}"], stdout=subprocess.PIPE, text=True)
    if result.returncode or not result.stdout.strip():
        sys.exit("无法取得 Go 工作区模块清单")
    modules = []
    for path in result.stdout.splitlines():
        try:
            modules.append(str(Path(path).resolve().relative_to(root)))
        except ValueError:
            sys.exit(f"Go 模块位于工作树之外：{path}")
    return modules


@contextmanager
def profiles(cover):
    # 自定义目录也必须专用于覆盖率，避免清理到其他文件。暂存目录与目标位于同一文件系统。
    if cover.is_symlink():
        sys.exit(f"覆盖率目录不能是符号链接：{cover}")
    if cover.exists():
        if any(not p.is_file() or p.suffix != ".out" for p in cover.iterdir()):
            sys.exit(f"覆盖率目录中存在其他文件：{cover}")
        shutil.rmtree(cover)
    cover.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=cover.parent, prefix=".integration-") as tmp:
        pending = Path(tmp) / "profiles"
        pending.mkdir()
        yield pending
        pending.rename(cover)


def run(host_lock):
    root = Path.cwd()
    go = shlex.split(os.environ["GO"])
    with ExitStack() as stack:
        locks = [stack.enter_context(lock(root / ".cache", "本工作树的集成测试"))]
        modules = workspace_modules(root, go)
        selected = select_modules(modules)
        if selected == modules:
            locks.append(stack.enter_context(lock(host_lock, "本机全仓集成")))
        else:
            print(f">> 局部集成 {len(selected)}/{len(modules)}，仅合并本轮覆盖率", flush=True)

        pending = stack.enter_context(profiles(Path(os.environ["COVER_IT_DIR"]).absolute()))
        for name in selected:
            print(f">> test-integration {name}", flush=True)
            profile = pending / (name.replace("/", "_") + ".out")
            # 模块间不能共用 -coverpkg=./...。测试结果依赖真实容器，始终重新执行。
            test = subprocess.run(
                [*go, "test", "-race", "-count=1", "-tags", "integration",
                 "-covermode=atomic", "-coverpkg=./...", f"-coverprofile={profile}", "./..."],
                cwd=root / name, pass_fds=locks,
            )
            if test.returncode:
                sys.exit(test.returncode)
            if not profile.is_file():
                sys.exit(f"{name} 没有生成集成覆盖率")


if __name__ == "__main__":
    shared = Path("/Users/Shared" if sys.platform == "darwin" else "/var/lock")
    run(shared / "starling-test-integration")
