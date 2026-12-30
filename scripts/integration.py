import fcntl
import hashlib
import os
import re
import shlex
import shutil
import stat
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
    if len({profile_name(m) for m in modules}) != len(modules):
        sys.exit("工作区模块的集成覆盖率文件名冲突")
    return modules


def profile_name(module):
    return module.replace("/", "_") + ".out"


def digest(path):
    result = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            result.update(block)
    return result.digest()


def source_files(modules):
    def fail(error):
        raise error

    files = [Path(p) for p in ("go.work", "go.work.sum") if Path(p).exists()]
    # 集成测试可引用其他模块。包括未提交的 Go 文件、测试、生成代码和本地 fork。
    trees = modules + ["third_party"] if Path("third_party").is_dir() else modules
    for tree in trees:
        for directory, _, names in os.walk(tree, onerror=fail):
            for name in names:
                if name in ("go.mod", "go.sum") or name.endswith((".go", ".sql", ".lua")):
                    files.append(Path(directory) / name)
    # 非代码嵌入资源只取声明过的公开路径，避免遍历本地配置和凭据。
    for pattern in (
        "api/gen/openapi/**/*.json",
        "apps/simulator/assets/json*.json",
        "apps/simulator/assets/vectors.json",
        "apps/simulator/assets/raw4.js",
        "pkg/cronexpr/tzdb/*.gz.b64",
        "services/iam/internal/data/catalog/menus.yaml",
        "services/iam/internal/data/catalog/plans.yaml",
        "services/iam/internal/data/catalog/role_templates.yaml",
        "services/iam/internal/data/weakpw/weak_passwords.txt.gz",
    ):
        files.extend(Path(".").glob(pattern))
    return sorted(files)


def source_state(modules):
    source = hashlib.sha256()
    versions = []
    for path in source_files(modules):
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            sys.exit(f"源码必须是普通文件：{path}")
        # 内容摘要跨检出目录比较。执行期间再比对本机文件身份，识别改动后恢复原文。
        versions.append((info.st_dev, info.st_ino, info.st_ctime_ns))
        source.update(os.fsencode(path) + b"\0" + digest(path))
    return source.hexdigest(), versions


def integration_dir():
    # 检查真实目录，即使目标尚未建立，也要识别父目录别名和相互包含。
    cover = Path(os.environ["COVER_IT_DIR"]).absolute()
    if cover.is_symlink():
        sys.exit(f"覆盖率目录不能是符号链接：{cover}")
    path = cover.resolve()
    units = {Path(os.environ["COVER_DIR"]).resolve()}
    for cache in (Path(".cache"), Path(os.environ["CACHE_DIR"])):
        units.update((cache / name).resolve() for name in ("cover", "cover-incremental"))
    for unit in units:
        if (path == unit or path in unit.parents or unit in path.parents
                or (path.exists() and unit.exists() and path.samefile(unit))):
            sys.exit(f"集成与单元覆盖率须使用独立目录：{cover} 和 {unit}")
    return path


@contextmanager
def profiles(cover):
    # 自定义目录也必须专用于覆盖率，避免清理到其他文件。暂存目录与目标位于同一文件系统。
    if cover.exists():
        if (cover / "workspace.out").exists() or (cover / "tools.out").exists():
            sys.exit(f"拒绝清理已有单元覆盖率的目录：{cover}")
        if any(not p.is_file() or not p.name.endswith((".out", ".out.sha256")) for p in cover.iterdir()):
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

        pending = stack.enter_context(profiles(integration_dir()))
        state = source_state(modules)
        for name in selected:
            print(f">> test-integration {name}", flush=True)
            profile = pending / profile_name(name)
            # 模块间不能共用 -coverpkg=./...。测试结果依赖真实容器，始终重新执行。
            test = subprocess.run(
                [*go, "test", "-race", "-count=1", "-tags", "integration",
                 "-covermode=atomic", "-coverpkg=./...", f"-coverprofile={profile}", "./..."],
                cwd=root / name, pass_fds=locks,
            )
            if test.returncode:
                sys.exit(test.returncode)
            if not profile.is_file() or profile.is_symlink() or profile.stat().st_size == 0:
                sys.exit(f"{name} 没有生成集成覆盖率")
            proof = profile.with_suffix(".out.sha256")
            proof.write_text(f"{state[0]} {digest(profile).hex()} {profile.name}\n", encoding="utf-8")
        if source_state(modules) != state:
            sys.exit("测试期间源码发生变化，未发布集成覆盖率，请重新运行 make test-integration")


def verify(cover, required):
    entries = list(cover.iterdir()) if cover.exists() else []
    files = {p.name for p in entries if p.suffix == ".out"}
    proofs = {p.stem for p in entries if p.name.endswith(".out.sha256")}
    if not required and not proofs:
        if files:
            print(">> 旧集成覆盖率缺少源码摘要，仅按单元结果判定。需要集成覆盖率请重跑 make test-integration", file=sys.stderr)
        return [], None
    if files != proofs:
        sys.exit(f"集成覆盖率缺少文件或摘要：{sorted(files ^ proofs)}")
    modules = workspace_modules(Path.cwd(), shlex.split(os.environ["GO"]))
    available = {profile_name(m) for m in modules}
    if required and files != available:
        sys.exit(f"集成覆盖率缺少模块或出现多余文件：{sorted(files ^ available)}")
    state = source_state(modules)
    args = []
    for name in sorted(files):
        path = cover / name
        proof = path.with_suffix(".out.sha256")
        if path.is_symlink() or proof.is_symlink() or not path.is_file() or not proof.is_file():
            sys.exit(f"集成覆盖率和摘要必须是普通文件：{path}")
        with proof.open(encoding="utf-8") as stream:
            data = stream.read(1024)
        match = re.fullmatch(r"([a-f0-9]{64}) ([a-f0-9]{64}) (.+)\n", data)
        if not match or match[3] != name:
            sys.exit(f"集成覆盖率摘要无效：{proof}")
        source, expected, _ = match.groups()
        if source != state[0] or name not in available:
            reason = f"集成覆盖率与当前源码不符：{name}，如需合并请重跑 make test-integration"
            if required:
                sys.exit(reason)
            print(f">> {reason}。本轮仅按单元结果判定", file=sys.stderr)
            return [], None
        args += ["-integration", f"{expected}:{path}"]
    return args, (modules, state)


def cover_diff():
    cover = integration_dir()
    args, snapshot = verify(cover, os.environ.get("GITHUB_ACTIONS") == "true")
    summary = os.environ.get("SUMMARY")
    command = ["diffcover", *sys.argv[2:], *args]
    if not snapshot:
        if summary:
            command.extend(["-summary", summary])
        os.execvp("diffcover", command)

    # 汇总期间输入也可能变动，复核通过前不发布控制台与 CI 报告。
    Path("tmp").mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir="tmp") as folder:
        report = Path(folder) / "summary.md"
        if summary:
            command.extend(["-summary", report])
        result = subprocess.run(command, stdout=subprocess.PIPE)
        if result.returncode not in (0, 1):
            sys.exit(result.returncode)
        modules, state = snapshot
        if source_state(modules) != state:
            sys.exit("合并集成覆盖率期间源码发生变化，请重新运行门禁")
        if summary:
            with report.open("rb") as src:
                fd = os.open(summary, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
                with os.fdopen(fd, "ab") as dst:
                    shutil.copyfileobj(src, dst)
        sys.stdout.buffer.write(result.stdout)
        sys.exit(result.returncode)


if __name__ == "__main__":
    if sys.argv[1:] == ["check-dirs"]:
        integration_dir()
        if any(Path(os.environ["COVER_DIR"]).glob("*.out.sha256")):
            sys.exit("单元覆盖率目录混入集成摘要，请使用独立目录")
        sys.exit(0)
    if sys.argv[1:2] == ["cover-diff"]:
        cover_diff()
    shared = Path("/Users/Shared" if sys.platform == "darwin" else "/var/lock")
    run(shared / "starling-test-integration")
