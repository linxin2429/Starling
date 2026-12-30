import fcntl
import hashlib
import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from functools import partial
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


def source_state(modules, inputs=None):
    source = hashlib.sha256()
    versions = []
    for path in source_files(modules):
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            sys.exit(f"源码必须是普通文件：{path}")
        # 内容摘要跨检出目录比较。执行期间再比对本机文件身份，识别改动后恢复原文。
        versions.append((info.st_dev, info.st_ino, info.st_ctime_ns))
        record = os.fsencode(path) + b"\0" + digest(path)
        source.update(record)
        if inputs is not None:
            inputs[path] = record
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


INPUT_FILES = ("GoFiles", "EmbedFiles", "CgoFiles", "CFiles", "CXXFiles", "MFiles", "HFiles",
               "FFiles", "SFiles", "SwigFiles", "SwigCXXFiles", "SysoFiles")


def package_graph(go, patterns, flags, locks):
    # -test 生成的 .test 主包引用包内及包外测试的实际构建版本，包括各自的传递依赖。
    fields = ("ImportPath,Dir,Match,ForTest,Imports,ImportMap,CgoCFLAGS,CgoCPPFLAGS,CgoCXXFLAGS,"
              "CgoFFLAGS,CgoLDFLAGS,CgoPkgConfig," + ",".join(INPUT_FILES))
    result = subprocess.run(
        [*go, "list", "-race", "-test", "-deps", *flags, "-json=" + fields, *patterns],
        pass_fds=locks, stdout=subprocess.PIPE, text=True,
    )
    if result.returncode or not result.stdout.strip():
        sys.exit("无法取得 Go 测试包及依赖清单")
    # go list 输出的是连续的 JSON 对象。
    packages = {}
    decoder = json.JSONDecoder()
    space = re.compile(r"\s*")
    pos = 0
    while pos < len(result.stdout):
        entry, pos = decoder.raw_decode(result.stdout, pos)
        pos = space.match(result.stdout, pos).end()
        # 与工作区模块使用同一实际路径，不能只转换选中的包而遗漏依赖。
        if "Dir" in entry:
            entry["Dir"] = os.path.realpath(entry["Dir"])
        if entry["ImportPath"] in packages:
            # 真实的 foo.test 包可以和 foo 的测试主包同名，保留本轮原范围。
            return None
        packages[entry["ImportPath"]] = entry
    return packages


def test_fingerprint(root, module_dir, package, plain, tagged, inputs, build):
    # 单测只统计本包。只要测试还会执行模块内其他包，就保留整包的跨包覆盖率。
    main = package + ".test"
    todo = [package, main]
    seen = set()
    files = set()
    while todo:
        name = todo.pop()
        if name in seen or name == "C":
            continue
        seen.add(name)
        entry = tagged.get(name)
        if not entry or not entry.get("Dir") or plain.get(name) != entry:
            return None
        directory = entry["Dir"]
        if directory != tagged[package]["Dir"] and (
                directory == module_dir or directory.startswith(module_dir + os.sep)):
            return None
        # 测试主包由 Go 生成。其余工作区输入必须能在本轮已校验的源码中找到。
        if name != main and directory.startswith(str(root) + os.sep):
            base = Path(directory).relative_to(root)
            for field in INPUT_FILES:
                files.update(base / filename for filename in entry.get(field, []))
        todo.extend(entry.get("Imports", []))
    if not files or any(path not in inputs for path in files):
        return None
    result = build.copy()
    for path in sorted(files):
        result.update(inputs[path])
    return result.hexdigest()


def package_inputs(root, go, modules, locks, inputs):
    # 实测这些模块的语句块命中随轮次变化，保留原执行范围。
    retained = {"test", "services/script", "services/push", "sdk/device-go"}
    patterns = {f"./{m}/...": m for m in modules if m not in retained}
    if not patterns:
        return
    flags = subprocess.run([*go, "env", "-json", "GOFLAGS", "GOOS", "GOARCH", "GOAMD64",
                            "CGO_ENABLED", "GOEXPERIMENT", "GOVERSION"], pass_fds=locks, stdout=subprocess.PIPE)
    if flags.returncode:
        sys.exit("无法核对 Go 测试参数")
    if json.loads(flags.stdout)["GOFLAGS"]:
        print(">> 检测到自定义 GOFLAGS，保留原有集成测试范围", file=sys.stderr)
        return
    build = hashlib.sha256(flags.stdout)
    for path, record in inputs.items():
        if path.name in ("go.work", "go.work.sum", "go.mod", "go.sum"):
            build.update(record)
    plain = package_graph(go, patterns, ["-trimpath"], locks)
    tagged = package_graph(go, patterns, ["-tags", "integration"], locks)
    if not plain or not tagged:
        print(">> 测试包导入路径重名，保留原有集成测试范围", file=sys.stderr)
        return
    for name, entry in tagged.items():
        if entry.get("ForTest") or not entry.get("Match"):
            continue
        for pattern in entry["Match"]:
            module = patterns[pattern]
            base = root / module
            path = Path(entry["Dir"]).relative_to(base)
            arg = "." if path == Path(".") else f"./{path}"
            # 配置样例、运行时夹具和 Go 自动读取的 fuzz 语料不在构建清单中。
            stamp = None
            if path.name != "conf" and not (base / path / "testdata").exists():
                stamp = test_fingerprint(root, str(base), name, plain, tagged, inputs, build)
            yield module, arg, name, f"{stamp}  {Path(module) / path}" if stamp else None


def integration_targets(root, go, modules, locks, inputs):
    verified = set((root / "scripts/integration-verified.txt").read_text(encoding="utf-8").splitlines())
    targets = {m: ["./..."] for m in modules}
    keep = {m: [] for m in modules}
    removed = {m: [] for m in modules}
    for module, arg, _, record in package_inputs(root, go, modules, locks, inputs):
        if record in verified:
            removed[module].append(arg)
        else:
            keep[module].append(arg)
    for module in modules:
        # 不生成空命令，模块仍须由真实 go test 产出覆盖率。
        if keep[module] and removed[module]:
            targets[module] = sorted(keep[module])
            print(f">> {module} 交由单测执行的包：{' '.join(sorted(removed[module]))}", flush=True)
    return targets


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


# 耗时最长的模块先开始，避免其他通道都空闲后才轮到它们。只影响先后，新模块不必登记。
LONG_MODULES = ("services/data", "test", "services/rule", "pkg", "services/processor", "services/device",
                "services/command")
# 与其他模块争用处理器会改变结论的模块，在其余模块全部通过后逐个独占执行。
# IAM 要求三种登录失败的耗时中位数相差不到 10%，防止由此判断用户是否存在。
EXCLUSIVE_MODULES = ("services/iam",)


def cpus():
    # 按进程亲和性计数，不识别容器的 CPU 配额。macOS 没有亲和性接口。
    return len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count() or 1


def capacity(count):
    # 集成测试大多在等待容器和计时器。每四个核开一条通道，四核运行器仍逐个执行模块。
    # GOMAXPROCS 表示本轮的包并行总量，由各通道平分，每条至少两个包。Go 把无效值当作未设置。
    value = os.environ.get("GOMAXPROCS", "")
    total = int(value) if value.isdigit() and int(value) else cpus()
    lanes = os.environ.get("IT_LANES") or str(max(1, min(4, cpus() // 4, total // 2)))
    if not lanes.isdigit() or not int(lanes):
        sys.exit("IT_LANES 必须是正整数")
    lanes = min(int(lanes), count)
    return lanes, max(1, total // lanes)


def plan(selected):
    # 返回先后执行的各组模块，以及每组的通道数和每条通道的包并行度。
    lanes, packages = capacity(len(selected))
    if lanes == 1:
        return [(selected, lanes, packages)]
    shared = [m for m in LONG_MODULES if m in selected]
    shared += [m for m in selected if m not in shared and m not in EXCLUSIVE_MODULES]
    groups = [shared] + [[m] for m in selected if m in EXCLUSIVE_MODULES]
    return [(names, *capacity(len(names))) for names in groups if names]


def run_modules(names, lanes, execute):
    # 任一模块失败后不再开始新模块，已开始的正常收尾，由它们自行回收容器。
    # execute 在取得退出码后立即设置 stop，等待显示日志期间其他通道也不能再开始。
    stop = threading.Event()
    failed = []

    def lane(name):
        if stop.is_set():
            return
        code = 1
        try:
            code = execute(name, stop)
        finally:
            if code:
                stop.set()
                failed.append((name, code))

    with ThreadPoolExecutor(lanes) as pool:
        try:
            tasks = [pool.submit(lane, name) for name in names]
            for task in tasks:
                task.result()
        except BaseException as exc:
            stop.set()
            if isinstance(exc, KeyboardInterrupt):
                try:
                    print(">> 已中断，等待已开始的模块结束。再按一次 Ctrl-C 立即退出", file=sys.stderr, flush=True)
                    pool.shutdown()
                except KeyboardInterrupt:
                    # 正常退出仍会等待线程。与被直接终止时相同，由剩余的 Go 命令持锁。
                    os._exit(130)
            raise
    if failed:
        print(f">> 集成测试失败：{' '.join(name for name, _ in failed)}", file=sys.stderr)
        sys.exit(failed[0][1])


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

        # 参数无效时保留上一轮的覆盖率。
        groups = plan(selected)
        pending = stack.enter_context(profiles(integration_dir()))
        inputs = {}
        state = source_state(modules, inputs)
        targets = integration_targets(root, go, selected, locks, inputs)
        output = threading.Lock()

        def execute(name, stop, lanes, packages):
            profile = pending / profile_name(name)
            # 模块间不能共用 -coverpkg=./...。测试结果依赖真实容器，始终重新执行。
            command = [*go, "test", f"-p={packages}", "-race", "-count=1", "-tags", "integration",
                       "-covermode=atomic", "-coverpkg=./...", f"-coverprofile={profile}", *targets[name]]
            with output:
                # 等待其他模块显示日志期间可能已有失败。
                if stop.is_set():
                    return 0
                print(f">> test-integration {name}", flush=True)
            begin = time.monotonic()
            if lanes == 1:
                code = subprocess.run(command, cwd=root / name, pass_fds=locks).returncode
            else:
                # 输出先写入文件，结束后整段显示，避免各模块的日志交错。运行中可直接查看该文件。
                with (pending.parent / profile.with_suffix(".log").name).open("w+b") as log:
                    code = subprocess.run(command, cwd=root / name, pass_fds=locks,
                                          stdout=log, stderr=subprocess.STDOUT).returncode
                    if code:
                        stop.set()
                    log.seek(0)
                    with output:
                        result = "失败" if code else "通过"
                        print(f">> {name} {result}，用时 {time.monotonic() - begin:.0f} 秒", flush=True)
                        shutil.copyfileobj(log, sys.stdout.buffer)
                        sys.stdout.buffer.flush()
            if code:
                return code
            if not profile.is_file() or profile.is_symlink() or profile.stat().st_size == 0:
                sys.exit(f"{name} 没有生成集成覆盖率")
            proof = profile.with_suffix(".out.sha256")
            proof.write_text(f"{state[0]} {digest(profile).hex()} {profile.name}\n", encoding="utf-8")
            return 0

        for names, lanes, packages in groups:
            run_modules(names, lanes, partial(execute, lanes=lanes, packages=packages))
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
