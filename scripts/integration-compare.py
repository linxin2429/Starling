import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

from integration import package_inputs, source_state, workspace_modules


def coverage(path, names):
    blocks = {name: {} for name in names}
    if not path.is_file() or path.is_symlink():
        sys.exit("未生成覆盖率文件")
    with path.open(encoding="utf-8") as stream:
        if stream.readline() != "mode: atomic\n":
            sys.exit("覆盖率模式不符")
        for line in stream:
            row = re.fullmatch(r"(.+)/([^/]+\.go:\d+\.\d+,\d+\.\d+ \d+) (\d+)\n", line)
            if not row or row[1] not in blocks:
                sys.exit("覆盖率记录无效或包含候选包以外的代码")
            # 同一个块可能在多个测试程序中出现，保留行列和语句数，命中取并集。
            package = blocks[row[1]]
            package[row[2]] = package.get(row[2], False) or int(row[3]) > 0
    for name in names:
        if not blocks[name]:
            sys.exit(f"{name} 没有覆盖率语句块")
    return blocks


def run(go, cwd, names, tagged=False):
    flags = ["-count=1", "-tags", "integration"] if tagged else ["-trimpath", "-shuffle=on", "-count=1"]
    flags.append("-covermode=atomic")
    # SDK 单测和集成测试都在模块目录执行，覆盖率按整个模块统计。
    if cwd != Path.cwd():
        flags.append("-coverpkg=./...")
    tests = {name: Counter() for name in names}
    running, passed = Counter(), Counter()
    with tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"]) as folder:
        path = Path(folder).resolve() / "cover.out"
        args = [*go, "test", "-json", "-race", *flags, f"-coverprofile={path}", *names]
        # 只解析标准输出的事件。保留 Go 自身的错误，异常退出也由上下文等待子进程结束。
        with subprocess.Popen(args, cwd=cwd, stdout=subprocess.PIPE) as proc:
            for line in proc.stdout:
                try:
                    event = json.loads(line)
                except ValueError:
                    sys.exit("Go 测试输出不是有效的 JSON")
                if not isinstance(event, dict) or "Action" not in event:
                    sys.exit("Go 测试事件格式无效")
                action = event["Action"]
                if action not in ("run", "pass", "skip", "fail"):
                    continue
                name, test = event.get("Package"), event.get("Test")
                if not isinstance(name, str) or name not in tests:
                    sys.exit("Go 测试结果含未指定的包")
                if (action == "run" or test is not None) and (not isinstance(test, str) or not test):
                    sys.exit(f"{name} 测试名无效")
                if action in ("skip", "fail"):
                    label = f"{name} {test!r}" if test else name
                    sys.exit(f"{label} 测试跳过" if action == "skip" else f"{label} 测试失败")
                if action == "run":
                    running[name, test] += 1
                elif test:
                    if not running[name, test]:
                        sys.exit(f"{name} {test!r} 缺少测试开始记录")
                    running[name, test] -= 1
                    tests[name][test] += 1
                else:
                    passed[name] += 1
        if proc.returncode:
            sys.exit(f"{cwd} 的 go test 退出码为 {proc.returncode}")
        for name in names:
            if passed[name] != 1 or not tests[name]:
                sys.exit(f"{name} 缺少通过的包或用例结果")
        for (name, test), count in running.items():
            if count:
                sys.exit(f"{name} {test!r} 缺少测试完成记录")
        blocks = coverage(path, names)
    return {name: (tests[name], blocks[name]) for name in names}


def main():
    root, go = Path.cwd(), shlex.split(os.environ["GO"])
    modules = workspace_modules(root, go)
    inputs, groups, records = {}, defaultdict(list), {}
    before = source_state(modules, inputs)
    for module, _, name, record in package_inputs(root, go, modules, (), inputs):
        if record:
            if name in records:
                sys.exit(f"候选包重复：{name}")
            groups[module].append(name)
            records[name] = record
    if not records:
        sys.exit("没有可供对照的候选包")

    normal = [p for m, names in groups.items() if not m.startswith("sdk/") for p in names]
    plain = run(go, root, normal) if normal else {}
    for module, names in groups.items():
        if module.startswith("sdk/"):
            plain.update(run(go, root / module, names))
        tagged = run(go, root / module, names, tagged=True)
        for name in names:
            unit, integration = plain[name][0], tagged[name][0]
            for test in sorted(unit.keys() | integration.keys()):
                if unit[test] != integration[test]:
                    sys.exit(f"{name} {test!r} 单测执行 {unit[test]} 次，集成执行 {integration[test]} 次")
            unit, integration = plain[name][1], tagged[name][1]
            for block in sorted(unit.keys() | integration.keys()):
                if unit.get(block) != integration.get(block):
                    sys.exit(f"{name}/{block} 的覆盖率或命中不同，单测 {unit.get(block)}，集成 {integration.get(block)}")
    if source_state(modules) != before:
        sys.exit("对照期间源码发生变化")
    cases = sum(sum(t.values()) for t, _ in plain.values())
    blocks = sum(len(b) for _, b in plain.values())
    hits = sum(sum(b.values()) for _, b in plain.values())
    print(f"{len(records)} 个包、{cases} 个用例、{blocks} 个语句块、{hits} 个命中均一致", file=sys.stderr)
    for record in sorted(records.values(), key=lambda line: line.split("  ", 1)[1]):
        print(record)


if __name__ == "__main__":
    main()
