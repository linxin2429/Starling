"""只在新建的测试目录生成合成历史。"""
import json
import os
from pathlib import Path
import subprocess

HEADER = """# 未解决的问题

## 1. 缺陷

### 1.2 测试与工具

| 问题 | 来源 | 现状与下一步 |
|---|---|---|
"""
A = "docs/0101-old.md"
B = "docs/0102-repair.md"
C = "docs/0103-verify.md"
REG = "docs/open-issues.md"
TEMP = "| 一次性项 | 0102 | 核实 |\n"
TEST = "TestDelivery 偶发失败"
FILE = "pkg/含 空格.go"


def git(root, *args):
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
               GIT_AUTHOR_DATE="2026-12-30T10:00:00+08:00",
               GIT_COMMITTER_DATE="2026-12-30T10:00:00+08:00")
    return subprocess.check_output(
        ["git", "-c", "user.name=Example", "-c", "user.email=demo@example.invalid",
         "-c", "core.hooksPath=" + os.devnull, "-C", str(root), *args], env=env
    ).decode().strip()


def init(root):
    root.mkdir()
    git(root, "init", "-q", "--object-format=sha1", "-b", "main")


def commit(root, changes, message):
    for name, body in changes.items():
        path = root / name
        path.parent.mkdir(exist_ok=True, parents=True)
        if body is None:
            path.unlink()
        else:
            path.write_text(body, encoding="utf-8")
    git(root, "add", "-A")
    git(root, "commit", "-qm", message)
    return git(root, "rev-parse", "HEAD")


def doc(n, title):
    return f"""# {n} {title}

### 1.1 背景与目标
边界条件需要核实。
### 1.3 方案要点
不应导出的方案内容
### 2.3 验证结果
- make ci 失败，`queue.go:12` 报告 `ifElseChain`。
### 2.4 遗留问题与后续事项
<!-- 未完成时登记 -->
- {TEST}
- {TEST}
"""


def row(ids):
    return f"| {TEST} | {ids} | 待核实 |\n"


def run(sha, n, outcome="failure", **more):
    return dict(headSha=sha, databaseId=n, attempt=1, workflowName="ci", headBranch="main",
                event="push", conclusion=outcome) | more


def example(root):
    init(root)
    base = commit(root, {REG: HEADER + row("0101") + "| 旧条目 | 0101 | 待判定 |\n",
                         A: doc("0101", "历史"), FILE: "v0"},
                  "fix(repo): excluded base\n\nRefs: " + A)
    middle = commit(root, {REG: HEADER + row("0101、0102、0102") + TEMP, B: doc("0102", "修复"),
                           FILE: "v1", "pkg/queue_test.go": "example"},
                    "fix(queue)!: bound the queue\n\n背景：确认边界。\n\nRefs: " + B)
    end = commit(root, {REG: HEADER + row("0101、0102、[0103](0103-verify.md)") +
                        "| 新增项 | 0103 | 待复查 |\n", C: doc("0103", "修正断言"), FILE: "v2"},
                 "test(queue): correct assertions\n\nRefs: " + C)
    data = [run(middle, 9, jobs=[{"name": "lint", "conclusion": "failure"}]),
            run(middle, 9, "success", attempt=2), run(end, 10, "cancelled"),
            run(base, 7), run(end, 12, event="pull_request")]
    (root.parent / "runs.json").write_text(json.dumps(data), encoding="utf-8")
    return base, middle, end
