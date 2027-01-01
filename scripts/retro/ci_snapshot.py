"""读取离线的 GitHub Actions 快照。不使用网络或 gh。"""
from collections import Counter
import hashlib
import json
from pathlib import Path
import re

BAD = {"failure", "timed_out", "startup_failure", "action_required"}


def flatten(data):
    if isinstance(data, dict) and "workflow_runs" in data:
        rows = data["workflow_runs"]
        if not isinstance(rows, list):
            raise ValueError("workflow_runs 应为数组")
        yield from flatten(rows)
    elif isinstance(data, list):
        for elem in data:
            if isinstance(elem, list) or isinstance(elem, dict) and "workflow_runs" in elem:
                yield from flatten(elem)
            elif isinstance(elem, dict):
                yield elem
            else:
                raise ValueError("CI 数组元素应为对象")
    else:
        raise ValueError("需要 gh run list 数组或 REST 工作流列表")


def collect_ci(source, shas):
    index, ignored, warnings = {}, Counter(), set()
    identities = {}
    fingerprint = None
    if source:
        content = Path(source).read_bytes()
        fingerprint = hashlib.sha256(content).hexdigest()
        for i, row in enumerate(flatten(json.loads(content)), 1):
            sha = row.get("head_sha", row.get("headSha"))
            branch = row.get("head_branch", row.get("headBranch"))
            event = row.get("event")
            path = row.get("path")
            name = row.get("workflowName") or row.get("name")
            if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha):
                raise ValueError(f"CI 第 {i} 项缺少完整提交号")
            if sha not in shas:
                ignored["outside_range"] += 1
                continue
            if not all(isinstance(v, str) and v for v in (branch, event, path or name)):
                raise ValueError(f"CI 第 {i} 项缺少分支、事件或工作流")
            if branch != "main":
                ignored["other_branch"] += 1
                continue
            if event not in ("push", "workflow_dispatch"):
                ignored["other_event"] += 1
                continue
            matches = (path.split("@")[0] == ".github/workflows/ci.yml" if path
                       else name.casefold() in {"ci", "ci.yml", ".github/workflows/ci.yml"})
            if not matches:
                ignored["other_workflow"] += 1
                continue
            run_id = row.get("databaseId", row.get("id"))
            attempt = row.get("run_attempt", row.get("attempt"))
            conclusion = row.get("conclusion")
            if not str(run_id).isdigit() or int(run_id) < 1 or "conclusion" not in row:
                raise ValueError(f"CI 第 {i} 项缺少有效的运行 ID 或 conclusion 字段")
            if not conclusion and row.get("status") not in (
                    "in_progress", "queued", "pending", "waiting", "requested"):
                raise ValueError(f"CI 第 {i} 项缺少结论或有效的未完成状态")
            if conclusion not in (None, "", "success", "cancelled", "skipped", "neutral",
                                  "stale", *sorted(BAD)):
                raise ValueError("未识别的 CI 结论，请核对输入")
            if not isinstance(row.get("jobs", []), list):
                raise ValueError("jobs 应为数组")
            if attempt is None:
                warnings.add("快照缺少部分重跑序号，无法确认之前的结果")
            elif type(attempt) is not int or attempt < 1:
                raise ValueError("重跑序号应为正整数")
            key = (int(run_id), attempt)
            identity = (sha, event, attempt is None)
            if identities.setdefault(int(run_id), identity) != identity:
                raise ValueError("同一运行 ID 的提交、事件或重跑序号口径不同")
            run = dict(id=int(run_id), attempt=attempt, sha=sha, event=event,
                       conclusion=conclusion or "pending", created_at=row.get("created_at", row.get("createdAt")),
                       url=row.get("html_url", row.get("url")),
                       failed_jobs=[j.get("name") for j in row.get("jobs", [])
                                    if isinstance(j, dict) and j.get("conclusion") in BAD])
            if key in index:
                if index[key] != run:
                    raise ValueError("同一 CI 运行与重跑序号有冲突，请核对输入")
                ignored["duplicate"] += 1
            index[key] = run
    runs = sorted(index.values(), key=lambda r: (r["id"], r["attempt"] or 0))
    for r in runs:
        a = r["attempt"]
        if a and a > 1 and (r["id"], a - 1) not in index:
            warnings.add("存在未导出的早期重跑，成功的最后一次不能证明此前没有失败")
    missing = sorted(set(shas) - {r["sha"] for r in runs})
    if missing:
        warnings.add("有提交未匹配到运行，可能未推送、批量推送或快照不全")
    failures = [r for r in runs if r["conclusion"] in BAD]
    return dict(status="snapshot" if source else "not_provided",
                input_sha256=fingerprint, runs=runs, failures=failures,
                failed_run_count=len({r["id"] for r in failures}) if source else None,
                failed_attempt_count=len(failures) if source else None,
                conclusions=dict(Counter(r["conclusion"] for r in runs)),
                unmatched_shas=missing, ignored=dict(ignored), warnings=sorted(warnings))
