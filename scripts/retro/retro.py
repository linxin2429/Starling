#!/usr/bin/env python3
"""Starling 主干复盘证据收集器。"""
import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import re
import sys

from ci_snapshot import collect_ci
from issues import (CI, FAIL, difference, extract_record, parse_register, record_signals,
                    repeat_rows)
from repository import Repo, REGISTER, RECORD

VERSION = "1.0.0"
FIX = re.compile(r"^fix(?:\([^)]+\))?!?:\s+", re.I)
HINT = re.compile(r"\b(?:fix|repair|correct|resolve|prevent|revert|hotfix)\b"
                  r"|修复|修正|修补|纠正|修好", re.I)
INCIDENTAL = re.compile(r"复盘|修复前|修复后|没有修复|尚未修复|未修复|另行修复|不修复|修复提交|回退手册|独立审查")


def fix_line(text):
    return bool(HINT.search(text) and not INCIDENTAL.search(text))


def fixes(commits, records):
    by_sha = defaultdict(list)
    for rec in records:
        if rec["in_range"]:
            by_sha[rec["at"]].append(rec)
    result = []
    for c in commits:
        lines = c["message"].splitlines()
        subject = lines[0] if lines else ""
        explicit = bool(FIX.match(subject))
        evidence = [dict(source="commit", line=i, text=s)
                    for i, s in enumerate(lines, 1)
                    if not s.startswith(("Refs:", "背景", "验证")) and fix_line(s)]
        for rec in by_sha[c["sha"]]:
            if fix_line(rec["title"]):
                evidence.append(dict(source=rec["path"], line=1, text=rec["title"]))
        if not (explicit or evidence):
            continue
        result.append(dict(sha=c["sha"], before=c["parents"][0], subject=subject,
                           kind="fix" if explicit else "candidate", signals=evidence,
                           records=sorted(set(c["refs"]) | {r["path"] for r in by_sha[c["sha"]]}),
                           test_paths=[f["path"] for f in c["files"] if
                                       f["path"].endswith("_test.go") or
                                       f["path"].startswith("test/")]))
    return result


def hotspots(commits, minimum):
    touches = defaultdict(list)
    for c in commits:
        for path in sorted({f["path"] for f in c["files"]}):
            touches[path].append(c["sha"])
    return [dict(path=p, count=len(v), commits=v) for p, v in
            sorted(touches.items(), key=lambda pair: (-len(pair[1]), pair[0]))
            if len(v) >= minimum]


def documents(repo, start, end, commits, exclude, warnings):
    tree = repo.docs(start)
    blobs = repo.read_blobs(sorted(set(tree.values())))
    record_changes = []
    initial = tree.get(REGISTER)
    base_rows = parse_register(blobs[initial]) if initial else []
    rows, events, records, seen = base_rows, [], [], set()
    if not initial:
        warnings.append("基线不存在清单，首次建表的存量不代表本周新产生的问题")

    def add_record(path, at, active, index):
        key = (path, index[path])
        if key in seen:
            return
        seen.add(key)
        rec = extract_record(path, blobs[index[path]], index[path], at, active)
        records.append(rec)
        if active and "leftovers" not in rec["sections"]:
            warnings.append(f"{at[:12]} {path} 未识别到遗留小节")
    # 基线只用来找跨区间重复。先处理区间内版本，避免重复导出同一对象。
    base_docs = tree.copy()
    for c in commits:
        sha = c["sha"]
        touched = {f[k] for f in c["files"] for k in ("path", "old_path") if k in f}
        if any(p == REGISTER or RECORD.fullmatch(p) for p in touched):
            prev = tree
            tree = repo.docs(sha)
            blobs.update(repo.read_blobs(sorted(set(tree.values()) - blobs.keys())))
            for path in sorted(p for p in touched if RECORD.fullmatch(p)):
                old, new = prev.get(path), tree.get(path)
                if old == new:
                    continue
                change = dict(sha=sha, before=c["parents"][0], path=path, old_blob=old, new_blob=new)
                for field, oid in (("old_items", old), ("new_items", new)):
                    change[field] = (extract_record(path, blobs[oid], oid, sha, True)["leftovers"]
                                     if oid else [])
                record_changes.append(change)
            if prev.get(REGISTER) != tree.get(REGISTER):
                after = parse_register(blobs[tree[REGISTER]]) if REGISTER in tree else []
                delta = difference(rows, after)
                changed = delta["added"] + [u["after"] for u in delta["updated"]]
                events.append(dict(sha=sha, before=c["parents"][0],
                                   old_blob=prev.get(REGISTER), new_blob=tree.get(REGISTER),
                                   delta=delta,
                                   repeated_changes=repeat_rows(changed, exclude)))
                rows = after
        paths = {p for p in touched if RECORD.fullmatch(p) and p in tree}
        if not paths:
            warnings.append(f"{sha[:12]} 未发现新增或修改的改动记录")
        for path in sorted(paths | set(c["refs"])):
            if path not in tree:
                warnings.append(f"{sha[:12]} 引用的记录不存在 {path}")
                continue
            add_record(path, sha, True, tree)
    final = tree.get(REGISTER)
    if not final:
        warnings.append("截止点不存在清单，请勿将条目消失解释为问题已解决")
    if repo.docs(end) != tree:
        raise ValueError("文档索引与截止点不一致")
    for path in sorted(base_docs):
        if RECORD.fullmatch(path):
            add_record(path, start, False, base_docs)
    repeats, mentions = record_signals(records, exclude)
    keep = {(hit["path"], hit["at"]) for r in repeats for hit in r["locations"]}
    selected = [r for r in records if r["in_range"] or (r["path"], r["at"]) in keep]
    issues = dict(path=REGISTER, base_blob=initial, end_blob=final, base_count=len(base_rows),
                  end_count=len(rows), end_rows=rows, record_changes=record_changes,
                  net=difference(base_rows, rows), events=events)
    registry = repeat_rows(rows, exclude)
    duplicates = dict(excluded_sources=sorted(exclude), active=registry,
                      at_least_two=sum(r["count"] >= 2 for r in registry),
                      at_least_three=sum(r["count"] >= 3 for r in registry),
                      record_candidates=repeats)
    return selected, issues, duplicates, mentions


def collect(repo, span, snapshot, minimum, exclude):
    start, end, main, shas = repo.history(span)
    warnings = []
    ci = collect_ci(snapshot, set(shas))
    commits = [repo.commit(sha) for sha in shas]
    if any(len(c["parents"]) != 1 for c in commits):
        warnings.append("历史包含非 squash 合并，按第一父提交计算落地主干的净变动")
    records, issues, duplicates, mentions = documents(repo, start, end, commits, exclude, warnings)
    ci["text_candidates"] = [dict(source="record", **m) for m in mentions]
    for c in commits:
        for i, line in enumerate(c["message"].splitlines(), 1):
            if CI.search(line) and FAIL.search(line):
                ci["text_candidates"].append(dict(source="commit", at=c["sha"], line=i, text=line))
    found = fixes(commits, records)
    hot = hotspots(commits, minimum)
    if not snapshot:
        warnings.append("未提供离线 CI 快照，主干失败次数未知")
    summary = dict(commits=len(commits), fixes=sum(f["kind"] == "fix" for f in found),
                   other_fix_candidates=sum(f["kind"] == "candidate" for f in found),
                   hot_paths=len(hot), registered=issues["end_count"],
                   unverified=sum(r["unverified"] for r in issues["end_rows"]),
                   added=len(issues["net"]["added"]), removed=len(issues["net"]["removed"]),
                   updated=len(issues["net"]["updated"]), repeated=duplicates["at_least_two"],
                   three_or_more=duplicates["at_least_three"], ci_failed_runs=ci["failed_run_count"])
    manifest = dict(schema="starling.retro/v1", version=VERSION, base_exclusive=start,
                    end_inclusive=end, local_main=main, history="first-parent",
                    min_touches=minimum, excluded_sources=sorted(exclude),
                    summary=summary, warnings=warnings + ci["warnings"])
    review = dict(max_actions=3, actions=[], unresolved=[], ci_findings=[],
                  fixes=[dict(sha=f["sha"], before=f["before"], kind=f["kind"],
                              confirmed_fix=None, introduced_by=None, earliest_gate=None,
                              why_missed=None, evidence=[], counterevidence=[],
                              replay=dict(status="not_run", command=None, before_result=None,
                                          after_result=None)) for f in found])
    return manifest, {"commits": commits, "fixes": found, "records": records, "issues": issues,
                      "duplicates": duplicates, "ci": ci, "hotspots": hot, "review": review}


def encode(obj):
    return (json.dumps(obj, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False)
            + "\n").encode("utf-8")


def publish(out, manifest, tables):
    # 只创建新目录，不覆盖旧证据。清单最后写入，缺少清单的包不完整。
    files = {name + ".json": encode(value) for name, value in tables.items()}
    files["REVIEW.md"] = Path(__file__).with_name("REVIEW.md").read_bytes()
    manifest["files"] = {k: hashlib.sha256(v).hexdigest() for k, v in files.items()}
    files["manifest.json"] = encode(manifest)
    out.mkdir(mode=0o700)
    for name, data in files.items():
        with (out / name).open("xb") as f:
            f.write(data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, help="本地 Starling 工作树")
    parser.add_argument("--range", required=True, dest="span", help="BASE..END，左开右闭")
    parser.add_argument("--out", required=True, help="仓库外的新目录，父目录须存在")
    parser.add_argument("--ci", help="本地 GitHub Actions JSON 快照")
    parser.add_argument("--min-touches", type=int, default=2, help="热点文件的最少提交数")
    parser.add_argument("--exclude-source", action="append", default=[], help="重复计数排除编号，可重复")
    args = parser.parse_args()
    if args.min_touches < 1 or any(not re.fullmatch("[0-9]{4}", x) for x in args.exclude_source):
        parser.error("热点阈值须为正数，排除编号须为四位数字")
    try:
        repo = Repo(args.repo)
        out = repo.check_output(args.out)
        manifest, tables = collect(repo, args.span, args.ci, args.min_touches, set(args.exclude_source))
        publish(out, manifest, tables)
        print(json.dumps(manifest["summary"], ensure_ascii=False))
        if manifest["warnings"]:
            print("有数据缺口或提示，详见 manifest.json 的 warnings", file=sys.stderr)
    except (ValueError, OSError, RuntimeError, TypeError, AttributeError) as error:
        print(f"收集失败：{error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
