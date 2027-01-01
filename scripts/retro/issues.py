"""解析 Starling 清单和改动记录，以不同编号为统计单位。"""
from collections import defaultdict
import re
import unicodedata

from repository import RECORD

FLAKY = re.compile(r"偶发|间歇|不稳定|时好时坏|flak(?:e|y|iness)|intermittent", re.I)
FAIL = re.compile(r"失败|未通过|未全部通过|超时|退出码\s*[1-9]|告警|报错|\bfail(?:ed|ure)?\b", re.I)
CI = re.compile(r"make\s+(?:-\S+\s+)*ci\b|\bCI\b|主干|GitHub|lint-go", re.I)


def normalize(value):
    return re.sub(r"[\s`*]+", "", unicodedata.normalize("NFKC", value)).rstrip("。.")


def sources(cell):
    plain = re.sub(r"\[(\d{4})\]\([^)]+\)", r"\1", cell).replace("`", "")
    result = set()
    for token in re.split(r"[、,，;；\s]+", plain.strip()):
        match = re.fullmatch(r"([0-9]{4})(?:[~～–—-]([0-9]{4}))?", token)
        if not match:
            raise ValueError("来源栏应为四位记录号、链接或编号范围")
        start, end = match.groups()
        if end and int(end) < int(start):
            raise ValueError("来源范围倒置")
        result.update(f"{n:04d}" for n in range(int(start), int(end or start) + 1))
    return sorted(result)


def parse_register(body):
    rows, header, section, sub = [], False, "", ""
    active = False
    for ln, raw in enumerate(body.splitlines(), 1):
        line = raw.strip()
        if line.startswith("## "):
            section, sub = line[3:], ""
        if line.startswith("### "):
            sub = line[4:]
        if not line.startswith("|"):
            active = False
            continue
        cells = [v.strip().replace("\\|", "|") for v in
                 re.split(r"(?<!\\)\|", line[1:].removesuffix("|"))]
        if len(cells) == 3 and cells[:2] == ["问题", "来源"]:
            active = header = True
            continue
        if active and all(re.fullmatch(r":?-{3,}:?", x) for x in cells):
            continue
        if not active or len(cells) != 3 or not normalize(cells[0]):
            raise ValueError(f"清单第 {ln} 行不符合三列表格格式")
        try:
            ids = sources(cells[1])
        except ValueError as error:
            raise ValueError(f"清单第 {ln} 行的{error}") from error
        rows.append(dict(line=ln, section=section, subsection=sub, problem=cells[0],
                         sources=ids, detail=cells[2], unverified="待核实" in line))
    if not header:
        raise ValueError("清单存在却未找到问题表头，不能推断全部删除")
    return rows


def grouped(rows):
    result = defaultdict(list)
    for row in rows:
        result[normalize(row["problem"])].append(row)
    return result


def difference(before, after):
    old, new = grouped(before), grouped(after)
    added, removed, updated = [], [], []
    for key in sorted(old.keys() | new.keys()):
        left, right = old[key][:], new[key][:]
        # 先消去只有行号变化的相同条目，避免将排序调整识别成新登记。
        for row in left[:]:
            same = next((r for r in right if (r | {"line": row["line"]}) == row), None)
            if same:
                left.remove(row)
                right.remove(same)
        if len(left) == len(right) == 1:
            a, b = left[0], right[0]
            updated.append(dict(before=a, after=b,
                                sources_added=sorted(set(b["sources"]) - set(a["sources"])),
                                sources_removed=sorted(set(a["sources"]) - set(b["sources"]))))
        else:
            removed.extend(left)
            added.extend(right)
    return dict(added=added, removed=removed, updated=updated)


def repeat_rows(rows, exclude):
    results = []
    for group in grouped(rows).values():
        raw = sorted({n for r in group for n in r["sources"]})
        counted = sorted(set(raw) - exclude)
        if len(raw) < 2 and len(group) < 2:
            continue
        results.append(dict(problem=group[0]["problem"], lines=[r["line"] for r in group],
                            raw_sources=raw, counted_sources=counted, count=len(counted),
                            duplicate_rows=len(group) > 1, review_check=len(counted) >= 3,
                            investigate_flaky=len(counted) >= 2 and any(
                                FLAKY.search(r["problem"] + r["detail"]) for r in group)))
    return sorted(results, key=lambda r: (-r["count"], r["lines"][0]))


def extract_record(path, body, oid, sha, in_range):
    # 只给复盘者背景及验证、遗留证据，跳过方案要点。
    selected = defaultdict(list)
    current, fence = None, None
    found = set()
    for i, raw in enumerate(re.sub(r"<!--[\s\S]*?-->", lambda m: "\n" * m[0].count("\n"),
                                   body).splitlines(), 1):
        line = raw.strip()
        if line.startswith(("```", "~~~")):
            if fence is None:
                fence = line[:3]
            elif line.startswith(fence):
                fence = None
            continue
        if fence or not line:
            continue
        head = re.match(r"^(#+)\s+(.+)", line)
        if head and len(head[1]) <= 3:
            title = head[2]
            current = None
            if "背景" in title:
                current = "background"
            elif "遗留" in title or "后续事项" in title:
                current = "leftovers"
            elif "验证结果" in title or "测试结果" in title or re.match(r"2\.3\s", title):
                current = "verification"
            if current:
                found.add(current)
            continue
        if current and line not in ("无", "无。", "- 无", "- 无。"):
            selected[current].append(dict(line=i, text=line))
    return dict(id=RECORD.fullmatch(path)[1], path=path, blob=oid, at=sha,
                in_range=in_range, title=body.split("\n")[0].strip("# "),
                sections=sorted(found), **{k: selected[k] for k in
                                          ("background", "verification", "leftovers")})


def signatures(text):
    # 只取可复核的标识符，不把相似词自动认定为同一缺陷。
    for test in re.findall(r"\b(?:Test|Fuzz)[A-Z][A-Za-z0-9_]*", text, re.ASCII):
        yield "test", test
    for path in re.findall(r"[\w./-]+\.(?:go|sql|sh|py|proto|ya?ml|ts|rs)\b", text, re.ASCII):
        yield "file", path.rsplit("/", 1)[-1]
    if FAIL.search(text) or FLAKY.search(text):
        for symbol in re.findall(r"`([a-z]+[A-Z]\w+)`", text, re.ASCII):
            yield "symbol", symbol


def record_signals(records, exclude):
    groups, mentions = defaultdict(dict), []
    for rec in records:
        n = rec["id"]
        for field in ("verification", "leftovers"):
            for item in rec[field]:
                s = item["text"]
                loc = dict(record=n, path=rec["path"], at=rec["at"], line=item["line"],
                           in_range=rec["in_range"], flaky=bool(FLAKY.search(s)))
                if rec["in_range"] and CI.search(s) and FAIL.search(s):
                    mentions.append(dict(**loc, text=s))
                if n in exclude or (field == "verification" and not (FAIL.search(s) or loc["flaky"])):
                    continue
                keys = set(signatures(s))
                plain = normalize(s.lstrip("-* "))
                if field == "leftovers" and len(plain) >= 10 and "open-issues.md" not in plain:
                    keys.add(("same_text", plain))
                for key in keys:
                    old = groups[key].get(n)
                    if old is None or (loc["in_range"], loc["flaky"]) > (old["in_range"], old["flaky"]):
                        groups[key][n] = loc
    candidates = []
    for (kind, key), hits in sorted(groups.items()):
        if len(hits) < 2 or not any(x["in_range"] for x in hits.values()):
            continue
        candidates.append(dict(kind=kind, key=key, count=len(hits), records=sorted(hits),
                               review_check=len(hits) >= 3,
                               investigate_flaky=sum(x["flaky"] for x in hits.values()) >= 2,
                               locations=[hits[n] for n in sorted(hits)]))
    return candidates, mentions
