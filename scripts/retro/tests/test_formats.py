"""清单语法、重复计数和离线运行快照的边界。"""
import json
from pathlib import Path
import tempfile
import unittest

from ci_snapshot import collect_ci
from issues import (difference, extract_record, parse_register, record_signals,
                    repeat_rows, sources)
from tests.fixture import HEADER, row, run

SHA = "a" * 40


class Tables(unittest.TestCase):
    def test_ranges_links_and_last_section(self):
        self.assertEqual(sources("0001～0003、[0004](0004-x.md),0001"),
                         ["0001", "0002", "0003", "0004"])
        body = HEADER.replace("现状与下一步", "现状与建议") + r"| a\|b | 0001 | 等待 |"
        self.assertEqual(parse_register(body)[0]["problem"], "a|b")

    def test_invalid_table_not_silent(self):
        for body in ("", "标题", HEADER + "| x | 0009～0001 | y |", HEADER + "| x | 0001 |"):
            with self.assertRaises(ValueError):
                parse_register(body)

    def test_order_and_source_removal(self):
        other = "| 另一个问题 | 0011 | 不变 |\n"
        old = parse_register(HEADER + other + row("0001、0002"))
        new = parse_register(HEADER + row("0002") + other)
        delta = difference(old, new)
        self.assertEqual(delta["updated"][0]["sources_removed"], ["0001"])
        self.assertEqual(len(delta["updated"]), 1)
        self.assertEqual(delta["added"] + delta["removed"], [])

    def test_duplicate_rows_do_not_double_count(self):
        rows = parse_register(HEADER + row("0001") + row("0001"))
        result = repeat_rows(rows, set())[0]
        self.assertTrue(result["duplicate_rows"])
        self.assertEqual(result["count"], 1)
        self.assertFalse(result["investigate_flaky"])

    def test_two_different_sections_and_line_anchors(self):
        a = "### 2.3 验证结果\nmake ci 退出码 2，`pkg/session/table.go:98` 的 `ifElseChain` 失败。"
        b = "### 2.4 遗留问题与后续事项\n<!-- 注释\n跨行 -->\n- `table.go:98` 未通过。"
        records = [extract_record(f"docs/000{i}-item.md", s, "blob", SHA, True)
                   for i, s in enumerate((a, b), 1)]
        hits, mentions = record_signals(records, set())
        self.assertEqual(hits[0]["key"], "table.go")
        self.assertEqual(hits[0]["locations"][1]["line"], 4)
        self.assertEqual(len(mentions), 1)

    def test_fences_and_same_text_candidates(self):
        content = ("### 2.4 遗留问题与后续事项\n```\nTestIgnored 偶发失败\n```\n"
                   "相同约束在写入数据时仍然缺少检查。")
        records = [extract_record(f"docs/000{i}-example.md", content, "x", SHA, True)
                   for i in range(3)]
        hits, _ = record_signals(records, set())
        self.assertEqual([h["kind"] for h in hits], ["same_text"])
        self.assertTrue(hits[0]["review_check"])


class OfflineCI(unittest.TestCase):
    def collect(self, data):
        folder = Path(__file__).resolve().parents[3] / "tmp"
        folder.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=folder) as d:
            path = Path(d) / "data.json"
            path.write_text(json.dumps(data))
            return collect_ci(path, {SHA})

    def test_paginated_rest(self):
        run1 = dict(id=1, head_sha=SHA, head_branch="main", name="ci", event="push",
                    path=".github/workflows/ci.yml", conclusion="timed_out", run_attempt=1)
        data = self.collect([{"workflow_runs": [run1]}, {"workflow_runs": [
            run1, run1 | {"id": 2, "path": ".github/workflows/p1-e2e.yml"},
            run1 | {"id": 3, "head_branch": "feature"},
            run1 | {"id": 4, "event": "pull_request"},
            run1 | {"id": 5, "head_sha": "b" * 40}]}])
        self.assertEqual(data["failed_run_count"], 1)
        self.assertEqual(sum(data["ignored"].values()), 5)
        self.assertEqual(data["unmatched_shas"], [])

    def test_pending_cancelled_and_missing_attempt(self):
        data = self.collect([run(SHA, 1, None, status="queued"), run(SHA, 2, "cancelled"),
                             run(SHA, 3, "success", attempt=3)])
        self.assertEqual(data["failed_run_count"], 0)
        self.assertIn("pending", data["conclusions"])
        self.assertTrue(data["warnings"])

    def test_attempts_and_duplicate_snapshots(self):
        r = run(SHA, 1, event="workflow_dispatch")
        data = self.collect([r, r, r | {"attempt": 2}])
        self.assertEqual(data["failed_attempt_count"], 2)
        self.assertEqual(data["failed_run_count"], 1)
        self.assertEqual(data["ignored"]["duplicate"], 1)

    def test_invalid_and_conflicting_data(self):
        r = run(SHA, 1)
        for data in ({}, [r, r | {"conclusion": "success"}], [run("bad", 5)], [None],
                     [r | {"workflowName": ""}], [r | {"conclusion": "typo"}], [r | {"conclusion": None}]):
            with self.assertRaises(ValueError):
                self.collect(data)

    def test_no_export_is_not_a_zero(self):
        self.assertIsNone(collect_ci(None, {SHA})["failed_run_count"])
        self.assertEqual(self.collect([])["failed_run_count"], 0)
        self.assertEqual(self.collect([])["unmatched_shas"], [SHA])
