"""命令行验收，临时仓库放在仓库的 tmp 子目录。"""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from tests.fixture import (B, C, FILE, HEADER, REG, commit, example, git, init, row)

ROOT = Path(__file__).resolve().parents[1]


def snapshot(root):
    return {p.relative_to(root): (p.stat().st_mtime_ns, p.stat().st_mode,
                                  hashlib.sha256(p.read_bytes()).hexdigest() if p.is_file() else "")
            for p in root.rglob("*")}


class Collector(unittest.TestCase):
    def setUp(self):
        (ROOT.parents[1] / "tmp").mkdir(exist_ok=True)
        temp = tempfile.TemporaryDirectory(dir=ROOT.parents[1] / "tmp")
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)
        self.repo = self.home / "repo"
        self.out = self.home / "result"
        self.base, self.mid, self.end = example(self.repo)

    def invoke(self, *opts, ok=True, dest=None, span="main~2..main", env=None):
        cmd = [sys.executable, "-B", str(ROOT / "retro.py"), "--repo", str(self.repo),
               "--range=" + span, "--out", str(dest or self.out), *map(str, opts)]
        result = subprocess.run(cmd, capture_output=True, text=True, env=env)
        self.assertEqual(result.returncode, 0 if ok else 2, result.stderr)
        return result

    def read(self, name):
        return json.loads((self.out / (name + ".json")).read_bytes())

    def test_range_evidence_and_provenance(self):
        self.invoke("--ci", self.home / "runs.json")
        info = self.read("manifest")
        self.assertEqual(info["base_exclusive"], self.base)
        self.assertEqual(info["end_inclusive"], self.end)
        self.assertEqual([r["sha"] for r in self.read("commits")], [self.mid, self.end])
        fix, maybe = self.read("fixes")
        self.assertEqual((fix["kind"], fix["before"], fix["records"]), ("fix", self.base, [B]))
        self.assertEqual(maybe["kind"], "candidate")
        self.assertIn("pkg/queue_test.go", fix["test_paths"])
        self.assertIsNone(self.read("review")["fixes"][0]["introduced_by"])
        self.assertEqual(self.read("review")["max_actions"], 3)
        self.assertNotIn("不应导出的方案内容", json.dumps(self.read("records"), ensure_ascii=False))
        self.assertEqual(len(self.read("ci")["text_candidates"]), 2)
        self.assertEqual(self.read("ci")["failed_run_count"], 1)
        self.assertEqual(self.read("ci")["failures"][0]["failed_jobs"], ["lint"])
        self.assertEqual(self.read("ci")["conclusions"], {"cancelled": 1, "failure": 1, "success": 1})
        for filename, digest in info["files"].items():
            self.assertEqual(hashlib.sha256((self.out / filename).read_bytes()).hexdigest(), digest)

    def test_net_and_transient_issues(self):
        self.invoke()
        data = self.read("issues")
        self.assertEqual([r["problem"] for r in data["net"]["added"]], ["新增项"])
        self.assertEqual(data["net"]["removed"][0]["problem"], "旧条目")
        self.assertEqual(data["net"]["updated"][0]["sources_added"], ["0102", "0103"])
        a, b = data["events"]
        self.assertEqual(a["delta"]["added"][0]["problem"], "一次性项")
        self.assertEqual(b["delta"]["removed"][0]["problem"], "一次性项")
        self.assertEqual(a["repeated_changes"][0]["count"], 2)
        self.assertTrue(a["repeated_changes"][0]["investigate_flaky"])
        self.assertFalse(a["repeated_changes"][0]["review_check"])
        self.assertEqual(len(data["record_changes"]), 2)
        self.assertEqual(data["record_changes"][0]["old_items"], [])
        self.assertEqual(len(data["record_changes"][0]["new_items"]), 2)

    def test_different_record_thresholds_and_cross_boundary(self):
        self.invoke()
        dup = self.read("duplicates")
        self.assertEqual(dup["at_least_three"], 1)
        self.assertTrue(dup["active"][0]["review_check"])
        hits = {hit["key"]: hit for hit in dup["record_candidates"]}
        self.assertEqual(hits["TestDelivery"]["records"], ["0101", "0102", "0103"])
        self.assertTrue(hits["TestDelivery"]["investigate_flaky"])
        self.assertEqual(hits["queue.go"]["count"], 3)
        self.assertFalse(hits["ifElseChain"]["locations"][0]["in_range"])

    def test_exclusion_preserves_evidence(self):
        self.invoke("--exclude-source", "0103")
        item = self.read("duplicates")["active"][0]
        self.assertEqual(len(item["raw_sources"]), 3)
        self.assertEqual(item["count"], 2)
        self.assertFalse(item["review_check"])
        self.assertTrue(item["investigate_flaky"])

    def test_unknown_ci_and_hotspots(self):
        self.invoke()
        self.assertIsNone(self.read("manifest")["summary"]["ci_failed_runs"])
        self.assertEqual(self.read("ci")["status"], "not_provided")
        self.assertEqual(self.read("hotspots"), [
            {"path": path, "count": 2, "commits": [self.mid, self.end]} for path in (REG, FILE)])

    def test_empty_and_old_upper_bound(self):
        self.invoke(span="main..main")
        self.assertEqual(self.read("commits"), [])
        self.assertEqual(self.read("issues")["events"], [])
        self.assertEqual(self.read("duplicates")["record_candidates"], [])
        self.out = self.home / "earlier"
        self.invoke("--min-touches", "3", span=self.base + ".." + self.mid)
        self.assertEqual(self.read("hotspots"), [])
        self.assertEqual(self.read("duplicates")["active"][0]["count"], 2)

    def test_no_writes_dirty_index_symlinks_and_hooks(self):
        (self.repo / FILE).write_text("staged")
        git(self.repo, "add", FILE)
        (self.repo / REG).write_text("malformed working copy")
        (self.repo / "untracked").write_text("not evidence")
        hook = self.repo / ".git/hooks/post-index-change"
        hook.write_text("#!/bin/sh\ntouch hook-fired\n")
        hook.chmod(0o755)
        before = snapshot(self.repo)
        env = dict(os.environ, GIT_DIR="invalid", GIT_TRACE=str(self.repo / "trace"))
        self.invoke(env=env)
        self.assertEqual(self.read("issues")["end_count"], 2)
        self.assertEqual(snapshot(self.repo), before)
        self.assertFalse((self.repo / "hook-fired").exists())
        self.assertNotIn("untracked", str(self.read("commits")))

    def test_reject_output_inside_worktrees_and_gitdir(self):
        link = self.home / "alias"
        link.symlink_to(self.repo, target_is_directory=True)
        other = self.home / "other"
        git(self.repo, "worktree", "add", "-q", "--detach", str(other), "HEAD")
        for parent in (self.repo, self.repo / ".git", link, other):
            self.invoke(ok=False, dest=parent / "never")
            self.assertFalse((parent / "never").exists())

    def test_output_must_be_new_and_reproducible(self):
        self.invoke()
        other = self.home / "second"
        self.invoke(dest=other)
        for path in self.out.iterdir():
            self.assertEqual(path.read_bytes(), (other / path.name).read_bytes())
        self.invoke(ok=False)
        self.assertTrue((self.out / "manifest.json").exists())

    def test_wrong_range_and_invalid_threshold(self):
        git(self.repo, "switch", "-q", "-c", "topic")
        commit(self.repo, {"topic": "only"}, "fix: off main")
        for span in ("main...HEAD", "missing..main", "main..main~1", "main..topic",
                     "--all..main", "main..", "main", "main..HEAD"):
            self.invoke(ok=False, span=span)
        self.invoke("--min-touches", "0", ok=False)
        self.assertFalse(self.out.exists())

    def test_non_linear_main_and_rename(self):
        git(self.repo, "switch", "-q", "-c", "topic")
        commit(self.repo, {"x\ny.go": "side"}, "fix: not directly on main")
        git(self.repo, "switch", "-q", "main")
        git(self.repo, "merge", "--no-ff", "-qm", "chore: merge change", "topic")
        commit(self.repo, {"x\ny.go": None, "new name.go": "side"}, "chore: rename file")
        self.invoke()
        a, b = self.read("commits")
        self.assertEqual(len(a["parents"]), 2)
        self.assertEqual(b["files"][0]["old_path"], "x\ny.go")
        self.assertEqual(self.read("fixes"), [])
        self.assertTrue(any("squash" in s for s in self.read("manifest")["warnings"]))

    def test_malformed_source_fails_before_publish(self):
        commit(self.repo, {REG: HEADER + row("bad")}, "docs: invalid")
        self.invoke(ok=False)
        self.assertFalse(self.out.exists())
        self.invoke("--ci", self.home / "missing", ok=False)
        self.assertFalse(self.out.exists())

    def test_no_register_then_creation_and_deletion(self):
        self.repo = self.home / "old"
        init(self.repo)
        commit(self.repo, {"f": "a"}, "chore: start")
        commit(self.repo, {REG: HEADER + row("0101")}, "docs: first")
        commit(self.repo, {REG: None}, "docs: remove")
        self.invoke()
        self.assertEqual(len(self.read("issues")["events"]), 2)
        self.assertIsNone(self.read("issues")["end_blob"])
        self.assertEqual(self.read("issues")["net"]["removed"], [])

    def test_missing_ref_and_modified_record(self):
        commit(self.repo, {C: "### 2.4 遗留问题与后续事项\n无。"},
               "docs: note\n\nRefs: docs/0999-missing.md")
        self.invoke(span="main~1..main")
        self.assertIn("0999", str(self.read("manifest")["warnings"]))
        change = self.read("issues")["record_changes"][0]
        self.assertEqual(len(change["old_items"]), 2)
        self.assertEqual(change["new_items"], [])

    def test_partial_clone_rejected(self):
        git(self.repo, "config", "remote.origin.promisor", "true")
        self.assertIn("部分克隆", self.invoke(ok=False).stderr)
        self.assertFalse(self.out.exists())

    def test_commit_hint_is_not_an_actions_run(self):
        commit(self.repo, {"note": "x"}, "test(queue): extend limit\n\n背景：make ci 偶发失败。")
        self.invoke(span="main~1..main")
        data = self.read("ci")
        self.assertEqual(data["text_candidates"][0]["source"], "commit")
        self.assertIsNone(data["failed_run_count"])
        self.assertFalse(data["runs"])

    def test_missing_objects_in_shallow_history(self):
        clone = self.home / "shallow"
        git(self.home, "clone", "-q", "--depth=1", self.repo.as_uri(), str(clone))
        self.repo = clone
        self.assertIn("浅克隆", self.invoke(span="main..main", ok=False).stderr)
        self.assertFalse(self.out.exists())
