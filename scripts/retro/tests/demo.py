"""在指定的新目录生成虚构仓库、离线运行快照与示例包。"""
from pathlib import Path
import sys

from retro import collect, publish
from repository import Repo
from tests.fixture import example


def demo(home):
    home.mkdir(mode=0o700)
    example(home / "repo")
    repo = Repo(home / "repo")
    out = repo.check_output(home / "evidence")
    publish(out, *collect(repo, "main~2..main", home / "runs.json", 2, set()))


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("用法：python3 -B -m tests.demo 新目录")
    demo(Path(sys.argv[1]))
