#!/usr/bin/env bash
# 输出下一个改动记录编号（现有最大编号 + 1，四位补零）。
# 并行任务分布在多个 worktree 和分支上，因此统计全部 worktree 中的文件（含未提交的）与全部本地分支。
set -euo pipefail
shopt -s inherit_errexit nullglob

cd "$(dirname "$0")/.."

worktrees=$(git worktree list --porcelain | sed -n 's/^worktree //p')
branches=$(git for-each-ref --format='%(refname)' refs/heads)

records=$(
  while IFS= read -r dir; do
    for f in "$dir"/docs/[0-9][0-9][0-9][0-9]-*.md; do
      echo "${f##*/}"
    done
  done <<<"$worktrees"
  for ref in $branches; do
    git ls-tree --name-only "$ref" docs/
  done
)

max=$(sed -nE 's|^(docs/)?([0-9]{4})-.*\.md$|\2|p' <<<"$records" | sort -n | tail -n 1)
printf '%04d\n' $((10#${max:-0} + 1))
