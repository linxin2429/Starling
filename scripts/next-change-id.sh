#!/usr/bin/env bash
# 输出下一个改动记录编号（docs/NNNN-*.md 中最大编号 + 1，四位补零）。
set -euo pipefail

cd "$(dirname "$0")/.."

max=0
shopt -s nullglob
for f in docs/[0-9][0-9][0-9][0-9]-*.md; do
  n=$((10#$(basename "$f" | cut -c1-4)))
  if (( n > max )); then
    max=$n
  fi
done

printf '%04d\n' $((max + 1))
