#!/usr/bin/env bash
# 由 make test-scripts-local 自动发现。每个用例在仓库 tmp 下使用独立的测试仓库。
set -euo pipefail
cd "$(dirname "$0")/retro"
python3 -B -W error -m unittest discover -s tests -v
