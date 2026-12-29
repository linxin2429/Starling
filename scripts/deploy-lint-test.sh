#!/usr/bin/env bash
# 在仓库 tmp 下隔离真实工具的正反例，不向现有 SQL、Dockerfile 或工作区索引写入测试内容。
set -euo pipefail
cd "$(dirname "$0")/.."
root=$PWD
mkdir -p tmp
work=$(mktemp -d "$root/tmp/deploy-lint-test.XXXXXXXX")
trap 'rm -r -- "$work"' EXIT

expect_failure() {
  local rule=$1
  shift
  if "$@" >"$work/report" 2>&1 || ! grep -Fq "$rule" "$work/report"; then
    cat "$work/report" >&2
    echo "未按预期阻断 $rule" >&2
    exit 1
  fi
}

# lint-sql 模拟的仅有两项连接设置，与迁移连接、iotctl 和本地初始化脚本同时核对。
grep -Fq 'c.StatementTimeout = 15 * time.Minute' pkg/db/migrate.go
grep -Fq 'c.LockTimeout = 5 * time.Second' pkg/db/migrate.go
grep -Fq '{"migrator", c.MigratorPassword, "15min", "5s",' apps/iotctl/internal/pginit/config.go
grep -Fq 'set_role_timeouts "${svc}_migrator" 15min 5s ' deploy/postgres/initdb/10-iot-databases.sh

for file in services/*/internal/data/migrations/*.sql; do
  mkdir -p "$work/${file%/*}"
  cp "$file" "$work/$file"
done
mkdir -p "$work/.cache/tools/bin" "$work/scripts" "$work/deploy/docker"
cp Makefile .hadolint.yaml "$work"
cp scripts/install-{deploy-lint,cache}.sh "$work/scripts/"
cp deploy/docker/Dockerfile "$work/deploy/docker/"
ln "$root/.cache/tools/bin/squawk" "$work/.cache/tools/bin/squawk"
ln "$root/.cache/tools/bin/hadolint" "$work/.cache/tools/bin/hadolint"
cd "$work"
lint="$root/.cache/tools/bin/migrationlint"
sql=services/check/internal/data/migrations/20261231000000_test.sql
mkdir -p "${sql%/*}"
index='CREATE INDEX CONCURRENTLY IF NOT EXISTS idx ON tbl(id);'
printf '%s\n' '-- +goose NO TRANSACTION' '-- +goose Up' "$index" '-- +goose Down' 'DROP TABLE tbl;' >"$sql"
"$lint" >report
[[ $(grep -Fc '[历史待评审]' report) == 25 ]]
printf '%s\n' '-- +goose Up' "$index" >"$sql"
expect_failure ban-concurrent-index-creation-in-transaction "$lint"
printf '%s\n' '-- +goose Up' 'ALTER TABLE tbl DROP COLUMN c;' >"$sql"
expect_failure ban-drop-column "$lint"
printf '%s\n' '-- +goose Up' 'CREATE TABLE tbl (id integer);' >"$sql"
expect_failure 'test.sql:2:22: prefer-bigint-over-int' "$lint"
printf '%s\n' '-- +goose Up' 'invalid sql;' >"$sql"
expect_failure syntax-error "$lint"
rm -- "$sql"
echo '-- 改写历史' >>services/iam/internal/data/migrations/20261111010200_create_org.sql
expect_failure 'SHA-256 已变化' "$lint"

git init -q
git add deploy/docker/Dockerfile
make lint-docker
printf '%s\n' '# hadolint global ignore=DL3007' 'FROM ubuntu:latest' >'deploy/docker/bad image.Dockerfile'
expect_failure DL3007 env HADOLINT_NOFAIL=true make lint-docker

# 损坏的本地缓存和下载内容都不能被执行或安装。
mkdir fake
printf '%s\n' '#!/bin/sh' 'touch executed' >fake/squawk
printf '%s\n' '#!/bin/sh' 'while [ "$1" != "-o" ]; do shift; done' 'echo bad >"$2"' >fake/curl
chmod +x fake/squawk fake/curl
expect_failure 'SHA-256 校验失败' env PATH="$PWD/fake:$PATH" ./scripts/install-deploy-lint.sh squawk fake
[[ ! -e executed ]]
echo '>> Squawk、Hadolint 与下载校验自测通过'
