#!/usr/bin/env bash
# 只生成 P3 规格。P2 已有的记录名和告警需与早期看板、规则测试一同保留。
set -euo pipefail
cd "$(dirname "$0")/../../.."
case ${1:-} in
  ""|--check) ;;
  *) echo "usage: $0 [--check]" >&2; exit 2 ;;
esac

version=v0.16.0
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/generate-slo.XXXXXX")
trap 'rm -rf "$work"' EXIT
export TMPDIR="$work"
if [[ -z ${SLOTH:-} ]]; then
  # 工具只安装在临时目录，不改任何服务的 go.mod 和工作区。
  GOWORK=off GOBIN="$work" go install \
    -ldflags="-X github.com/slok/sloth/internal/info.Version=$version" \
    github.com/slok/sloth/cmd/sloth@"$version"
  SLOTH="$work/sloth"
fi
if [[ $("$SLOTH" version) != "$version" ]]; then
  echo "需要 Sloth $version" >&2
  exit 1
fi

base=deploy/observability
for svc in alarm data notify rule scheduler; do
  # 保留服务级元数据和原始事件计权配置，跳过 P2 条目。缺少分界时拒绝生成。
  awk '
    !header { print; if ($0 == "slos:") header=1; next }
    /^  # P3 / { started=1; next }
    started { print }
    END { if (!started) exit 1 }
  ' "$base/slo/$svc.yaml" > "$work/$svc.yaml"
  "$SLOTH" generate --no-log --default-slo-period=30d -i "$work/$svc.yaml" -o "$work/$svc.rules.yaml"
  out="$base/prometheus/rules/$svc.slo.rules.yaml"
  if [[ ${1:-} == --check ]]; then
    diff -u "$out" "$work/$svc.rules.yaml"
  else
    cp "$work/$svc.rules.yaml" "$out"
  fi
done
