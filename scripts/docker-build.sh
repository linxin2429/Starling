#!/usr/bin/env bash
# 构建服务 / 应用镜像（make docker、make docker SVC=<名称>；文档见 docs/ops/container-images.md）。
#
# 用法：scripts/docker-build.sh [名称或模块目录 ...]
#   无参数        构建 services/* 与 apps/* 中全部带 cmd/<目录名> 入口的模块
#   iotctl        按名称在 services/、apps/ 中查找
#   apps/iotctl   直接指定模块目录
#
# 构建上下文只包含目标模块及其 go.mod 中 replace 指向的本地模块（递归求闭包），以 tar 流传给 docker build，
# Dockerfile 在 GOWORK=off 下编译——同时验证模块可以独立构建。文件清单取自 git ls-files（已跟踪 + 未被忽略的新文件），
# 不含 *_test.go；被 .gitignore 忽略的本地文件（.env、*.local.yaml、开发时生成的密钥、覆盖率文件等）不会进入上下文。
#
# 环境变量：
#   IMAGE_REPO   镜像仓库前缀，默认 iot-platform（镜像名为 <IMAGE_REPO>/<名称>:<IMAGE_TAG>）
#   IMAGE_TAG    镜像标签，默认取 VERSION（'+' 替换为 '-'）
#   VERSION / COMMIT / BUILD_TIME  版本信息，默认与 Makefile 相同（git describe、短提交、UTC 时间）
#   PLATFORMS    多架构构建，如 linux/amd64,linux/arm64（需 docker buildx，且必须 PUSH=1）
#   PUSH         1 时推送到镜像仓库
#   VERIFY       默认 1：构建后以只读根文件系统、丢弃全部 capabilities 运行 version 校验（多架构推送时跳过）
#   GOPROXY      传给构建阶段的模块代理，默认取本机 go env GOPROXY
set -euo pipefail

cd "$(dirname "$0")/.."
readonly ROOT="$PWD"
readonly DOCKERFILE="deploy/docker/Dockerfile"

VERSION="${VERSION:-$(git describe --tags --always --dirty 2>/dev/null || echo dev)}"
COMMIT="${COMMIT:-$(git rev-parse --short HEAD 2>/dev/null || echo none)}"
BUILD_TIME="${BUILD_TIME:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}"
IMAGE_REPO="${IMAGE_REPO:-iot-platform}"
IMAGE_TAG="${IMAGE_TAG:-${VERSION//+/-}}"
PLATFORMS="${PLATFORMS:-}"
PUSH="${PUSH:-0}"
VERIFY="${VERIFY:-1}"
GOPROXY="${GOPROXY:-$(go env GOPROXY 2>/dev/null || echo https://proxy.golang.org,direct)}"

die() {
  echo "✗ $*" >&2
  exit 1
}

# resolve_target 把名称或目录解析为模块目录（仓库相对路径），并检查入口 cmd/<目录名> 存在。
resolve_target() {
  local arg=${1%/} dir
  if [[ "$arg" == */* ]]; then
    dir=$arg
  elif [[ -d "services/$arg" ]]; then
    dir="services/$arg"
  elif [[ -d "apps/$arg" ]]; then
    dir="apps/$arg"
  else
    die "找不到 $arg（应为 services/ 或 apps/ 下的目录名）"
  fi
  [[ -f "$dir/go.mod" && -d "$dir/cmd/$(basename "$dir")" ]] || die "$dir 不是带 cmd/$(basename "$dir") 入口的模块"
  echo "$dir"
}

# all_targets 列出全部可构建镜像的模块目录。
all_targets() {
  local d
  for d in services/*/ apps/*/; do
    d=${d%/}
    [[ -f "$d/go.mod" && -d "$d/cmd/$(basename "$d")" ]] && echo "$d"
  done
  return 0
}

# module_closure 输出模块目录及其 replace 指向的本地模块目录（递归，仓库相对路径，去重）。
module_closure() {
  local -a queue=("$1")
  local -A seen=()
  local dir dep abs
  while ((${#queue[@]} > 0)); do
    dir=${queue[0]}
    queue=("${queue[@]:1}")
    [[ -n "${seen[$dir]:-}" ]] && continue
    seen[$dir]=1
    echo "$dir"
    # go mod edit -json 离线解析；replace 目标中以 ./ 或 ../ 开头的是本地模块（模块路径不会以 . 开头）
    while IFS= read -r dep; do
      abs=$(realpath -m "$ROOT/$dir/$dep")
      [[ "$abs" == "$ROOT"/* ]] || die "$dir 的 replace 指向仓库之外：$dep"
      [[ -f "$abs/go.mod" ]] || die "$dir 的 replace 目标不是模块：$dep"
      queue+=("${abs#"$ROOT"/}")
    done < <(go mod edit -json "$dir/go.mod" | grep -oE '"Path": "\.\.?/[^"]*"' | sed -E 's/^"Path": "(.*)"$/\1/')
  done
}

# context_files 以 NUL 分隔输出构建上下文的文件清单（仓库相对路径）：Dockerfile 与各模块目录中
# 已跟踪或未被忽略的文件，排除 *_test.go 与已删除但尚未提交的跟踪文件。
context_files() {
  local f
  printf '%s\0' "$DOCKERFILE"
  while IFS= read -r -d '' f; do
    [[ "$f" == *_test.go || ! -f "$f" ]] && continue
    printf '%s\0' "$f"
  done < <(git -C "$ROOT" ls-files -z --cached --others --exclude-standard -- "$@")
}

build_one() {
  local dir=$1 name image
  local -a mods args
  name=$(basename "$dir")
  image="${IMAGE_REPO}/${name}:${IMAGE_TAG}"
  mapfile -t mods < <(module_closure "$dir" | sort)
  echo ">> 构建 ${image}（上下文模块：${mods[*]}）"

  args=(
    --file "$DOCKERFILE"
    --build-arg "SVC=$dir" --build-arg "NAME=$name"
    --build-arg "VERSION=$VERSION" --build-arg "COMMIT=$COMMIT" --build-arg "BUILD_TIME=$BUILD_TIME"
    --build-arg "GOPROXY=$GOPROXY"
    --tag "$image"
  )
  local -a cmd=(docker build)
  if [[ -n "$PLATFORMS" ]]; then
    [[ "$PUSH" == 1 ]] || die "多架构构建（PLATFORMS=$PLATFORMS）无法加载到本地镜像库，请同时设置 PUSH=1"
    cmd=(docker buildx build --platform "$PLATFORMS" --push)
  elif [[ "$PUSH" == 1 ]]; then
    args+=(--push)
  fi

  tar -C "$ROOT" -cf - --no-recursion --null -T <(context_files "${mods[@]}") | "${cmd[@]}" "${args[@]}" -

  if [[ "$VERIFY" == 1 && -z "$PLATFORMS" ]]; then
    echo ">> 校验 ${image}：只读根文件系统、非 root、丢弃全部 capabilities 运行 version"
    docker run --rm --read-only --cap-drop ALL --security-opt no-new-privileges "$image" version
    local user
    user=$(docker image inspect --format '{{.Config.User}}' "$image")
    [[ "$user" == "65532:65532" ]] || die "$image 的运行用户为 '$user'，应为 65532:65532"
  fi
}

main() {
  command -v docker >/dev/null || die "需要 docker"
  git -C "$ROOT" rev-parse --is-inside-work-tree >/dev/null 2>&1 || die "需要在 git 工作区中执行（构建上下文取自 git ls-files）"
  local -a targets=()
  local t
  if (($# == 0)); then
    mapfile -t targets < <(all_targets)
    ((${#targets[@]} > 0)) || die "没有可构建的服务或应用"
  else
    for t in "$@"; do
      targets+=("$(resolve_target "$t")")
    done
  fi
  for t in "${targets[@]}"; do
    build_one "$t"
  done
  echo "✓ 镜像构建完成：${targets[*]}"
}

main "$@"
