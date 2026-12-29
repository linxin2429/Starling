# 同一仓库的工作树共用候选，本地源码副本不借用外层仓库的缓存。
ci_cache_root() {
  local common
  if [[ -e .git ]]; then
    common=$(git rev-parse --path-format=absolute --git-common-dir) || return 1
    printf '%s/starling-cache\n' "$common"
  else
    printf '%s/.cache\n' "$PWD"
  fi
}

tool_digest() {
  local digest
  if command -v sha256sum >/dev/null; then
    digest=$(sha256sum <"$1") || return 1
  else
    digest=$(shasum -a 256 <"$1") || return 1
  fi
  printf '%s\n' "${digest%% *}"
}

# 同一文件系统内发布。并发写入可能让摘要和文件暂时不配对，读取方只接受校验通过的副本。
publish_tool() (
  set -e
  local source=$1 target=$2 digest=${3:-} stage
  mkdir -p "${target%/*}"
  stage=$(mktemp -d "${target%/*}/.publish.XXXXXXXX")
  trap 'rm -r -- "$stage"' EXIT
  # 总是按最终文件名写入，再移到父目录。同名目录必须触发错误，不能在其中再套一层。
  cp "$source" "$stage/${target##*/}"
  mv "$stage/${target##*/}" "${target%/*}/"
  if [[ -n $digest ]]; then
    printf '%s\n' "$digest" >"$stage/${target##*/}.sha256"
    mv "$stage/${target##*/}.sha256" "${target%/*}/"
  fi
)
