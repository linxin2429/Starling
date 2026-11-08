#!/usr/bin/env bash
# 技术验证③端到端运行脚本（make spike-gb28181）：
#   1. 生成随机 ZLM secret，启动独立 compose 项目 iot-spike-gb28181 并等待全部服务 healthy；
#   2. 查询两个 ZLM 的宿主机 API 端口与 compose 网络内的 IP，通过 IOT_SPIKE_* 环境变量传给测试；
#   3. 以 -tags spike 运行端到端测试；
#   4. 无论成功与否都删除容器、网络与卷（KEEP=1 时保留，便于排障）。
# 可选环境变量：RUN（go test -run 过滤）、KEEP=1。
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "${here}/../../.." && pwd)"
project="iot-spike-gb28181"
compose=(docker compose -p "${project}" -f "${here}/compose/compose.yaml")

IOT_SPIKE_ZLM_SECRET="$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')"
export IOT_SPIKE_ZLM_SECRET

cleanup() {
  local code=$?
  if [[ ${code} -ne 0 ]]; then
    echo ">> 失败，输出容器日志（最后 50 行）"
    "${compose[@]}" logs --no-color --tail 50 || true
  fi
  if [[ "${KEEP:-0}" == "1" ]]; then
    echo ">> KEEP=1，保留环境；清理命令：docker compose -p ${project} -f ${here}/compose/compose.yaml down -v"
  else
    echo ">> 清理 compose 项目 ${project}"
    "${compose[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  exit "${code}"
}
trap cleanup EXIT

echo ">> 启动 compose 项目 ${project}"
"${compose[@]}" up -d --wait --wait-timeout 180

api_of() { echo "http://$("${compose[@]}" port "$1" 80)"; }
ip_of() {
  docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$("${compose[@]}" ps -q "$1")"
}

IOT_SPIKE_ZLM_MAIN_API="$(api_of zlm-main)"
IOT_SPIKE_ZLM_CAM_API="$(api_of zlm-cam)"
IOT_SPIKE_ZLM_MAIN_IP="$(ip_of zlm-main)"
IOT_SPIKE_ZLM_CAM_IP="$(ip_of zlm-cam)"
export IOT_SPIKE_ZLM_MAIN_API IOT_SPIKE_ZLM_CAM_API IOT_SPIKE_ZLM_MAIN_IP IOT_SPIKE_ZLM_CAM_IP
echo ">> zlm-main ${IOT_SPIKE_ZLM_MAIN_API} (${IOT_SPIKE_ZLM_MAIN_IP}); zlm-cam ${IOT_SPIKE_ZLM_CAM_API} (${IOT_SPIKE_ZLM_CAM_IP})"

cd "${root}/test"
go test -race -count=1 -tags spike -timeout 10m -run "${RUN:-^TestSpike}" -v ./spike/gb28181/
