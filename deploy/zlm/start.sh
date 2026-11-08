#!/bin/sh
# ZLMediaKit 启动脚本：把环境变量中的 API secret 与 RTP 端口写入配置后启动 MediaServer。
set -eu

: "${IOT_ZLM_SECRET:?缺少 IOT_ZLM_SECRET}"
: "${IOT_ZLM_RTP_PORT:?缺少 IOT_ZLM_RTP_PORT}"
: "${IOT_ZLM_RTP_PORT_RANGE:?缺少 IOT_ZLM_RTP_PORT_RANGE}"

# secret 会写入 ini 文件并作为 URL 参数使用，只允许字母、数字、下划线和连字符
case "$IOT_ZLM_SECRET" in
  *[!A-Za-z0-9_-]*)
    echo "zlm: IOT_ZLM_SECRET 只能包含字母、数字、下划线和连字符" >&2
    exit 1
    ;;
esac

case "$IOT_ZLM_RTP_PORT" in
  '' | *[!0-9]*)
    echo "zlm: IOT_ZLM_RTP_PORT 必须是端口号" >&2
    exit 1
    ;;
esac
case "$IOT_ZLM_RTP_PORT_RANGE" in
  [0-9]*-[0-9]*) ;;
  *)
    echo "zlm: IOT_ZLM_RTP_PORT_RANGE 必须形如 30000-30019" >&2
    exit 1
    ;;
esac

sed -e "s|__IOT_ZLM_SECRET__|${IOT_ZLM_SECRET}|" \
  -e "s|__IOT_ZLM_RTP_PORT_RANGE__|${IOT_ZLM_RTP_PORT_RANGE}|" \
  -e "s|__IOT_ZLM_RTP_PORT__|${IOT_ZLM_RTP_PORT}|" \
  /etc/iot/zlm/config.ini >/opt/media/conf/config.ini
chmod 600 /opt/media/conf/config.ini

cd /opt/media/bin
# -l 2：info 级别日志
exec ./MediaServer -s default.pem -c ../conf/config.ini -l 2
