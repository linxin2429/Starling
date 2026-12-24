#!/bin/sh
# EVENTS 按兴趣保留。首次部署时，在分区的三个消费者都建立前禁止发布。
# 同时等待 schema leader 完成初始化后建立的物模型订阅。不能只测 writer 的 HTTP 就绪。
set -eu

NATS_PASSWORD=$(cat /run/secrets/nats_data_writer_password)
export NATS_PASSWORD

has_consumer() {
  subject="\$JS.API.CONSUMER.INFO.$1.$2"
  nats --timeout 1s req "$subject" '' --raw 2>/dev/null |
    jq -es --arg stream "$1" --arg durable "$2" \
      'length == 1 and (.[0] | .stream_name == $stream and .config.durable_name == $durable and .error == null)' >/dev/null
}

ready() {
  has_consumer DOMAIN data-dom-tsl || return 1
  for p in 0 1 2 3 4 5 6 7; do
    for name in tdengine latest cmdlog; do
      has_consumer "EVENTS_$p" "data-writer-$name" || return 1
    done
  done
}

deadline=$(( $(date +%s) + ${1:-180} ))
until ready; do
  if [ "$(date +%s)" -ge "$deadline" ]; then
    echo "等待 writer 的消费者 $subject 超时，停止启动发布方" >&2
    exit 1
  fi
  echo "等待 writer 的消费者 $subject"
  sleep 1
done
echo "已核对物模型订阅及 EVENTS 八个分区的全部写入消费者"
