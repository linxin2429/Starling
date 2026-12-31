#!/bin/sh
# EVENTS 按兴趣保留。首次部署时，在分区的写入与规则消费者都建立前禁止发布。
# 同时等待 schema leader 完成初始化后建立的物模型订阅。不能只测 writer 的 HTTP 就绪。
set -eu

case "$NATS_USER" in
  data-writer) NATS_PASSWORD=$(cat /run/secrets/nats_data_writer_password) ;;
  startup-check) NATS_PASSWORD=$(cat /run/secrets/nats_startup_check_password) ;;
  *) echo '非法引导身份' >&2; exit 1 ;;
esac
export NATS_PASSWORD

has_consumer() {
  subject="\$JS.API.CONSUMER.INFO.$1.$2"
  nats --timeout 1s req "$subject" '' --raw 2>/dev/null |
    jq -es --arg stream "$1" --arg durable "$2" --arg filters "$3" '
      length == 1 and (.[0] |
        .stream_name == $stream and .error == null and (.config |
          .durable_name == $durable and .ack_policy == "explicit" and (.deliver_subject // "") == "" and
          (((.filter_subjects // []) + [.filter_subject // empty]) | sort) == ($filters | split(",") | sort)))' >/dev/null
}

ready() {
  if [ "$NATS_USER" = startup-check ]; then
    for p in 0 1 2 3 4 5 6 7; do
      has_consumer "EVENTS_$p" rule-eval 'iot.evt.*.>' || return 1
    done
    has_consumer TIMERS rule-timer 'timer.rule.>' || return 1
    has_consumer TIMERS alarm-timer 'timer.alarm.>' || return 1
    has_consumer TIMERS notify-timer 'timer.notify.orphan_check' || return 1
    has_consumer TIMERS data-timer 'timer.data.>' || return 1
    has_consumer DOMAIN rule-alarm 'dom.alarm.instance.changed' || return 1
    has_consumer DOMAIN rule-security 'dom.data.security.sampled,dom.device.security.sampled,dom.iam.security.sampled,dom.pki.security.sampled' || return 1
    has_consumer DOMAIN rule-notify 'dom.notify.delivery.changed' || return 1
    has_consumer DOMAIN alarm-notify 'dom.notify.delivery.changed' || return 1
    has_consumer TASKS rule-task-publish 'task.rule.publish' || return 1
    has_consumer TASKS rule-task-recompute 'task.rule.recompute' || return 1
    has_consumer TASKS alarm-task-export 'task.alarm.export' || return 1
    has_consumer TASKS data-task-export 'task.data.export' || return 1
    has_consumer SUB rule-sub-index 'sub.>' || return 1
    has_consumer SINK_default rule-sink-default 'sink.>' || return 1
    has_consumer NOTIFY notify-send 'notify.*.request' || return 1
    has_consumer RULE_EXEC data-rule-exec 'rule.exec.*' || return 1
    has_consumer INGEST_RECEIPTS data-ingest-receipt 'ingest.receipt.*' || return 1
    if [ "${TELEMETRY_LOG_ENABLED:-false}" = true ]; then
      for reader in data-writer-tdengine data-writer-latest rule-eval; do
        has_consumer TELEMETRY_RETRY "$reader-retry" "iot.telretry.$reader.*" || return 1
      done
    fi
    return 0
  fi
  has_consumer DOMAIN data-dom-tsl 'dom.product.tsl.published' || return 1
  for p in 0 1 2 3 4 5 6 7; do
    has_consumer "EVENTS_$p" data-writer-tdengine 'iot.evt.*.>' || return 1
    has_consumer "EVENTS_$p" data-writer-latest 'iot.evt.*.prop.>' || return 1
    has_consumer "EVENTS_$p" data-writer-cmdlog 'iot.evt.*.cmd.>' || return 1
  done
}

deadline=$(( $(date +%s) + ${1:-180} ))
until ready; do
  if [ "$(date +%s)" -ge "$deadline" ]; then
    echo "等待 $NATS_USER 核验消费者 $subject 超时，停止启动发布方" >&2
    exit 1
  fi
  echo "等待 $NATS_USER 核验消费者 $subject"
  sleep 1
done
echo "$NATS_USER 核验的全部消费者已建立"
