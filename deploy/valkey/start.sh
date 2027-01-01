#!/bin/sh
# Valkey 启动脚本：根据环境变量生成口令与 ACL 用户配置，然后交给官方入口脚本降权启动。
#
# ACL 按 key 前缀授权（设计文档 §5.5「Valkey key 归属」）：
#   connector     读写 iot:sess:*、iot:node:*、iot:rl:connector:*（会话、节点、限流）
#   processor     读写 iot:proc:*（去重与熔断），只读会话与节点索引
#   data-writer   读写 iot:dp:*、iot:dp-proof:*（最新值与逐点来源证明）
#   data-api      只读 iot:dp:*（最新值）
#   command       读写 iot:cq:*、iot:rl:command:*（离线指令队列与限流），只读会话与节点
#   device        读写 iot:rl:device:*、iot:nonce:device:*，只读会话
#   rule          读写 iot:rs:*、iot:rl:rule:*（规则状态、票据与限流），只读最新值及其证明
#   scheduler     读写 iot:sch:*（定时器）
#   reader        只读会话、节点、最新值（其他服务经 pkg/session、pkg/latest 访问）
#   iam           读写 iot:iam:*（登录失败计数、锁定标记、验证码）、iot:rl:iam:*（登录限流）
#   apigw         读写 iot:apigw:*（吊销表与纪元、租户状态表、幂等记录）、iot:rl:apigw:*（分层限流与幂等预算）、
#                 iot:nonce:apigw:*（AK/SK 防重放）；消费者写入在 ack 前执行 WAITAOF（属于 @slow @connection，
#                 不在被排除的类别中），依赖 valkey.conf 的 appendonly yes（apigw 设计第 7.1 节）
# 所有业务用户都禁止 KEYS / SCAN / RANDOMKEY，见下方 NO_KEYSPACE_SCAN。
#   monitor       redis-exporter 采集指标，不能访问任何 key
# default 用户由 requirepass 设置口令，仅供运维与 iotctl 使用。
set -eu

: "${IOT_VALKEY_PASSWORD:?缺少 IOT_VALKEY_PASSWORD}"
: "${IOT_VALKEY_CONNECTOR_PASSWORD:?缺少 IOT_VALKEY_CONNECTOR_PASSWORD}"
: "${IOT_VALKEY_PROCESSOR_PASSWORD:?缺少 IOT_VALKEY_PROCESSOR_PASSWORD}"
: "${IOT_VALKEY_DATA_WRITER_PASSWORD:?缺少 IOT_VALKEY_DATA_WRITER_PASSWORD}"
: "${IOT_VALKEY_DATA_API_PASSWORD:?缺少 IOT_VALKEY_DATA_API_PASSWORD}"
: "${IOT_VALKEY_COMMAND_PASSWORD:?缺少 IOT_VALKEY_COMMAND_PASSWORD}"
: "${IOT_VALKEY_DEVICE_PASSWORD:?缺少 IOT_VALKEY_DEVICE_PASSWORD}"
: "${IOT_VALKEY_RULE_PASSWORD:?缺少 IOT_VALKEY_RULE_PASSWORD}"
: "${IOT_VALKEY_SCHEDULER_PASSWORD:?缺少 IOT_VALKEY_SCHEDULER_PASSWORD}"
: "${IOT_VALKEY_READER_PASSWORD:?缺少 IOT_VALKEY_READER_PASSWORD}"
: "${IOT_VALKEY_MONITOR_PASSWORD:?缺少 IOT_VALKEY_MONITOR_PASSWORD}"
: "${IOT_VALKEY_IAM_PASSWORD:?缺少 IOT_VALKEY_IAM_PASSWORD}"
: "${IOT_VALKEY_APIGW_PASSWORD:?缺少 IOT_VALKEY_APIGW_PASSWORD}"

# 禁止在配置值中追加其他指令。零表示不限内存，不适合 noeviction 的本地验证环境。
: "${IOT_VALKEY_MAXMEMORY:=512mb}"
case "$IOT_VALKEY_MAXMEMORY" in
  *[!0-9kKmMgGbB]*|'') echo 'IOT_VALKEY_MAXMEMORY 格式错误' >&2; exit 1 ;;
esac
if ! printf '%s\n' "$IOT_VALKEY_MAXMEMORY" | grep -Eiq '^[1-9][0-9]*([kmg]b?)?$'; then
  echo 'IOT_VALKEY_MAXMEMORY 应为正整数，可带 kb、mb、gb 后缀' >&2
  exit 1
fi

# 业务用户的命令集合：全部命令去掉管理类与危险类（KEYS、FLUSHALL、CONFIG、DEBUG 等），不允许 pub/sub 频道。
# key 模式只约束带 key 参数的命令；SCAN、KEYS、RANDOMKEY 遍历的是整个 keyspace，会泄露其他前缀的 key 名
# （含租户、设备 ID），因此一并禁止。业务代码按确定的 key 访问，不需要遍历。
NO_KEYSPACE_SCAN="-keys -scan -randomkey"
APP_CMDS="+@all -@admin -@dangerous ${NO_KEYSPACE_SCAN} resetchannels"

out_dir=/run/iot-valkey
mkdir -p "$out_dir"
umask 0077
cat >"$out_dir/users.conf" <<CONF
maxmemory ${IOT_VALKEY_MAXMEMORY}
requirepass ${IOT_VALKEY_PASSWORD}
user connector on >${IOT_VALKEY_CONNECTOR_PASSWORD} resetkeys ~iot:sess:* ~iot:node:* ~iot:rl:connector:* ${APP_CMDS}
user processor on >${IOT_VALKEY_PROCESSOR_PASSWORD} resetkeys ~iot:proc:* %R~iot:sess:* %R~iot:node:index ${APP_CMDS}
user data-writer on >${IOT_VALKEY_DATA_WRITER_PASSWORD} resetkeys ~iot:dp:* ~iot:dp-proof:* ${APP_CMDS}
user data-api on >${IOT_VALKEY_DATA_API_PASSWORD} resetkeys %R~iot:dp:* resetchannels -@all +@read +@connection -@dangerous ${NO_KEYSPACE_SCAN}
user command on >${IOT_VALKEY_COMMAND_PASSWORD} resetkeys ~iot:cq:* ~iot:rl:command:* %R~iot:sess:* %R~iot:node:* ${APP_CMDS}
user device on >${IOT_VALKEY_DEVICE_PASSWORD} resetkeys ~iot:rl:device:* ~iot:nonce:device:* %R~iot:sess:* resetchannels -@all +@connection +cluster|slots +cluster|shards +hgetall +get +set +eval +evalsha +time
user rule on >${IOT_VALKEY_RULE_PASSWORD} resetkeys ~iot:rs:* ~iot:rl:rule:* %R~iot:dp:* %R~iot:dp-proof:* ${APP_CMDS}
user scheduler on >${IOT_VALKEY_SCHEDULER_PASSWORD} resetkeys ~iot:sch:* ${APP_CMDS}
user iam on >${IOT_VALKEY_IAM_PASSWORD} resetkeys ~iot:iam:* ~iot:rl:iam:* ${APP_CMDS}
user apigw on >${IOT_VALKEY_APIGW_PASSWORD} resetkeys ~iot:apigw:* ~iot:rl:apigw:* ~iot:nonce:apigw:* ${APP_CMDS}
user reader on >${IOT_VALKEY_READER_PASSWORD} resetkeys %R~iot:sess:* %R~iot:node:* %R~iot:dp:* resetchannels -@all +@read +@connection -@dangerous ${NO_KEYSPACE_SCAN}
user monitor on >${IOT_VALKEY_MONITOR_PASSWORD} resetkeys resetchannels -@all +@connection +info +ping +config|get +client|list +slowlog|get +slowlog|len +latency|latest +memory|stats +cluster|info
CONF
chown valkey:valkey "$out_dir" "$out_dir/users.conf"

exec docker-entrypoint.sh valkey-server /etc/valkey/valkey.conf
