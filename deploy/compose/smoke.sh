#!/usr/bin/env bash
# 本地全栈冒烟验证（make smoke）：逐项检查账号权限、存储与可观测性链路，任一项失败即以非零状态退出。
#
# 依赖：bash、curl、docker compose；其余工具（psql、valkey-cli、nats、aws、telemetrygen）都在容器内执行。
# 环境变量：
#   COMPOSE   compose 命令前缀（Makefile 传入，含 --project-directory / -f / --env-file）
#   ENV_FILE  口令与端口文件，默认 deploy/compose/.env
#   SMOKE_TIMEOUT  异步链路（追踪、日志、指标、告警邮件）的最长等待秒数，默认 120
set -Eeuo pipefail

cd "$(dirname "$0")/../.."

ENV_FILE=${ENV_FILE:-deploy/compose/.env}
COMPOSE=${COMPOSE:-docker compose --project-directory deploy/compose -f deploy/compose/docker-compose.yaml --env-file ${ENV_FILE}}
SMOKE_TIMEOUT=${SMOKE_TIMEOUT:-120}

if [[ ! -f $ENV_FILE ]]; then
  echo "✗ 未找到 ${ENV_FILE}，请先执行 make up" >&2
  exit 1
fi
# .env 只包含 KEY=VALUE（值不含空格与引号），可直接作为 shell 变量载入
set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

read -r -a compose <<<"$COMPOSE"
compose_obs=("${compose[@]}" --profile infra --profile observability --profile demo)

host=${IOT_BIND_ADDR:-127.0.0.1}
[[ $host == 0.0.0.0 ]] && host=127.0.0.1
# 没有认证的端口固定绑定 127.0.0.1，不随 IOT_BIND_ADDR 变化（docker-compose.yaml 头部注释）
lo=127.0.0.1

# 临时文件放在仓库的 tmp/ 下（AGENTS.md §2.5），退出时删除
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/smoke.XXXXXX")
trap 'rm -rf "$work"' EXIT

passed=0
failed=0
failures=()

# check 执行一项检查：命令输出写入临时日志，失败时打印日志末尾。
check() {
  local name=$1
  shift
  local log="$work/check.log"
  if "$@" >"$log" 2>&1; then
    printf '  \033[32m✓\033[0m %s\n' "$name"
    passed=$((passed + 1))
  else
    printf '  \033[31m✗\033[0m %s\n' "$name"
    sed 's/^/      /' "$log" | tail -n 20
    failed=$((failed + 1))
    failures+=("$name")
  fi
}

# eventually 在 SMOKE_TIMEOUT 秒内反复执行命令，直到成功（用于异步链路）。
eventually() {
  local deadline=$((SECONDS + SMOKE_TIMEOUT))
  until "$@"; do
    if ((SECONDS >= deadline)); then
      echo "等待 ${SMOKE_TIMEOUT}s 后仍未满足：$*"
      return 1
    fi
    sleep 3
  done
}

# rand_hex 输出 n 字节的随机十六进制串。
rand_hex() {
  head -c "$1" /dev/urandom | od -An -tx1 | tr -d ' \n'
}

# prom_value 执行即时 PromQL 查询，输出第一个样本的值（无结果时输出空）。
prom_value() {
  curl -sf --max-time 10 --get "http://${lo}:${IOT_PROMETHEUS_PORT}/api/v1/query" \
    --data-urlencode "query=$1" | grep -oE '"value":\[[^]]*\]' | head -n1 | sed -E 's/.*,"([^"]*)"\]/\1/'
}

# ---------------------------------------------------------------------------
# 1. 容器状态
# ---------------------------------------------------------------------------
# 一次性服务（*-init、*-migrate、*-bootstrap、*-consumers-ready）须成功退出，其余须 running 且 healthy。
check_containers() {
  local rows bad
  rows=$("${compose_obs[@]}" ps -a --format '{{.Service}}|{{.State}}|{{.Health}}|{{.ExitCode}}')
  echo "$rows"
  [[ -n $rows ]] || return 1
  bad=$(awk -F'|' '
    $1 ~ /-(init|migrate|bootstrap|consumers-ready)$/ { if ($2 != "exited" || $4 != "0") print; next }
    { if ($2 != "running" || $3 != "healthy") print }
  ' <<<"$rows")
  [[ -z $bad ]]
}

# check_loopback_ports 校验没有认证的端口只发布在 127.0.0.1（不随 IOT_BIND_ADDR 对局域网开放）。
check_loopback_ports() {
  local fails=0 svc port got
  for pair in seaweedfs:9333 seaweedfs:8888 nats:8222 otel-collector:4317 otel-collector:4318 \
    prometheus:9090 alertmanager:9093 loki:3100 tempo:3200 mailpit:8025 mailpit:1025 \
    {iam,product,device,pki,script-p0,script-p1,scheduler,processor,command,data-api,connector-1,connector-2}:{9000,9090} \
    {rule-eval,alarm,notify-api,ota}:{9000,9090} rule-eval:8080 local-ingress:{8443,19131,19134,19035,19135,19037,19137} \
    data-writer:9090 push:8080 push:9090 apigw:8080 apigw:9090; do
    svc=${pair%%:*} port=${pair##*:}
    got=$("${compose_obs[@]}" port "$svc" "$port" 2>&1) || true
    if [[ $got == 127.0.0.1:* ]]; then
      echo "ok   ${svc}:${port} -> ${got}"
    else
      echo "FAIL ${svc}:${port} -> ${got}（期望只绑定 127.0.0.1）"
      fails=$((fails + 1))
    fi
  done
  return "$fails"
}

# ---------------------------------------------------------------------------
# 2. PostgreSQL：14 个库的 migrator / app 账号可连接；app 非 owner，RLS 对 app 生效
# ---------------------------------------------------------------------------
check_pg_accounts() {
  "${compose[@]}" exec -T \
    -e MIGRATOR_PASSWORD="$IOT_PG_MIGRATOR_PASSWORD" -e APP_PASSWORD="$IOT_PG_APP_PASSWORD" \
    postgres bash -s <<'SH'
set -euo pipefail
fails=0
for svc in iam product device pki command scheduler rule alarm notify ota data asset edge video; do
  for kind in migrator app; do
    pass_var="${kind^^}_PASSWORD"
    got=$(PGPASSWORD="${!pass_var}" psql -h 127.0.0.1 -U "${svc}_${kind}" -d "iot_${svc}" -tAc 'SELECT current_user' 2>&1) || true
    if [[ $got == "${svc}_${kind}" ]]; then
      echo "ok   iot_${svc} ${svc}_${kind}"
    else
      echo "FAIL iot_${svc} ${svc}_${kind}: ${got}"
      fails=$((fails + 1))
    fi
  done
done
exit "$fails"
SH
}

# check_pg_timeouts 校验 PG-42 账号级超时与清理身份隔离，并以 device_app 登录确认实际生效。
check_pg_timeouts() {
  "${compose[@]}" exec -T -e APP_PASSWORD="$IOT_PG_APP_PASSWORD" postgres bash -s <<'SH'
set -euo pipefail
q() { PGPASSWORD="$APP_PASSWORD" psql -h 127.0.0.1 -U device_app -d iot_device -v ON_ERROR_STOP=1 -tAq -c "$1"; }
fails=0
declare -A want=(
  [app]="statement_timeout=5s,lock_timeout=2s,idle_in_transaction_session_timeout=30s"
  [ro]="statement_timeout=30s,lock_timeout=2s,idle_in_transaction_session_timeout=30s"
  [platform]="statement_timeout=60s,lock_timeout=5s,idle_in_transaction_session_timeout=60s"
  [migrator]="statement_timeout=15min,lock_timeout=5s,idle_in_transaction_session_timeout=60s"
  [purge]="statement_timeout=10min,lock_timeout=5s,idle_in_transaction_session_timeout=60s"
)
# 一次读取所有角色的默认值。服务和账号名单由下方循环给出，缺行也要失败。
declare -A settings=()
rows=$(q "SELECT rolname, array_to_string(ARRAY(SELECT unnest(rolconfig) ORDER BY 1 DESC), ',')
            FROM pg_roles WHERE rolname ~ '^[a-z]+_(app|ro|platform|migrator|purge)$'")
while IFS='|' read -r role value; do
  if [[ -n $role ]]; then settings[$role]=$value; fi
done <<<"$rows"
for svc in iam product device pki command scheduler rule alarm notify ota data asset edge video; do
  kinds=(app ro platform migrator)
  if [[ $svc != asset && $svc != edge && $svc != video ]]; then kinds+=(purge); fi
  for kind in "${kinds[@]}"; do
    role="${svc}_${kind}"
    got=${settings[$role]:-}
    # 按 statement、lock、idle 的顺序比较（ORDER BY DESC 恰好得到该顺序）
    if [[ $got == "${want[$kind]}" ]]; then
      echo "ok   ${role} ${got}"
    else
      echo "FAIL ${role}: ${got}（期望 ${want[$kind]}）"
      fails=$((fails + 1))
    fi
  done
done
isolated=$(q "SELECT count(*) FROM pg_roles r
 WHERE right(rolname, 6)='_purge' AND rolcanlogin AND NOT rolinherit AND NOT rolbypassrls
   AND NOT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication)
   AND NOT EXISTS (SELECT 1 FROM pg_auth_members WHERE r.oid IN (member,roleid))
   AND NOT EXISTS (SELECT 1 FROM pg_database d WHERE left(datname,4)='iot_'
     AND has_database_privilege(r.oid,d.oid,'CONNECT') <> (rolname=substring(datname FROM 5)||'_purge'))")
if [[ $isolated != 11 ]]; then
  echo "FAIL 通过身份和连接范围核对的清理账号数 $isolated（期望 11）"
  fails=$((fails + 1))
fi
eff=$(q "SELECT current_setting('statement_timeout') || ',' || current_setting('lock_timeout') || ',' || current_setting('idle_in_transaction_session_timeout')")
if [[ $eff == "5s,2s,30s" ]]; then
  echo "ok   device_app 会话实际生效 ${eff}"
else
  echo "FAIL device_app 会话实际值 ${eff}（期望 5s,2s,30s）"
  fails=$((fails + 1))
fi
exit "$fails"
SH
}

# 本地 PG 脚本只建通用账号。再检查 iotctl 创建的 P3 登录与迁移实际授予的列权限。
check_pg_p3_roles() {
  "${compose[@]}" exec -T postgres bash -s <<'SH'
set -euo pipefail
check_access() {
  local service=$1 result
  result=$(PGPASSWORD="$IOT_PG_APP_PASSWORD" psql --no-psqlrc -h 127.0.0.1 \
    -U "${service}_app" -d "iot_$service" -v ON_ERROR_STOP=1 -tAq)
  if [[ $result != t ]]; then
    echo "FAIL $service 的 P3 表权限、组继承或登录隔离不符合约定" >&2
    return 1
  fi
}
check_access rule <<'SQL'
SELECT count(*) = 3
   AND bool_and(rolcanlogin = (rolname <> 'rule_sink_app')
       AND NOT (rolsuper OR rolbypassrls OR rolcreatedb OR rolcreaterole OR rolreplication))
   AND pg_has_role('rule_sink_default','rule_sink_app','USAGE')
   AND NOT pg_has_role('rule_sink_default','rule_sink_app','SET')
   AND NOT pg_has_role('rule_sink_default','rule_app','MEMBER')
   AND has_column_privilege('rule_sink_default','rule_sink_route','tenant_id','SELECT')
   AND has_column_privilege('rule_sink_default','rule_delivery_attempt','outcome','UPDATE')
   AND NOT has_any_column_privilege('rule_sink_default','rule_sink_route','UPDATE')
   AND NOT has_any_column_privilege('rule_sink_default','tenant_data_key','SELECT')
   AND NOT has_any_column_privilege('rule_sink_default','rule_definition','SELECT')
   AND NOT has_any_column_privilege('rule_sink_default','mq_outbox','INSERT')
   AND EXISTS (SELECT 1 FROM pg_policies WHERE schemaname='public'
        AND tablename='rule_sink_dispatch' AND policyname='sink_group' AND permissive='RESTRICTIVE')
FROM pg_roles WHERE rolname IN ('rule_sink_default','rule_sink_app','data_writer_app');
SQL
check_access data <<'SQL'
SELECT NOT pg_has_role('data_writer_app','data_app','MEMBER')
   AND NOT EXISTS (
       SELECT FROM unnest(ARRAY['ingest_health','ingest_progress','ingest_bitmap','ingest_checkpoint',
                                'ingest_plan_gc','ingest_recovery_audit','ingest_retired_epoch']) AS t(name)
       CROSS JOIN unnest(ARRAY['data_ro','data_platform']) AS r(role_name)
       WHERE has_any_column_privilege(r.role_name::name,t.name,'SELECT,INSERT,UPDATE,REFERENCES')
          OR has_table_privilege(r.role_name::name,t.name,'DELETE,TRUNCATE'))
   AND (SELECT array_agg(attname::text ORDER BY attname::text COLLATE "C")
          FROM pg_attribute
         WHERE attrelid='public.data_task'::regclass AND attnum>0 AND NOT attisdropped
           AND has_column_privilege('data_platform',attrelid,attnum,'SELECT'))
       = ARRAY['end_time','id','progress_time','state','tenant_id']
   AND has_column_privilege('data_writer_app','ingest_health','frozen','UPDATE')
   AND has_column_privilege('data_writer_app','ingest_checkpoint','state','UPDATE')
   AND has_column_privilege('data_writer_app','rollup_batch','state','UPDATE')
   AND NOT has_any_column_privilege('data_writer_app','data_export_spec','SELECT')
   AND NOT has_any_column_privilege('data_writer_app','rollup_schedule','UPDATE')
   AND has_column_privilege('data_app','ingest_health','frozen','SELECT')
   AND NOT has_any_column_privilege('data_app','ingest_health','UPDATE')
   -- 重放和检查点按真实来源、序号与冻结原因复核。枚举有效授权，缺列和越界读都要失败。
   AND (SELECT array_agg(attname::text ORDER BY attname::text COLLATE "C")
          FROM pg_attribute
         WHERE attrelid='public.ingest_progress'::regclass AND attnum>0 AND NOT attisdropped
           AND has_column_privilege('data_app',attrelid,attnum,'SELECT'))
       = ARRAY['base_seq','contiguous_seq','frozen_reason','source_epoch','stream','stream_created_at','tail_seq']
   AND NOT has_any_column_privilege('data_app','ingest_progress','INSERT,UPDATE,REFERENCES')
   AND NOT has_table_privilege('data_app','ingest_progress','SELECT,DELETE,TRUNCATE')
   AND (SELECT array_agg(attname::text ORDER BY attname::text COLLATE "C")
          FROM pg_attribute
         WHERE attrelid='public.ingest_plan_gc'::regclass AND attnum>0 AND NOT attisdropped
           AND has_column_privilege('data_app',attrelid,attnum,'SELECT'))
       = ARRAY['block_size','guard_seq','intent','plan_created_at','retired_through','source_epoch','source_partition']
   AND NOT has_any_column_privilege('data_app','ingest_plan_gc','INSERT,REFERENCES')
   AND NOT has_table_privilege('data_app','ingest_plan_gc','SELECT,DELETE,TRUNCATE')
   AND NOT has_any_column_privilege('data_app','ingest_checkpoint','UPDATE')
   AND NOT has_any_column_privilege('data_app','ingest_plan_gc','UPDATE');
SQL
SH
}

check_pg_rls() {
  local table
  table="smoke_rls_$(rand_hex 4)"
  "${compose[@]}" exec -T \
    -e MIGRATOR_PASSWORD="$IOT_PG_MIGRATOR_PASSWORD" -e APP_PASSWORD="$IOT_PG_APP_PASSWORD" -e T="$table" \
    postgres bash -s <<'SH'
set -euo pipefail
mig() { PGPASSWORD="$MIGRATOR_PASSWORD" psql -h 127.0.0.1 -U device_migrator -d iot_device -v ON_ERROR_STOP=1 -tAq "$@"; }
app() { PGPASSWORD="$APP_PASSWORD" psql -h 127.0.0.1 -U device_app -d iot_device -v ON_ERROR_STOP=1 -tAq "$@"; }
cleanup() { mig -c "DROP TABLE IF EXISTS ${T}" >/dev/null 2>&1 || true; }
trap cleanup EXIT
a=0190f3c2-0000-7000-8000-00000000000a
b=0190f3c2-0000-7000-8000-00000000000b

# migrator 建表并开启 ENABLE + FORCE RLS（database-postgresql.md PG-22）
mig <<SQL
CREATE TABLE ${T} (id uuid NOT NULL, tenant_id uuid NOT NULL, CONSTRAINT pk_${T} PRIMARY KEY (id));
ALTER TABLE ${T} ENABLE ROW LEVEL SECURITY;
ALTER TABLE ${T} FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_${T}_tenant ON ${T}
  USING (tenant_id = current_setting('app.tenant_id')::uuid)
  WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);
SQL

owner=$(mig -c "SELECT tableowner FROM pg_tables WHERE tablename = '${T}'")
[[ $owner == device_migrator ]] || { echo "表 owner 应为 device_migrator，实际 ${owner}"; exit 1; }
echo "ok   表 owner 为 device_migrator，device_app 经默认权限获得 DML"

# app 在租户 A 的事务内写入本租户数据
app <<SQL
BEGIN;
\o /dev/null
SELECT set_config('app.tenant_id', '${a}', true);
\o
INSERT INTO ${T} (id, tenant_id) VALUES ('0190f3c2-0000-7000-8000-000000000001', '${a}');
COMMIT;
SQL
echo "ok   app 在租户 A 上下文写入本租户数据"

# app 在租户 A 的事务内写入租户 B 的数据必须被拒绝
if app -c "BEGIN; SELECT set_config('app.tenant_id', '${a}', true); INSERT INTO ${T} (id, tenant_id) VALUES ('0190f3c2-0000-7000-8000-000000000002', '${b}'); COMMIT;" >/dev/null 2>&1; then
  echo "FAIL 跨租户写入未被 RLS 拒绝"; exit 1
fi
echo "ok   跨租户写入被 RLS 拒绝"

# 租户 B 看不到租户 A 的数据
n=$(app <<SQL
BEGIN;
\o /dev/null
SELECT set_config('app.tenant_id', '${b}', true);
\o
SELECT count(*) FROM ${T};
COMMIT;
SQL
)
[[ $n == 0 ]] || { echo "FAIL 租户 B 读到了 ${n} 行租户 A 的数据"; exit 1; }
echo "ok   租户 B 读不到租户 A 的数据"

# 未设置租户时 fail closed（PG-23）
if app -c "SELECT count(*) FROM ${T}" >/dev/null 2>&1; then
  echo "FAIL 未设置 app.tenant_id 时查询未报错"; exit 1
fi
echo "ok   未设置租户时查询报错（fail closed）"

# app 不能建表（非 owner、无 CREATE 权限）
if app -c "CREATE TABLE ${T}_x (id int)" >/dev/null 2>&1; then
  app -c "DROP TABLE ${T}_x" >/dev/null 2>&1 || true
  echo "FAIL device_app 竟然可以建表"; exit 1
fi
echo "ok   device_app 无建表权限"
SH
}

# ---------------------------------------------------------------------------
# 3. Valkey：ACL 用户只能访问自己的 key 前缀
# ---------------------------------------------------------------------------
check_valkey_acl() {
  "${compose[@]}" exec -T \
    -e P_DEFAULT="$IOT_VALKEY_PASSWORD" -e P_CONNECTOR="$IOT_VALKEY_CONNECTOR_PASSWORD" \
    -e P_DATA="$IOT_VALKEY_DATA_WRITER_PASSWORD" -e P_READER="$IOT_VALKEY_READER_PASSWORD" \
    -e P_MONITOR="$IOT_VALKEY_MONITOR_PASSWORD" -e P_IAM="$IOT_VALKEY_IAM_PASSWORD" \
    -e P_APIGW="$IOT_VALKEY_APIGW_PASSWORD" \
    valkey bash -s <<'SH'
set -uo pipefail
fails=0
# expect <期望输出的正则> <用户> <口令> <命令...>
expect() {
  local want=$1 user=$2 pass=$3
  shift 3
  local got
  got=$(valkey-cli --no-auth-warning --user "$user" --pass "$pass" "$@" 2>&1)
  if grep -Eq "$want" <<<"$got"; then
    echo "ok   ${user}: $* -> ${got}"
  else
    echo "FAIL ${user}: $* -> ${got}（期望匹配 ${want}）"
    fails=$((fails + 1))
  fi
}
expect '^PONG$' default "$P_DEFAULT" PING
expect '^OK$' connector "$P_CONNECTOR" SET iot:sess:smoke 1 EX 60
expect 'NOPERM' connector "$P_CONNECTOR" SET iot:dp:smoke 1 EX 60
expect '^OK$' data-writer "$P_DATA" SET iot:dp:smoke 1 EX 60
expect 'NOPERM' data-writer "$P_DATA" GET iot:sess:smoke
# 规则脚本可读两种最新值键，但不能借用自己的 Lua 写权限改写它们。
expect '^[01]$' data-writer "$P_DATA" HSET iot:dp-proof:smoke marker trusted
expect '^[01]$' data-writer "$P_DATA" HSET iot:dp:smoke-hash marker value
expect '^1$' data-writer "$P_DATA" EXPIRE iot:dp-proof:smoke 60
expect '^1$' data-writer "$P_DATA" EXPIRE iot:dp:smoke-hash 60
expect '^[0-9]{10}$' rule "$IOT_VALKEY_RULE_PASSWORD" EVAL_RO "return redis.call('TIME')[1]" 0
expect '^trusted$' rule "$IOT_VALKEY_RULE_PASSWORD" EVAL_RO "return redis.call('HMGET', KEYS[1], 'marker')" 1 iot:dp-proof:smoke
expect '^5$' rule "$IOT_VALKEY_RULE_PASSWORD" HSTRLEN iot:dp:smoke-hash marker
expect '^OK$' rule "$IOT_VALKEY_RULE_PASSWORD" SET iot:rs:ticket:smoke value EX 30
expect '^OK$' rule "$IOT_VALKEY_RULE_PASSWORD" SET iot:rl:rule:smoke value EX 30
expect 'NOPERM' rule "$IOT_VALKEY_RULE_PASSWORD" SCAN 0
for key in iot:dp-proof:smoke iot:dp:smoke-hash; do
  expect 'NOPERM' rule "$IOT_VALKEY_RULE_PASSWORD" HSET "$key" marker failed
  expect 'NOPERM|ACL|permissions' rule "$IOT_VALKEY_RULE_PASSWORD" EVAL "return redis.call('HSET', KEYS[1], 'marker', 'failed')" 1 "$key"
done
expect 'NOPERM' data-api "$IOT_VALKEY_DATA_API_PASSWORD" HMGET iot:dp-proof:smoke marker
expect 'NOPERM' reader "$P_READER" HMGET iot:dp-proof:smoke marker
expect 'NOPERM' processor "$IOT_VALKEY_PROCESSOR_PASSWORD" HMGET iot:dp-proof:smoke marker
# 真实会话按代标记写入，processor 与 command 只能读取，data-api 只能读取最新值。
expect '^OK$' connector "$P_CONNECTOR" SET iot:rl:connector:smoke 1 EX 60
expect '^1$' connector "$P_CONNECTOR" EVAL "return redis.call('EXISTS', KEYS[1])" 1 iot:sess:smoke
expect '^[0-9]{10}$' connector "$P_CONNECTOR" TIME
expect '^1$' connector "$P_CONNECTOR" WAITAOF 1 0 1000
expect 'NOPERM' connector "$P_CONNECTOR" GET iot:proc:smoke
expect '^OK$' processor "$IOT_VALKEY_PROCESSOR_PASSWORD" SET iot:proc:smoke 1 EX 60
expect '^1$' processor "$IOT_VALKEY_PROCESSOR_PASSWORD" GET iot:sess:smoke
expect 'NOPERM' processor "$IOT_VALKEY_PROCESSOR_PASSWORD" SET iot:sess:smoke 2
expect '^[0-9]+$' processor "$IOT_VALKEY_PROCESSOR_PASSWORD" ZCARD iot:node:index
expect 'NOPERM' processor "$IOT_VALKEY_PROCESSOR_PASSWORD" ZADD iot:node:index 1 smoke
expect 'NOPERM' processor "$IOT_VALKEY_PROCESSOR_PASSWORD" GET iot:node:smoke
expect 'NOPERM' processor "$IOT_VALKEY_PROCESSOR_PASSWORD" SCAN 0
expect '^OK$' command "$IOT_VALKEY_COMMAND_PASSWORD" SET iot:rl:command:smoke 1 EX 60
expect '^1$' command "$IOT_VALKEY_COMMAND_PASSWORD" GET iot:sess:smoke
expect 'NOPERM' command "$IOT_VALKEY_COMMAND_PASSWORD" SET iot:node:smoke 1
expect 'NOPERM' command "$IOT_VALKEY_COMMAND_PASSWORD" SET iot:rl:connector:smoke 1
expect '^OK$' device "$IOT_VALKEY_DEVICE_PASSWORD" SET iot:rl:device:smoke 1 EX 60
expect '^OK$' device "$IOT_VALKEY_DEVICE_PASSWORD" SET iot:nonce:device:smoke 1 EX 60
expect '^1$' device "$IOT_VALKEY_DEVICE_PASSWORD" GET iot:sess:smoke
expect 'NOPERM' device "$IOT_VALKEY_DEVICE_PASSWORD" SET iot:sess:smoke 2
expect 'NOPERM' device "$IOT_VALKEY_DEVICE_PASSWORD" GET iot:node:smoke
expect 'NOPERM' device "$IOT_VALKEY_DEVICE_PASSWORD" SET iot:nonce:apigw:smoke 1
expect '^1$' data-api "$IOT_VALKEY_DATA_API_PASSWORD" GET iot:dp:smoke
expect 'NOPERM' data-api "$IOT_VALKEY_DATA_API_PASSWORD" SET iot:dp:smoke 2
expect 'NOPERM' data-api "$IOT_VALKEY_DATA_API_PASSWORD" GET iot:sess:smoke
expect 'NOPERM' data-api "$IOT_VALKEY_DATA_API_PASSWORD" KEYS '*'
expect '^1$' reader "$P_READER" GET iot:sess:smoke
expect 'NOPERM' reader "$P_READER" SET iot:sess:smoke 2
expect 'NOPERM' connector "$P_CONNECTOR" FLUSHALL
# 遍历 keyspace 的命令会泄露其他前缀的 key 名，业务用户一律禁止
expect 'NOPERM' connector "$P_CONNECTOR" SCAN 0 MATCH '*'
expect 'NOPERM' connector "$P_CONNECTOR" KEYS '*'
expect 'NOPERM' connector "$P_CONNECTOR" RANDOMKEY
expect 'NOPERM' reader "$P_READER" KEYS '*'
expect 'NOPERM' reader "$P_READER" SCAN 0
expect 'NOPERM' reader "$P_READER" RANDOMKEY
expect 'redis_version|valkey_version' monitor "$P_MONITOR" INFO server
expect 'NOPERM' monitor "$P_MONITOR" GET iot:sess:smoke
# iam 只能访问 iot:iam:* 与 iot:rl:iam:*
expect '^OK$' iam "$P_IAM" SET iot:iam:smoke 1 EX 60
expect '^OK$' iam "$P_IAM" SET iot:rl:iam:smoke 1 EX 60
expect 'NOPERM' iam "$P_IAM" GET iot:sess:smoke
expect 'NOPERM' iam "$P_IAM" SET iot:rl:apigw:smoke 1 EX 60
expect 'NOPERM' iam "$P_IAM" SCAN 0
expect 'NOPERM' iam "$P_IAM" GET iot:apigw:smoke
# apigw 只能访问 iot:apigw:*、iot:rl:apigw:*、iot:nonce:apigw:*；消费者 ack 前的 WAITAOF 可用（依赖 AOF 已开启，
# 返回本地落盘数 1 与副本数 0）
expect '^OK$' apigw "$P_APIGW" SET iot:apigw:smoke 1 EX 60
expect '^OK$' apigw "$P_APIGW" SET iot:rl:apigw:smoke 1 EX 60
expect '^OK$' apigw "$P_APIGW" SET iot:nonce:apigw:smoke 1 EX 60
expect '^1$' apigw "$P_APIGW" EVAL "return redis.call('EXISTS', KEYS[1])" 1 iot:apigw:smoke
expect '^1$' apigw "$P_APIGW" WAITAOF 1 0 1000
expect 'NOPERM' apigw "$P_APIGW" GET iot:iam:smoke
expect 'NOPERM' apigw "$P_APIGW" SET iot:rl:iam:smoke 1 EX 60
expect 'NOPERM' apigw "$P_APIGW" SET iot:nonce:smoke 1 EX 60
expect 'NOPERM' apigw "$P_APIGW" SCAN 0
expect 'NOPERM' apigw "$P_APIGW" FLUSHALL
expect '^yes$' default "$P_DEFAULT" CONFIG GET appendonly
valkey-cli --no-auth-warning --user default --pass "$P_DEFAULT" DEL iot:dp-proof:smoke iot:dp:smoke-hash iot:rs:ticket:smoke iot:rl:rule:smoke \
  iot:sess:smoke iot:dp:smoke iot:iam:smoke iot:rl:iam:smoke \
  iot:proc:smoke iot:rl:connector:smoke iot:rl:command:smoke iot:apigw:smoke iot:rl:apigw:smoke iot:nonce:apigw:smoke >/dev/null
exit "$fails"
SH
}

# ---------------------------------------------------------------------------
# 4. NATS：JetStream 可用；服务用户不能删除 stream；SYS 账号可查询服务端
# ---------------------------------------------------------------------------
check_nats() {
  local suffix
  suffix=$(rand_hex 4)
  "${compose[@]}" run --rm -T -e S="$suffix" nats-box sh -s <<'SH'
set -eu
stream="SMOKE_${S}"
subject="smoke.${S}"
cleanup() { nats stream rm -f "$stream" >/dev/null 2>&1 || true; }
trap cleanup EXIT

nats account info | grep -q 'JetStream Account Information'
echo "ok   iotctl: JetStream 已对 IOT 账号启用"

nats stream add "$stream" --subjects "$subject" --storage file --replicas 1 --retention limits \
  --discard old --max-age 10m --dupe-window 1m --defaults >/dev/null
nats pub "$subject" "hello" --header "Nats-Msg-Id:smoke-1" >/dev/null 2>&1
nats pub "$subject" "hello" --header "Nats-Msg-Id:smoke-1" >/dev/null 2>&1
msgs=$(nats stream info "$stream" --json | grep -oE '"messages": *[0-9]+' | grep -oE '[0-9]+$')
[ "$msgs" = "1" ] || { echo "FAIL 期望去重后 1 条消息，实际 ${msgs}"; exit 1; }
echo "ok   iotctl: 建流、发布、Nats-Msg-Id 去重正常"

# 选用尚未单独部署的 asset 代表共用口令账号。
shared() { nats --user asset --password "$IOT_NATS_SERVICE_PASSWORD" "$@"; }
ota() { nats --user ota --password "$IOT_NATS_OTA_PASSWORD" "$@"; }
pki() { nats --user pki --password "$IOT_NATS_PKI_PASSWORD" "$@"; }
device() { nats --user device --password "$IOT_NATS_DEVICE_PASSWORD" "$@"; }
replay() { nats --user data-api --password "$IOT_NATS_DATA_API_PASSWORD" "$@"; }
shared pub "$subject" "from-asset" >/dev/null 2>&1
ota req '$JS.API.STREAM.INFO.AUDIT' '' --raw | grep -q 'stream_info_response'
shared req '$JS.API.INFO' '' --raw | grep -q 'account_info_response'
device req '$JS.API.INFO' '' --raw | grep -q 'account_info_response'
device pub "iot.down.smoke" "device" >/dev/null
replay req '$JS.API.INFO' '' --raw | grep -q 'account_info_response'
echo "ok   asset、ota、device、data-api 连接成功"

# 只发送烟测消息。即使错误放行，租约键上的发布也会因期望的序号不匹配被 JetStream 拒绝。
deny_publish() {
  out=$("$1" pub "$2" "smoke" --header 'Nats-Expected-Last-Subject-Sequence:9223372036854775807' 2>&1 || true)
  case "$out" in
    *"Permissions Violation for Publish"*) ;;
    *) echo "FAIL $1 发布 $2 未收到权限拒绝：$out"; exit 1 ;;
  esac
}
for subj in "dom.product.smoke.${S}" "dom.device.smoke.${S}" "audit.device.smoke.${S}" "task.device.smoke.${S}" \
  "iot.evt.0.status.smoke" "dlq.device.smoke.${S}" \
  '$JS.API.CONSUMER.MSG.NEXT.DOMAIN.device-dom-product' '$JS.API.CONSUMER.MSG.NEXT.TASKS.device-task-import' \
  '$JS.API.CONSUMER.MSG.NEXT.TASKS.device-task-export' '$JS.API.CONSUMER.MSG.NEXT.EVENTS_7.device-status' \
  '$KV.iot_leader.outbox.device' '$KV.iot_leader.task-cleanup.device'; do
  deny_publish shared "$subj"
done
for subj in dom.pki.certificate.revoked audit.pki.ca.imported audit.pki.certificate.generated \
  '$KV.iot_leader.outbox.pki' '$KV.iot_leader.expiry.pki'; do
  deny_publish shared "$subj"
  deny_publish device "$subj"
done
for s in DOMAIN AUDIT KV_iot_leader; do
  pki req "\$JS.API.STREAM.INFO.$s" '' --raw | grep -q 'stream_info_response'
done
for subj in dom.iam.permission.changed "dom.pki.smoke.${S}" "audit.pki.ca.smoke" "audit.device.smoke.${S}" \
  '$KV.iot_leader.outbox.device' '$JS.API.STREAM.INFO.DLQ' '$JS.API.CONSUMER.MSG.NEXT.AUDIT.iam-audit'; do
  deny_publish pki "$subj"
done
out=$(timeout 5 nats --user pki --password "$IOT_NATS_PKI_PASSWORD" sub dom.iam.app.changed 2>&1 || true)
case "$out" in
  *"Permissions Violation for Subscription"*) ;;
  *) echo "FAIL pki 订阅 dom.iam.app.changed 未被拒绝"; exit 1 ;;
esac
echo "ok   pki 独立口令、流查询、审计与吊销主题、三把租约以及权限广播的授权边界"
for subj in "dom.product.smoke.${S}" "audit.iam.smoke.${S}" '$JS.API.CONSUMER.MSG.NEXT.AUDIT.iam-audit' \
  '$JS.API.CONSUMER.MSG.NEXT.DOMAIN.apigw-dom-token' '$JS.API.STREAM.DELETE.'"$stream"; do
  deny_publish device "$subj"
done
for subj in dom.iam.permission.changed dom.iam.app.changed dom.product.product.changed dom.device.device.changed \
  dom.pki.tenant_ca.changed dom.device.device.purge_requested dom.product.product.purge_requested \
  dom.iam.tenant.purge_requested dom.iam.user.credential_changed dom.data.security.sampled "task.device.smoke.${S}"; do
  deny_publish replay "$subj"
done
deny_publish shared '$JS.API.STREAM.DELETE.'"$stream"
out=$(timeout 5 nats --user device --password "$IOT_NATS_DEVICE_PASSWORD" sub 'dom.iam.>' 2>&1 || true)
case "$out" in
  *"Permissions Violation for Subscription"*) ;;
  *) echo "FAIL device 订阅其他服务领域事件未被拒绝：$out"; exit 1 ;;
esac
echo "ok   device、共用账号与重放账号的越权操作被拒绝"

# iam 使用独立口令与最小授权（deploy/nats/nats-server.conf 的 IAM_PERMISSIONS）：只读 JetStream 账号信息作为正向对照，
# 不向 dom.iam / audit.iam 发布（会进入 DOMAIN / AUDIT 并被消费）
iam() { nats --user iam --password "$IOT_NATS_IAM_PASSWORD" "$@"; }
iam req '$JS.API.INFO' '' --raw | grep -q 'account_info_response'
iam req '$JS.API.STREAM.INFO.TASKS' '' --raw | grep -q 'stream_info_response'
for durable in iam-task-user-import iam-task-audit-export iam-task-login-export; do
  iam req "\$JS.API.CONSUMER.INFO.TASKS.$durable" '' --raw | grep -q 'consumer_info_response'
done
deny_publish iam '$JS.API.CONSUMER.INFO.TASKS.device-task-import'
deny_publish iam '$KV.iot_leader.log-seal.device'
deny_publish device '$KV.iot_leader.log-seal.iam'
echo "ok   iam: 以独立口令连接，可调用已授权的 JetStream API"
for subj in "dom.device.smoke.${S}" "audit.device.smoke.${S}" "$subject"; do
  if iam pub "$subj" "from-iam" >/dev/null 2>&1; then
    echo "FAIL iam 竟然可以发布 ${subj}"; exit 1
  fi
done
echo "ok   iam: 发布其他服务的领域事件、审计与未授权 subject 被拒绝"
# 授权通过时 nats sub 会一直等待消息，用 timeout 限时，并以服务端返回的 Permissions Violation 判定被拒绝
out=$(timeout 5 nats --user iam --password "$IOT_NATS_IAM_PASSWORD" sub "dom.device.>" 2>&1 || true)
case "$out" in
  *"Permissions Violation for Subscription"*) echo "ok   iam: 订阅未授权 subject 被拒绝" ;;
  *) echo "FAIL iam 订阅 dom.device.> 未被拒绝：${out}"; exit 1 ;;
esac
if iam stream rm -f "$stream" >/dev/null 2>&1; then
  echo "FAIL iam 用户竟然可以删除 stream"; exit 1
fi
echo "ok   iam: 删除 stream 被拒绝"

# apigw 使用独立口令与最小授权（APIGW_PERMISSIONS）：正向只读 JetStream 账号信息与 DOMAIN 状态，不发布 audit.apigw
# （会进入 AUDIT 并被 iam-audit 消费）；伪造 iam 的领域事件、发布他人审计、查询 AUDIT stream 都被拒绝
apigw() { nats --user apigw --password "$IOT_NATS_APIGW_PASSWORD" "$@"; }
apigw req '$JS.API.INFO' '' --raw | grep -q 'account_info_response'
apigw req '$JS.API.STREAM.INFO.DOMAIN' '' --raw | grep -q 'stream_info_response'
echo "ok   apigw: 以独立口令连接，可调用已授权的 JetStream API"
for subj in "dom.iam.token.revoked" "dom.iam.tenant.enabled" "audit.iam.smoke.${S}" "dlq.iam.smoke.${S}" \
  '$JS.API.STREAM.INFO.AUDIT' "$subject"; do
  if apigw pub "$subj" "from-apigw" >/dev/null 2>&1; then
    echo "FAIL apigw 竟然可以发布 ${subj}"; exit 1
  fi
done
echo "ok   apigw: 伪造 iam 领域事件、发布他人审计与死信、查询 AUDIT stream 被拒绝"
for subj in "dom.iam.permission.changed" "dom.iam.>"; do
  out=$(timeout 5 nats --user apigw --password "$IOT_NATS_APIGW_PASSWORD" sub "$subj" 2>&1 || true)
  case "$out" in
    *"Permissions Violation for Subscription"*) ;;
    *) echo "FAIL apigw 订阅 ${subj} 未被拒绝：${out}"; exit 1 ;;
  esac
done
echo "ok   apigw: 订阅权限变更广播与 dom.iam.> 被拒绝"
if apigw stream rm -f "$stream" >/dev/null 2>&1; then
  echo "FAIL apigw 用户竟然可以删除 stream"; exit 1
fi
echo "ok   apigw: 删除 stream 被拒绝"

# product 使用独立口令与最小授权（PRODUCT_PERMISSIONS）：正向只读 JetStream 账号信息与 DOMAIN、AUDIT 状态，不发布
# dom.product / audit.product（会进入 DOMAIN / AUDIT 并被消费）；伪造 iam 领域事件、发布他人审计与死信、发布自己的死信
# （product 没有 durable consumer）、查询 DLQ stream 都被拒绝，也不能订阅自己以外的领域事件
product() { nats --user product --password "$IOT_NATS_PRODUCT_PASSWORD" "$@"; }
product req '$JS.API.INFO' '' --raw | grep -q 'account_info_response'
product req '$JS.API.STREAM.INFO.DOMAIN' '' --raw | grep -q 'stream_info_response'
product req '$JS.API.STREAM.INFO.AUDIT' '' --raw | grep -q 'stream_info_response'
echo "ok   product: 以独立口令连接，可调用已授权的 JetStream API"
for subj in "dom.iam.permission.changed" "dom.device.smoke.${S}" "audit.iam.smoke.${S}" "dlq.product.smoke.${S}" \
  '$JS.API.STREAM.INFO.DLQ' "$subject"; do
  if product pub "$subj" "from-product" >/dev/null 2>&1; then
    echo "FAIL product 竟然可以发布 ${subj}"; exit 1
  fi
done
echo "ok   product: 伪造 iam 领域事件、发布他人审计与死信、查询 DLQ stream 被拒绝"
for subj in "dom.device.>" "dom.product.>" "dom.iam.app.changed"; do
  out=$(timeout 5 nats --user product --password "$IOT_NATS_PRODUCT_PASSWORD" sub "$subj" 2>&1 || true)
  case "$out" in
    *"Permissions Violation for Subscription"*) ;;
    *) echo "FAIL product 订阅 ${subj} 未被拒绝：${out}"; exit 1 ;;
  esac
done
echo "ok   product: 订阅 dom.device.>、dom.product.> 与应用变更广播被拒绝"
if product stream rm -f "$stream" >/dev/null 2>&1; then
  echo "FAIL product 用户竟然可以删除 stream"; exit 1
fi
echo "ok   product: 删除 stream 被拒绝"

# 数据面与控制面凭据分开。授权正例指定不匹配的目标流，收到 JetStream 的拒绝应答说明发布已通过 ACL，
# 消息不会落入真实业务流。实时广播使用随机的烟测租户。
connector() { nats --user connector --password "$IOT_NATS_CONNECTOR_PASSWORD" "$@"; }
processor() { nats --user processor --password "$IOT_NATS_PROCESSOR_PASSWORD" "$@"; }
writer() { nats --user data-writer --password "$IOT_NATS_DATA_WRITER_PASSWORD" "$@"; }
cmdsvc() { nats --user command --password "$IOT_NATS_COMMAND_PASSWORD" "$@"; }
scheduler() { nats --user scheduler --password "$IOT_NATS_SCHEDULER_PASSWORD" "$@"; }
push() { nats --user push --password "$IOT_NATS_PUSH_PASSWORD" "$@"; }
allows_stream() {
  out=$("$1" req "$2" smoke --raw --header "Nats-Expected-Stream:$stream" 2>&1 || true)
  case "$out" in
    *"expected stream does not match"*|*'"err_code":10060'*) ;;
    *) echo "FAIL $1 发布 $2 未到达预期流：$out"; exit 1 ;;
  esac
}
for principal in connector processor writer cmdsvc scheduler push; do
  "$principal" req '$JS.API.INFO' '' --raw | grep -q 'account_info_response'
done
allows_stream device iot.up.0.sim
allows_stream connector iot.up.7
allows_stream connector iot.trace.0
allows_stream processor iot.scriptretry.p0.sim
allows_stream processor iot.evt.7.prop.smoke
allows_stream replay iot.scriptretry.p1
allows_stream replay iot.up.0.sim
allows_stream writer task.data.smoke
allows_stream cmdsvc iot.evt.0.cmd.smoke
allows_stream scheduler timer.command.expire
allows_stream ota iot.evt.7.ota.smoke
allows_stream ota task.ota.verify
device pub "rt.smoke-${S}.task" smoke >/dev/null 2>&1
for principal in shared iam pki product device apigw connector processor cmdsvc scheduler push; do
  deny_publish "$principal" task.data.smoke
  deny_publish "$principal" '$JS.API.CONSUMER.MSG.NEXT.TASKS.data-task-dlq-replay'
done
deny_publish replay task.data.smoke
deny_publish writer '$JS.API.CONSUMER.MSG.NEXT.TASKS.data-task-dlq-replay'
for principal in shared iam pki product device apigw connector writer cmdsvc scheduler push; do
  deny_publish "$principal" iot.scriptretry.p0
done
deny_publish connector iot.up.0.sim
deny_publish connector audit.iam.smoke
deny_publish device iot.up.0
deny_publish device 'iot.evt.0.req.shadow.smoke'
deny_publish device '$JS.API.CONSUMER.CREATE.EVENTS_0.device-other'
deny_publish device '$JS.API.CONSUMER.INFO.EVENTS_0.command-status'
deny_publish processor iot.up.0
deny_publish writer iot.evt.0.prop.smoke
deny_publish cmdsvc iot.evt.0.reply.smoke
deny_publish ota iot.evt.0.job.smoke
deny_publish ota audit.iam.smoke
deny_publish ota '$KV.iot_leader.outbox.command'
deny_publish shared '$KV.iot_leader.outbox.ota'
deny_publish push rt.smoke.task
deny_publish shared '$JS.ACK.EVENTS_7.data-writer-cmdlog.1.1.1.1.1'
deny_publish shared '$KV.iot_leader.shard-15.scheduler'
deny_publish writer '$KV.iot_leader.task-cleanup.data'
for principal in shared connector processor writer replay cmdsvc scheduler push device ota; do
  topic="iot.down.smoke"
  if [ "$principal" = connector ]; then topic='rt.>'; fi
  case "$principal" in
    shared) user=asset; password=$IOT_NATS_SERVICE_PASSWORD ;;
    ota) user=ota; password=$IOT_NATS_OTA_PASSWORD ;;
    writer) user=data-writer; password=$IOT_NATS_DATA_WRITER_PASSWORD ;;
    replay) user=data-api; password=$IOT_NATS_DATA_API_PASSWORD ;;
    cmdsvc) user=command; password=$IOT_NATS_COMMAND_PASSWORD ;;
    connector) user=connector; password=$IOT_NATS_CONNECTOR_PASSWORD ;;
    processor) user=processor; password=$IOT_NATS_PROCESSOR_PASSWORD ;;
    scheduler) user=scheduler; password=$IOT_NATS_SCHEDULER_PASSWORD ;;
    device) user=device; password=$IOT_NATS_DEVICE_PASSWORD ;;
    push) user=push; password=$IOT_NATS_PUSH_PASSWORD ;;
  esac
  out=$(timeout 5 nats --user "$user" --password "$password" sub "$topic" 2>&1 || true)
  case "$out" in
    *"Permissions Violation for Subscription"*) ;;
    *) echo "FAIL $user 越权订阅 $topic 未被拒绝"; exit 1 ;;
  esac
done
echo "ok   真实与模拟上行、脚本重试、重放、下行、广播与选主授权边界"


# P3 精确来源代、验证槽、路由租户与消费组。正例仍带不匹配的流，避免产生业务消息。
eval_unit() { nats --user rule-eval --password "$IOT_NATS_RULE_EVAL_PASSWORD" "$@"; }
sink() { nats --user rule-sink-default --password "$IOT_NATS_RULE_SINK_DEFAULT_PASSWORD" "$@"; }
alarm() { nats --user alarm --password "$IOT_NATS_ALARM_PASSWORD" "$@"; }
notify() { nats --user notify-api --password "$IOT_NATS_NOTIFY_API_PASSWORD" "$@"; }
maintain() { nats --user ingest-plan-maintainer --password "$IOT_NATS_INGEST_PLAN_MAINTAINER_PASSWORD" "$@"; }
epoch=$(tr -d '-' </run/secrets/ingest_source_epoch)
tenant=$(printf %s "${IOT_P3_DELIVERY_TENANTS%%,*}" | tr -d '-')
for principal in eval_unit sink alarm notify maintain; do
  "$principal" req '$JS.API.INFO' '' --raw | grep -q 'account_info_response'
done
allows_stream processor ingest.receipt.0
allows_stream processor ingest.receipt.script
allows_stream processor "ingest.plan.$epoch.7.block.0.1.ingress.head"
allows_stream processor "ingest.plan.$epoch.7.block.0.1.decode.part.smoke.0"
allows_stream processor "ingest.control.$epoch.7.verify.0"
allows_stream maintain "ingest.control.$epoch.7.guard"
allows_stream eval_unit "sink.$tenant.smoke"
allows_stream eval_unit "sub.$tenant.smoke"
allows_stream eval_unit "rule.exec.$tenant"
allows_stream eval_unit "notify.$tenant.request"
allows_stream alarm "notify.$tenant.request"
allows_stream alarm task.alarm.export
allows_stream writer task.data.export
allows_stream notify dom.notify.delivery.changed
allows_stream scheduler timer.notify.orphan_check
allows_stream replay timer.data.cron
# 可信重放只查计划流的身份和水位，不读取首决或修改保留内容。
for part in 0 1 2 3 4 5 6 7; do
  replay req '$JS.API.STREAM.INFO.PROC_PLAN_'"${part}" '' --raw | grep -q 'stream_info_response'
done
deny_publish replay '$JS.API.STREAM.MSG.GET.PROC_PLAN_0'
for subj in dom.iam.security.sampled dom.device.security.sampled dom.pki.security.sampled \
  dom.device.device.updated dom.device.group.members_changed dom.alarm.instance.changed dom.notify.delivery.changed \
  task.data.export timer.rule.orphan_check timer.notify.orphan_check ingest.receipt.7 \
  "sink.$tenant.smoke" "sub.$tenant.smoke" "rule.exec.$tenant" "notify.$tenant.request"; do
  deny_publish replay "$subj"
  deny_publish shared "$subj"
done
deny_publish processor "ingest.control.$epoch.7.guard"
deny_publish processor "ingest.control.$epoch.7.verify.1"
deny_publish processor "ingest.plan.foreign.7.block.0.1.reply.head"
deny_publish writer "ingest.control.$epoch.7.guard"
deny_publish writer '$JS.API.STREAM.MSG.GET.PROC_PLAN_7'
deny_publish maintain '$JS.API.STREAM.MSG.GET.PROC_GUARD'
deny_publish maintain ingest.receipt.7
deny_publish eval_unit '$JS.API.STREAM.MSG.GET.SINK_default'
deny_publish eval_unit dom.iam.tenant.updated
deny_publish device dom.iam.tenant.updated
deny_publish eval_unit sink.unlisted.smoke
deny_publish eval_unit sub.unlisted.smoke
deny_publish sink '$JS.API.STREAM.MSG.GET.SUB'
deny_publish sink '$JS.API.STREAM.MSG.GET.SINK_other'
deny_publish sink "notify.$tenant.request"
deny_publish alarm '$JS.API.STREAM.MSG.GET.EVENTS_0'
deny_publish notify '$JS.API.STREAM.MSG.GET.SINK_default'
# 消费与转存死信都不读取原消息，自己消费的流也不能按序号读取正文。
deny_publish iam '$JS.API.STREAM.MSG.GET.AUDIT'
deny_publish apigw '$JS.API.STREAM.MSG.GET.DOMAIN'
deny_publish device '$JS.API.STREAM.MSG.GET.EVENTS_0'
deny_publish cmdsvc '$JS.API.STREAM.MSG.GET.EVENTS_0'
deny_publish processor '$JS.API.STREAM.MSG.GET.UPLINK_0'
deny_publish writer '$JS.API.STREAM.MSG.GET.EVENTS_0'
deny_publish sink '$JS.API.STREAM.MSG.GET.SINK_default'
echo "ok   P3 来源代、验证槽、重放、转发分组和订阅租户授权"

# 遥测日志。没有启用时不建流，只核对反例。正例须有流接收，才能确认发布已通过 ACL。
kv='$KV.iot_telemetry'
deny_publish connector iot.telstd.0
deny_publish connector "$kv.switch"
deny_publish connector '$JS.API.CONSUMER.CREATE.TELEMETRY_RAW_0.smoke'
deny_publish processor iot.telraw.0
deny_publish processor "$kv.roster"
deny_publish processor '$JS.API.STREAM.PURGE.TELEMETRY_RAW_0'
deny_publish writer iot.telstd.0
deny_publish writer "$kv.source.0"
deny_publish writer "$kv.position.rule-eval.0"
deny_publish writer iot.telretry.rule-eval.0
deny_publish writer '$JS.API.STREAM.PURGE.TELEMETRY_0'
deny_publish eval_unit iot.telretry.data-writer-latest.0
deny_publish eval_unit iot.telretry.rule-eval.0
deny_publish eval_unit "$kv.position.data-writer-latest.0"
deny_publish replay iot.telstd.0
deny_publish replay "$kv.switch"
deny_publish maintain iot.telstd.0
deny_publish maintain '$JS.API.STREAM.MSG.GET.TELEMETRY_0'
for principal in shared iam pki product device apigw cmdsvc scheduler push sink alarm notify; do
  deny_publish "$principal" iot.telraw.0
  deny_publish "$principal" iot.telstd.0
  deny_publish "$principal" '$JS.API.STREAM.MSG.GET.TELEMETRY_0'
done
if nats stream info KV_iot_telemetry --json >/dev/null 2>&1; then
  allows_stream connector iot.telraw.7
  allows_stream processor iot.telstd.7
  allows_stream processor "$kv.source.7"
  allows_stream writer "$kv.position.data-writer-tdengine.7"
  allows_stream writer iot.telretry.data-writer-latest.7
  allows_stream eval_unit "$kv.position.rule-eval.7"
  allows_stream replay iot.telretry.rule-eval.7
  for part in 0 7; do
    maintain req '$JS.API.STREAM.INFO.TELEMETRY_RAW_'"$part" '' --raw | grep -q 'stream_info_response'
    maintain req '$JS.API.STREAM.INFO.TELEMETRY_'"$part" '' --raw | grep -q 'stream_info_response'
  done
  echo "ok   遥测日志的写入、位置、重试与裁剪授权"
else
  echo "ok   遥测日志未启用，越权操作被拒绝"
fi

nats --user sys --password "$IOT_NATS_SYS_PASSWORD" server list >/dev/null
echo "ok   sys: 系统账号可查询服务端"
SH
}

# ---------------------------------------------------------------------------
# 5. TDengine：REST 可用，业务账号可登录
# ---------------------------------------------------------------------------
td_sql() {
  local user=$1 pass=$2 sql=$3
  curl -sf --max-time 10 -u "${user}:${pass}" --data-binary "$sql" "http://${host}:${IOT_TDENGINE_REST_PORT}/rest/sql"
}
check_tdengine() {
  local out
  out=$(td_sql root "$IOT_TDENGINE_ROOT_PASSWORD" 'SELECT SERVER_VERSION()') && echo "root: $out"
  grep -q '"code":0' <<<"$out" || return 1
  for u in iot_writer:"$IOT_TDENGINE_WRITER_PASSWORD" iot_reader:"$IOT_TDENGINE_READER_PASSWORD"; do
    out=$(td_sql "${u%%:*}" "${u#*:}" 'SELECT CURRENT_USER()') && echo "${u%%:*}: $out"
    grep -q '"code":0' <<<"$out" || return 1
  done
}

# ---------------------------------------------------------------------------
# 6. S3：8 个 bucket 齐全；业务身份可读写对象、不能建桶
# ---------------------------------------------------------------------------
check_s3() {
  "${compose[@]}" run --rm -T --volume "$work:/work" --workdir /work --entrypoint sh aws-cli -s <<'SH'
set -eu
names=$(aws s3api list-buckets --query 'Buckets[].Name' --output text)
for b in iot-firmware iot-files iot-exports iot-video iot-edge iot-archive iot-observability iot-audit-seal; do
  case " $(echo $names) " in
    *" $b "*) echo "ok   bucket ${b}" ;;
    *) echo "FAIL 缺少 bucket ${b}"; exit 1 ;;
  esac
done
admin_id=$AWS_ACCESS_KEY_ID
admin_secret=$AWS_SECRET_ACCESS_KEY
tenant=019ba570-0000-7000-8000-000000000001
key="smoke/$(date +%s)-$$.txt"
device=$tenant/device/exports/$key
file=$tenant/device/files/$key
alarm=$tenant/alarm/export/$key
aggregate=$tenant/data/aggregate-stage/$key
rollup=$tenant/data/rollup/$key
echo smoke >./smoke.txt
cleanup_s3() {
  export AWS_ACCESS_KEY_ID="$admin_id" AWS_SECRET_ACCESS_KEY="$admin_secret"
  for k in "$device" "$alarm" "$aggregate" "$rollup" "$tenant/iam/$key"; do
    aws s3api delete-object --bucket iot-exports --key "$k" >/dev/null
  done
  aws s3api delete-object --bucket iot-files --key "$file" >/dev/null
  aws s3api delete-object --bucket iot-edge --key "$key" >/dev/null
  aws s3api delete-object --bucket iot-archive --key "$tenant/iam/$key" >/dev/null
}
trap cleanup_s3 EXIT

# 对已存在的对象断言 AccessDenied，不能把 404、网络故障或错误签名误判成隔离生效。
deny_s3() {
  out=$(aws s3api "$@" 2>&1 || true)
  case "$out" in
    *AccessDenied*|*Forbidden*) ;;
    *) echo "FAIL $AWS_ACCESS_KEY_ID $1 未收到权限拒绝"; exit 1 ;;
  esac
}
read_object() {
  aws s3api get-object --bucket "$1" --key "$2" ./smoke.out >/dev/null
  grep -q smoke ./smoke.out
}
roundtrip() {
  aws s3api put-object --bucket "$1" --key "$2" --body ./smoke.txt >/dev/null
  read_object "$1" "$2"
}
# 授权只覆盖租户下的服务路径，不允许在桶根目录或其他服务目录列举。
check_list() {
  listed=$(aws s3api list-objects-v2 --bucket "$1" --prefix "$tenant/$2/" --max-keys 1 --no-paginate \
    --query 'Contents[0].Key' --output text)
  case "$listed" in
    "$tenant/$2/"*) ;;
    *) echo "FAIL $AWS_ACCESS_KEY_ID 未列出本服务对象"; exit 1 ;;
  esac
  deny_s3 list-objects-v2 --bucket "$1"
  deny_s3 list-objects-v2 --bucket "$1" --prefix "$tenant/$3/"
}
deny_stage() {
  deny_s3 get-object --bucket iot-exports --key "$aggregate" ./smoke.denied
  deny_s3 put-object --bucket iot-exports --key "$aggregate" --body ./smoke.txt
  deny_s3 list-objects-v2 --bucket iot-exports --prefix "$tenant/data/aggregate-stage/"
}
deny_device_files() {
  deny_s3 get-object --bucket iot-files --key "$file" ./smoke.denied
  deny_s3 put-object --bucket iot-files --key "$file" --body ./smoke.txt
  deny_s3 list-objects-v2 --bucket iot-files --prefix "$tenant/device/"
}

export AWS_ACCESS_KEY_ID="$IOT_S3_DEVICE_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$IOT_S3_DEVICE_SECRET_KEY"
roundtrip iot-files "$file"
check_list iot-files device alarm

export AWS_ACCESS_KEY_ID=iot-data-api AWS_SECRET_ACCESS_KEY="$IOT_S3_DATA_API_SECRET_KEY"
deny_device_files
roundtrip iot-exports "$aggregate"
roundtrip iot-exports "$rollup"
check_list iot-exports data device
export AWS_ACCESS_KEY_ID=iot-data-writer AWS_SECRET_ACCESS_KEY="$IOT_S3_DATA_WRITER_SECRET_KEY"
deny_device_files
read_object iot-exports "$rollup"
read_object iot-exports "$aggregate"
roundtrip iot-exports "$aggregate"
check_list iot-exports data alarm

export AWS_ACCESS_KEY_ID=iot-iam AWS_SECRET_ACCESS_KEY="$IOT_S3_IAM_SECRET_KEY"
for bucket in iot-exports iot-archive; do
  roundtrip "$bucket" "$tenant/iam/$key"
  check_list "$bucket" iam device
done
deny_stage
# 只写开发环境的冒烟内容。受保护版本按本地桶策略保留。
version=$(aws s3api put-object --bucket iot-audit-seal --key "$key" --body ./smoke.txt --query VersionId --output text)
[ -n "$version" ] && [ "$version" != None ] || { echo "FAIL 缺少封口版本"; exit 1; }
mode=$(aws s3api head-object --bucket iot-audit-seal --key "$key" --query ObjectLockMode --output text)
[ "$mode" = COMPLIANCE ] || { echo "FAIL 未设置合规锁"; exit 1; }
deny_s3 delete-object --bucket iot-audit-seal --key "$key" --version-id "$version"
deny_s3 put-object-retention --bucket iot-audit-seal --key "$key" --version-id "$version" \
  --retention Mode=COMPLIANCE,RetainUntilDate=2090-01-01T00:00:00Z
export AWS_ACCESS_KEY_ID="$IOT_S3_APP_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$IOT_S3_APP_SECRET_KEY"
deny_s3 get-object --bucket iot-archive --key "$tenant/iam/$key" ./smoke.denied
deny_s3 put-object --bucket iot-archive --key "$tenant/iam/$key" --body ./smoke.txt
deny_s3 delete-object --bucket iot-archive --key "$tenant/iam/$key"
deny_s3 list-objects-v2 --bucket iot-archive --prefix "$tenant/iam/"
deny_s3 get-object --bucket iot-audit-seal --key "$key" ./smoke.denied
roundtrip iot-edge "$key"
deny_device_files
deny_s3 create-bucket --bucket "iot-smoke-$$"
deny_stage
export AWS_ACCESS_KEY_ID="$IOT_S3_DEVICE_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$IOT_S3_DEVICE_SECRET_KEY"
roundtrip iot-exports "$device"
check_list iot-exports device alarm
deny_s3 get-object --bucket iot-edge --key "$key" ./smoke.denied
deny_s3 put-object --bucket iot-edge --key "$key" --body ./smoke.txt
deny_s3 list-objects-v2 --bucket iot-edge --prefix "$key"
deny_s3 put-object --bucket iot-files --key "$tenant/alarm/$key" --body ./smoke.txt
deny_stage
echo "ok   设备文件按身份和路径隔离"

export AWS_ACCESS_KEY_ID=iot-alarm AWS_SECRET_ACCESS_KEY="$IOT_S3_ALARM_SECRET_KEY"
deny_device_files
roundtrip iot-exports "$alarm"
check_list iot-exports alarm device
deny_stage
deny_s3 get-object --bucket iot-exports --key "$device" ./smoke.denied
aws s3api delete-object --bucket iot-exports --key "$alarm" >/dev/null
echo "ok   导出桶按服务前缀读写和列举，data-writer 可以清理全部 data 对象"
SH
}

# ---------------------------------------------------------------------------
# 7. ZLMediaKit：HTTP API 需要 secret
# ---------------------------------------------------------------------------
check_zlm() {
  local url="http://${host}:${IOT_ZLM_HTTP_PORT}/index/api/getServerConfig"
  curl -sf --max-time 10 "${url}?secret=${IOT_ZLM_SECRET}" | grep -Eq '"code" *: *0' || return 1
  echo "ok   正确 secret 返回 code 0"
  if curl -sf --max-time 10 "${url}?secret=wrong-secret" | grep -Eq '"code" *: *0'; then
    echo "FAIL 错误 secret 也能调用 API"
    return 1
  fi
  echo "ok   错误 secret 被拒绝"
}

# ---------------------------------------------------------------------------
# 8. Prometheus / Alertmanager / Grafana
# ---------------------------------------------------------------------------
check_prom_targets() {
  local down
  down=$(prom_value 'count(up == 0) or vector(0)')
  curl -sf --max-time 10 --get "http://${lo}:${IOT_PROMETHEUS_PORT}/api/v1/query" \
    --data-urlencode 'query=up' | grep -oE '"job":"[^"]*"|"value":\[[^]]*\]' | paste - - || true
  [[ $down == 0 ]] || return 1
  [[ $(prom_value 'sum(iot_leader_is_leader{service="ota",election="outbox.ota"})') == 1 ]] || return 1
  # DNS 未发现的目标不会产生 up=0。核对每组实例数，包括两台接入节点及三个脚本池。
  curl -sf --max-time 10 --get "http://${lo}:${IOT_PROMETHEUS_PORT}/api/v1/query" \
    --data-urlencode 'query=count by (job) (up == 1)' |
    jq -er '
      .data.result | map({key:.metric.job, value:(.value[1] | tonumber)}) | from_entries as $live
      | {connector:2, script:3, processor:1, scheduler:1, command:1, push:1, ota:1,
         "rule-eval":1, "rule-sink-default":1, alarm:1, "notify-api":1, "notify-egress":1, "iam-egress":1,
         "data-writer":1, "data-api":1, "tdengine-adapter":2, taoskeeper:1, "otel-tdengine-reader":1}
      | to_entries | map(select($live[.key] != .value) | "\(.key) 期望 \(.value)，实际 \($live[.key] // 0)")
      | if length == 0 then "ok   数据面抓取目标齐全" else error(join("，")) end'
}

check_prom_rules() {
  local rules
  rules=$(curl -sf --max-time 10 "http://${lo}:${IOT_PROMETHEUS_PORT}/api/v1/rules") || return 1
  local name
  for name in IotInfraTargetDown IotDeviceRevocationPublishLag IotPkiIssuerExpiring IotConnectorReaperBacklog \
    IotProcessorUplinkPaused IotDataEventsBufferLow IotDataReaderAdapterWrite IotDataSchemaDrift \
    IotCommandOverdue IotPushJWKSStale IotScriptSourceUnavailable IotSchedulerDispatchStalled \
    IotProcessorIngestProofFailure IotDataArchiveMismatch IotDataRollupLate IotRuleArchiveConflict \
    IotRuleSinkUnknown IotRuleSubscriptionGap IotAlarmSignalGap IotNotifyReceiptUnknown; do
    if [[ $rules != *"\"name\":\"$name\""* ]]; then echo "FAIL 缺少规则 $name"; return 1; fi
  done
}

alert_name="IotSmokeTest$(rand_hex 4)"

mail_arrived() {
  curl -sf --max-time 10 --get "http://${lo}:${IOT_MAILPIT_UI_PORT}/api/v1/search" \
    --data-urlencode "query=${alert_name}" | grep -qE '"messages_count": *[1-9]'
}

check_alert_mail() {
  curl -sf --max-time 10 -X POST -H 'Content-Type: application/json' \
    "http://${lo}:${IOT_ALERTMANAGER_PORT}/api/v2/alerts" \
    -d "[{\"labels\":{\"alertname\":\"${alert_name}\",\"severity\":\"warning\",\"service\":\"smoke\"},\"annotations\":{\"summary\":\"冒烟测试告警\"}}]"
  echo "已向 Alertmanager 发送告警 ${alert_name}"
  eventually mail_arrived
}

check_grafana_datasources() {
  local uid out fails=0
  # Alertmanager 数据源不支持 health 接口，改为经 Grafana 数据源代理查询其状态
  out=$(curl -s --max-time 20 -u "${IOT_GRAFANA_ADMIN_USER}:${IOT_GRAFANA_ADMIN_PASSWORD}" \
    "http://${host}:${IOT_GRAFANA_PORT}/api/datasources/proxy/uid/alertmanager/api/v2/status")
  if grep -q '"cluster"' <<<"$out"; then
    echo "ok   alertmanager: 数据源代理可访问 /api/v2/status"
  else
    echo "FAIL alertmanager: ${out}"
    fails=$((fails + 1))
  fi
  for uid in prometheus loki tempo; do
    out=$(curl -s --max-time 20 -u "${IOT_GRAFANA_ADMIN_USER}:${IOT_GRAFANA_ADMIN_PASSWORD}" \
      "http://${host}:${IOT_GRAFANA_PORT}/api/datasources/uid/${uid}/health")
    if grep -q '"status":"OK"' <<<"$out"; then
      echo "ok   ${uid}: ${out}"
    else
      echo "FAIL ${uid}: ${out}"
      fails=$((fails + 1))
    fi
  done
  ((fails == 0))
}

check_grafana_dashboard() {
  local uid
  for uid in iot-{infra,device,pki,connector,processor,scheduler,script,data,command,push,rule,alarm,notify,p3,load-test}; do
    curl -sf --max-time 10 -u "${IOT_GRAFANA_ADMIN_USER}:${IOT_GRAFANA_ADMIN_PASSWORD}" \
      "http://${host}:${IOT_GRAFANA_PORT}/api/dashboards/uid/$uid" | grep -F "\"uid\":\"$uid\"" >/dev/null || return 1
  done
}

# ---------------------------------------------------------------------------
# 9. 追踪与日志链路：telemetrygen → Collector → Tempo / Loki；Tempo → Prometheus（span-metrics）
# ---------------------------------------------------------------------------
svc="iot-smoke-$(rand_hex 4)"
trace_id=$(rand_hex 16)

send_telemetry() {
  "${compose[@]}" run --rm -T telemetrygen traces --otlp-endpoint otel-collector:4317 --otlp-insecure \
    --traces 3 --child-spans 2 --service "$svc" --status-code Error
  "${compose[@]}" run --rm -T telemetrygen logs --otlp-endpoint otel-collector:4317 --otlp-insecure \
    --logs 3 --service "$svc" --trace-id "$trace_id" --body "smoke log ${svc}" --severity-text Error --severity-number 17
}

tempo_has_trace() {
  curl -sf --max-time 10 --get "http://${lo}:${IOT_TEMPO_PORT}/api/search" \
    --data-urlencode "q={resource.service.name=\"${svc}\"}" --data-urlencode "limit=5" | grep -q '"traceID"'
}

loki_has() {
  local query=$1 needle=$2
  curl -sf --max-time 10 --get "http://${lo}:${IOT_LOKI_PORT}/loki/api/v1/query_range" \
    --data-urlencode "query=${query}" --data-urlencode "since=15m" --data-urlencode "limit=20" | grep -q "$needle"
}

spanmetrics_present() {
  local v
  v=$(prom_value "sum(traces_spanmetrics_calls_total{service=\"${svc}\"})")
  [[ -n $v && $v != 0 ]]
}

# 向 nats 容器的 stdout 写一条 slog 格式的日志，验证 filelog 采集、JSON 解析与 trace_id 提取
filelog_svc="${svc}-filelog"
filelog_trace=$(rand_hex 16)
emit_container_log() {
  local line
  line=$(printf '{"time":"%s","level":"WARN","msg":"冒烟测试日志","service":"%s","trace_id":"%s","span_id":"%s"}' \
    "$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)" "$filelog_svc" "$filelog_trace" "$(rand_hex 8)")
  "${compose[@]}" exec -T nats sh -c "echo '${line}' >/proc/1/fd/1"
}

# ---------------------------------------------------------------------------
echo ">> 容器"
check "全部服务 healthy，初始化容器成功退出" check_containers
check "无认证端口只绑定 127.0.0.1" check_loopback_ports
echo ">> PostgreSQL"
check "14 个库可用 migrator / app 账号连接" check_pg_accounts
check "服务账号按 PG-42 设置超时" check_pg_timeouts
check "P3 转发组、数据写入账号与控制面列权限隔离" check_pg_p3_roles
check "app 非 owner，RLS 隔离生效（ENABLE + FORCE，fail closed）" check_pg_rls
echo ">> Valkey"
check "ACL 用户按 key 前缀授权" check_valkey_acl
echo ">> NATS"
check "JetStream 可用、账号与授权正确" check_nats
echo ">> TDengine"
check "REST 可用，iot_writer / iot_reader 可登录" check_tdengine
echo ">> S3（SeaweedFS）"
check "8 个 bucket 齐全，业务身份权限正确" check_s3
echo ">> ZLMediaKit"
check "HTTP API secret 生效" check_zlm
echo ">> 可观测性"
check "Prometheus 全部抓取目标 up" eventually check_prom_targets
check "Prometheus 已加载基础、设备、数据面和规则通知告警" check_prom_rules
check "Grafana 数据源 health 正常" eventually check_grafana_datasources
check "Grafana 基础设施、设备与数据面看板已加载" check_grafana_dashboard
check "telemetrygen 发送追踪与日志" send_telemetry
check "Tempo 可查到 telemetrygen 的追踪" eventually tempo_has_trace
check "Loki 可按 trace_id 查到 telemetrygen 的日志" eventually loki_has "{service_name=\"${svc}\"} | trace_id=\"${trace_id}\"" "smoke log ${svc}"
check "容器日志经 filelog 采集并解析 slog JSON" emit_container_log
check "Loki 可按 trace_id 查到容器日志" eventually loki_has "{service_name=\"${filelog_svc}\"} | trace_id=\"${filelog_trace}\"" "冒烟测试日志"
check "Tempo span-metrics 写入 Prometheus" eventually spanmetrics_present
check "Alertmanager 告警邮件送达 Mailpit" check_alert_mail

echo
if ((failed > 0)); then
  printf '\033[31m冒烟验证失败：%d 项通过，%d 项失败\033[0m\n' "$passed" "$failed"
  printf '  - %s\n' "${failures[@]}"
  exit 1
fi
printf '\033[32m冒烟验证通过：共 %d 项\033[0m\n' "$passed"
