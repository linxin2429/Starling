#!/usr/bin/env bash
# 本地开发环境的 PostgreSQL 初始化：为每个服务建库与四类账号（database-postgresql.md PG-01、PG-03）。
#
# - 由 postgres 官方镜像在数据目录为空时自动执行（/docker-entrypoint-initdb.d）；脚本幂等，也可手工重复执行：
#     docker compose exec postgres /docker-entrypoint-initdb.d/10-iot-databases.sh
# - 生产环境由 iotctl 初始化库、角色与默认权限（PG-04），本脚本只用于本地开发与演示。
# - 口令只来自环境变量（.env），本文件不含任何口令；同类账号在本地共用一个口令，生产每个账号独立口令。
#
# 每个服务 <svc> 的账号：
#   <svc>_migrator  库与全部对象的 owner，NOBYPASSRLS，只用于 migrate 子命令
#   <svc>_app       非 owner，NOBYPASSRLS，经默认权限获得业务表 DML —— 非 owner 才会受 RLS 约束
#   <svc>_platform  BYPASSRLS，跨租户平台任务；表级 DML 由迁移脚本按表显式授予
#   <svc>_ro        非 owner，NOBYPASSRLS，只读（排障、报表），同样受 RLS 约束
# 每个账号按 PG-42 用 ALTER ROLE … SET 设置 statement_timeout / lock_timeout / idle_in_transaction_session_timeout，
# 使本地与生产的超时行为一致。
set -Eeuo pipefail

: "${IOT_PG_MIGRATOR_PASSWORD:?缺少 IOT_PG_MIGRATOR_PASSWORD}"
: "${IOT_PG_APP_PASSWORD:?缺少 IOT_PG_APP_PASSWORD}"
: "${IOT_PG_PLATFORM_PASSWORD:?缺少 IOT_PG_PLATFORM_PASSWORD}"
: "${IOT_PG_RO_PASSWORD:?缺少 IOT_PG_RO_PASSWORD}"
: "${IOT_PG_MONITOR_PASSWORD:?缺少 IOT_PG_MONITOR_PASSWORD}"

# 拥有 PostgreSQL 库的 14 个服务（设计文档 §2「自有存储」列）
readonly SERVICES=(iam product device pki command scheduler rule alarm notify ota data asset edge video)

# psql 统一参数：出错即停、不读 ~/.psqlrc、静默输出
psql_base=(psql -v ON_ERROR_STOP=1 --no-psqlrc --quiet --username "${POSTGRES_USER:-postgres}")

# ensure_role 创建或更新登录角色（已存在时同步属性与口令），口令经 psql 变量以字面量方式传入，避免注入。
ensure_role() {
  local role=$1 attrs=$2 password=$3
  IOT_INIT_ROLE_PASSWORD="$password" "${psql_base[@]}" --dbname postgres -v role="$role" -v attrs="$attrs" <<'SQL'
\getenv pass IOT_INIT_ROLE_PASSWORD
SELECT format('CREATE ROLE %I LOGIN %s PASSWORD %L', :'role', :'attrs', :'pass')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'role') \gexec
SELECT format('ALTER ROLE %I LOGIN %s PASSWORD %L', :'role', :'attrs', :'pass') \gexec
SQL
}

# set_role_timeouts 按 database-postgresql.md PG-42 设置账号级超时默认值（事务池模式下不能用会话级 SET）。
set_role_timeouts() {
  local role=$1 statement=$2 lock=$3 idle=$4
  "${psql_base[@]}" --dbname postgres -v role="$role" -v st="$statement" -v lt="$lock" -v it="$idle" <<'SQL'
SELECT format('ALTER ROLE %I SET statement_timeout = %L', :'role', :'st') \gexec
SELECT format('ALTER ROLE %I SET lock_timeout = %L', :'role', :'lt') \gexec
SELECT format('ALTER ROLE %I SET idle_in_transaction_session_timeout = %L', :'role', :'it') \gexec
SQL
}

# 监控账号：postgres-exporter 使用，只具备 pg_monitor 预定义角色
ensure_role iot_monitor "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS" "$IOT_PG_MONITOR_PASSWORD"
"${psql_base[@]}" --dbname postgres <<'SQL'
GRANT pg_monitor TO iot_monitor;
SQL

for svc in "${SERVICES[@]}"; do
  db="iot_${svc}"
  ensure_role "${svc}_migrator" "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS" "$IOT_PG_MIGRATOR_PASSWORD"
  ensure_role "${svc}_app" "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS" "$IOT_PG_APP_PASSWORD"
  ensure_role "${svc}_platform" "NOSUPERUSER NOCREATEDB NOCREATEROLE BYPASSRLS" "$IOT_PG_PLATFORM_PASSWORD"
  ensure_role "${svc}_ro" "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS" "$IOT_PG_RO_PASSWORD"

  # 账号级超时（PG-42 建议值）：statement_timeout / lock_timeout / idle_in_transaction_session_timeout
  set_role_timeouts "${svc}_app" 5s 2s 30s
  set_role_timeouts "${svc}_ro" 30s 2s 30s
  set_role_timeouts "${svc}_platform" 60s 5s 60s
  set_role_timeouts "${svc}_migrator" 15min 5s 60s

  # 建库（CREATE DATABASE 不能在事务或 DO 块中执行，用 \gexec 实现幂等）
  "${psql_base[@]}" --dbname postgres -v db="$db" -v svc="$svc" <<'SQL'
SELECT format('CREATE DATABASE %I OWNER %I TEMPLATE template0 ENCODING %L', :'db', :'svc' || '_migrator', 'UTF8')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'db') \gexec
SELECT format('ALTER DATABASE %I OWNER TO %I', :'db', :'svc' || '_migrator') \gexec
SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'db') \gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO %I, %I, %I, iot_monitor', :'db',
              :'svc' || '_app', :'svc' || '_platform', :'svc' || '_ro') \gexec
SQL

  # 库内权限：public schema 只允许 migrator 建对象；业务账号经默认权限获得表权限
  "${psql_base[@]}" --dbname "$db" -v svc="$svc" <<'SQL'
SELECT format('ALTER SCHEMA public OWNER TO %I', :'svc' || '_migrator') \gexec
REVOKE ALL ON SCHEMA public FROM PUBLIC;
SELECT format('GRANT USAGE ON SCHEMA public TO %I, %I, %I',
              :'svc' || '_app', :'svc' || '_platform', :'svc' || '_ro') \gexec
-- 迁移账号创建的表：app 获得 DML，ro 获得只读；platform 的表级 DML 由迁移脚本按表显式授予（PG-28）
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO %I',
              :'svc' || '_migrator', :'svc' || '_app') \gexec
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO %I',
              :'svc' || '_migrator', :'svc' || '_app') \gexec
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public GRANT SELECT ON TABLES TO %I',
              :'svc' || '_migrator', :'svc' || '_ro') \gexec
-- 函数默认对 PUBLIC 开放 EXECUTE，按 schema 的撤销不能覆盖全局默认权限。
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC',
              :'svc' || '_migrator') \gexec
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC',
              :'svc' || '_migrator') \gexec
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public GRANT EXECUTE ON FUNCTIONS TO %I, %I',
              :'svc' || '_migrator', :'svc' || '_app', :'svc' || '_platform') \gexec
-- 慢查询排障（需要 shared_preload_libraries 预加载）
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
SQL

  echo "iot-init: 已初始化数据库 ${db} 及账号 ${svc}_{migrator,app,platform,ro}"
done
