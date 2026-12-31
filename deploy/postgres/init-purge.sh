#!/usr/bin/env bash
# 新旧本地环境共用此作业。数据库已经由 initdb 创建，清单中的表授权留给迁移。
set -euo pipefail
export PGHOST=postgres PGCONNECT_TIMEOUT=5
PGPASSWORD=$(</run/secrets/pg_superuser_password)
purge=$(</run/secrets/pg_purge_password)
: "${PGPASSWORD:?缺少管理口令}" "${purge:?缺少清理口令}"
export PGPASSWORD
admin=(psql -Xq -v ON_ERROR_STOP=1 -U postgres)
services=(iam product device pki command scheduler rule alarm notify ota data)

# 只在创建时设置口令。拒绝绕过租户隔离、具有额外身份或能被其他用户取得的角色。
"${admin[@]}" -d postgres -v services="${services[*]}" <<'SQL'
BEGIN;
SET LOCAL statement_timeout = '1min';
SET LOCAL lock_timeout = '5s';
-- 口令不出现在语句文本或命令行，临时表随事务结束自动清除。
CREATE TEMP TABLE purge_credential (value text) ON COMMIT DROP;
\copy purge_credential FROM '/run/secrets/pg_purge_password'
SELECT set_config('iot.services', :'services', true) AS services \gset
DO $init$
DECLARE
  svc text;
  name text;
  r record;
  pw text;
BEGIN
  SELECT value INTO STRICT pw FROM purge_credential;
  FOREACH svc IN ARRAY string_to_array(current_setting('iot.services'), ' ') LOOP
    name := svc || '_purge';
    SELECT oid, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls, rolinherit
      INTO r FROM pg_roles WHERE rolname = name;
    IF NOT FOUND THEN
      BEGIN
        EXECUTE format('CREATE ROLE %I LOGIN NOINHERIT NOBYPASSRLS PASSWORD %L', name, pw);
      EXCEPTION WHEN OTHERS THEN
        RAISE EXCEPTION '无法创建清理角色 %', name USING ERRCODE = SQLSTATE;
      END;
    ELSIF NOT r.rolcanlogin OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication
       OR r.rolbypassrls OR r.rolinherit OR EXISTS (SELECT 1 FROM pg_auth_members WHERE r.oid IN (member, roleid)) THEN
      RAISE EXCEPTION '清理角色 % 的属性或成员关系不符合 PG-03', name;
    END IF;
    EXECUTE format('ALTER ROLE %I SET statement_timeout = %L', name, '10min');
    EXECUTE format('ALTER ROLE %I SET lock_timeout = %L', name, '5s');
    EXECUTE format('ALTER ROLE %I SET idle_in_transaction_session_timeout = %L', name, '60s');
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', 'iot_' || svc, name);
  END LOOP;
END $init$;
COMMIT;
SQL

for svc in "${services[@]}"; do
  "${admin[@]}" -d "iot_$svc" -c "GRANT USAGE ON SCHEMA public TO ${svc}_purge"
  # 存量卷必须配套原口令，丢失后不能用新口令覆盖角色。
  PGPASSWORD="$purge" psql -Xq -v ON_ERROR_STOP=1 -U "${svc}_purge" -d "iot_$svc" -c 'SELECT 1' >/dev/null
done
