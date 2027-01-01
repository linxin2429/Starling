package purge

import (
	"fmt"
	"strings"

	"github.com/linxin2429/Starling/pkg/db"
)

// ParticipantSchema 返回服务 Go 迁移使用的任务表模板。只有应用账号可推进任务（PG-21）。
func ParticipantSchema(app, platform, deleter string) (string, error) {
	if err := validatePurgeRoles(app, platform, deleter); err != nil {
		return "", err
	}
	return jobDDL + "REVOKE ALL ON purge_job FROM PUBLIC, " + platform + ", " + deleter + ";\n" +
		"GRANT SELECT, INSERT, UPDATE, DELETE ON purge_job TO " + app + ";\n", nil
}

func validatePurgeRoles(app, platform, deleter string) error {
	for _, role := range []string{app, platform, deleter} {
		if role == "public" || strings.HasPrefix(role, "pg_") || role == "current_user" ||
			role == "current_role" || role == "session_user" || role == "user" || role == "postgres" {
			return fmt.Errorf("purge: 禁止向内置或特殊角色 %q 授权", role)
		}
		if err := db.ValidateIdentifier(role); err != nil {
			return err
		}
	}
	if app == platform || platform == deleter || deleter == app {
		return fmt.Errorf("purge: 清理、应用与平台角色必须独立")
	}
	return nil
}

const jobDDL = `CREATE TABLE purge_job (
    id uuid NOT NULL,
    orchestrator text NOT NULL,
    scope text NOT NULL,
    tenant_id uuid NOT NULL,
    product_id uuid,
    product_key text NOT NULL DEFAULT '',
    device_ids uuid[] NOT NULL DEFAULT '{}',
    round integer NOT NULL,
    pass integer NOT NULL DEFAULT 1,
    state text NOT NULL,
    step text NOT NULL,
    cursor jsonb NOT NULL DEFAULT '{}',
    progress jsonb NOT NULL DEFAULT '{}',
    blocked_reason text NOT NULL DEFAULT '',
    attempts integer NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL,
    reported_at timestamptz,
    cleared_at timestamptz,
    completed_at timestamptz,
    revision bigint NOT NULL DEFAULT 1,
    CONSTRAINT pk_purge_job PRIMARY KEY (id),
    CONSTRAINT ck_purge_job_scope CHECK (
        (scope='device_batch' AND orchestrator='device' AND cardinality(device_ids) BETWEEN 1 AND 500)
        OR (scope='product' AND orchestrator='product' AND cardinality(device_ids)=0)
        OR (scope='tenant' AND orchestrator='iam' AND cardinality(device_ids)=0)),
    CONSTRAINT ck_purge_job_product CHECK (
        (scope='product')=(product_id IS NOT NULL) AND (scope='product')=(product_key<>'')),
    CONSTRAINT ck_purge_job_state CHECK (state IN ('running','verifying','cleared','done')
        AND (state='done')=(completed_at IS NOT NULL)
        AND (state IN ('cleared','done'))=(cleared_at IS NOT NULL)),
    CONSTRAINT ck_purge_job_bounds CHECK (round>=1 AND pass>=1 AND attempts>=0 AND revision>=1
        AND length(step) BETWEEN 1 AND 64 AND length(blocked_reason)<=63
        AND jsonb_typeof(progress)='object' AND octet_length(progress::text)<=65536
        AND octet_length(cursor::text)<=8192)
);
CREATE INDEX idx_purge_job_open_next_attempt_at ON purge_job (next_attempt_at) WHERE state<>'done';
CREATE INDEX idx_purge_job_open_tenant_id ON purge_job (tenant_id) WHERE state<>'done';
CREATE INDEX idx_purge_job_done_completed_at ON purge_job (completed_at) WHERE state='done';
CREATE UNIQUE INDEX uk_purge_job_open_tenant ON purge_job (tenant_id) WHERE scope='tenant' AND state<>'done';
CREATE INDEX idx_purge_job_tenant_scope ON purge_job (tenant_id,scope);
COMMENT ON TABLE purge_job IS '清理参与方任务，按修订号推进';
COMMENT ON COLUMN purge_job.id IS '编排方的清理编号';
COMMENT ON COLUMN purge_job.orchestrator IS '负责核实与接收回执的服务';
COMMENT ON COLUMN purge_job.scope IS '设备批次、产品或租户';
COMMENT ON COLUMN purge_job.tenant_id IS '目标租户';
COMMENT ON COLUMN purge_job.product_id IS '产品级清理的产品 ID';
COMMENT ON COLUMN purge_job.product_key IS '产品级清理的产品标识';
COMMENT ON COLUMN purge_job.device_ids IS '设备批次内的设备 ID';
COMMENT ON COLUMN purge_job.round IS '编排方核实的轮次';
COMMENT ON COLUMN purge_job.pass IS '本轮遍历清单的次数';
COMMENT ON COLUMN purge_job.state IS '任务执行与确认状态';
COMMENT ON COLUMN purge_job.step IS '当前步骤';
COMMENT ON COLUMN purge_job.cursor IS '当前步骤下一批的排他下界';
COMMENT ON COLUMN purge_job.progress IS '本轮计数、许可、冻结证明及跨轮标记';
COMMENT ON COLUMN purge_job.blocked_reason IS '未能继续的原因码';
COMMENT ON COLUMN purge_job.attempts IS '当前步骤连续失败次数';
COMMENT ON COLUMN purge_job.next_attempt_at IS '下次允许执行的时间';
COMMENT ON COLUMN purge_job.reported_at IS '最近一次确认回执的时间';
COMMENT ON COLUMN purge_job.cleared_at IS '最近一次确认无剩余的时间';
COMMENT ON COLUMN purge_job.completed_at IS '编排方已确认完成的时间';
COMMENT ON COLUMN purge_job.revision IS '每次写入递增的修订号';
`
