package lro

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/pressly/goose/v3"

	"github.com/linxin2429/Starling/pkg/db"
)

// Roles 是任务表迁移中引用的部署角色名（PG-03）。
type Roles struct {
	// Platform 为平台任务账号（如 device_platform）：获得平台策略，表上只有 SELECT，供 Cleaner 跨租户只读列出。
	Platform string
}

// schemaTemplate 是任务表的 DDL；{t} 替换为表名（PG-19：每张表、每列都有注释）。
// 种类的取值（与 validKind 相同的正则）、状态与收尾目标、终态与结束时间的一致性在库内以 CHECK 兜底；params、checkpoint、result 的大小上限由 Store
// 在写入前按输入的字节数校验（jsonb 输出文本的长度与输入不同，不在库内重复判定）。
const schemaTemplate = `CREATE TABLE {t} (
    id               uuid        NOT NULL,
    tenant_id        uuid        NOT NULL,
    kind             text        NOT NULL,
    state            text        NOT NULL,
    pending_state    text,
    progress_percent smallint    NOT NULL DEFAULT 0,
    step             bigint      NOT NULL DEFAULT 0,
    attempt          integer     NOT NULL DEFAULT 0,
    cancel_requested boolean     NOT NULL DEFAULT false,
    params           jsonb       NOT NULL DEFAULT '{}',
    checkpoint       jsonb       NOT NULL DEFAULT '{}',
    result           jsonb       NOT NULL DEFAULT '{}',
    error            jsonb,
    start_time       timestamptz,
    end_time         timestamptz,
    progress_time    timestamptz NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    created_by       text        NOT NULL,
    updated_by       text        NOT NULL,
    CONSTRAINT pk_{t} PRIMARY KEY (id),
    CONSTRAINT ck_{t}_kind CHECK (kind ~ '^[a-z][a-z0-9_]{0,31}$'),
    CONSTRAINT ck_{t}_state CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'canceled')),
    CONSTRAINT ck_{t}_pending_state CHECK (pending_state IS NULL
        OR (state = 'running' AND pending_state IN ('succeeded', 'failed', 'canceled'))),
    CONSTRAINT ck_{t}_end_time CHECK ((state IN ('succeeded', 'failed', 'canceled')) = (end_time IS NOT NULL)),
    CONSTRAINT ck_{t}_progress_percent CHECK (progress_percent BETWEEN 0 AND 100),
    CONSTRAINT ck_{t}_step CHECK (step >= 0),
    CONSTRAINT ck_{t}_params CHECK (jsonb_typeof(params) = 'object')
);
CREATE INDEX idx_{t}_tenant_id_kind_created_at ON {t} (tenant_id, kind, created_at);
CREATE INDEX idx_{t}_tenant_id_created_by_created_at ON {t} (tenant_id, created_by, created_at);
CREATE INDEX idx_{t}_state_progress_time ON {t} (state, progress_time) WHERE state IN ('queued', 'running');
CREATE INDEX idx_{t}_end_time ON {t} (end_time) WHERE state IN ('succeeded', 'failed', 'canceled');
COMMENT ON TABLE {t} IS '服务内长任务（pkg/lro，ADR-0036）：一步一事务，检查点与下一步消息经 outbox 同事务提交；终态保留期满后由平台清理任务删除';
COMMENT ON COLUMN {t}.id IS '任务 ID（UUIDv7）';
COMMENT ON COLUMN {t}.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN {t}.kind IS '任务种类（如 import、export），与步骤消息 subject task.<svc>.<kind> 的最后一段相同';
COMMENT ON COLUMN {t}.state IS '状态：queued（排队）、running（运行中，含收尾）、succeeded、failed、canceled（后三者为终态）';
COMMENT ON COLUMN {t}.pending_state IS '收尾中的目标终态（succeeded / failed / canceled）：只在 running 且已排入收尾步骤时非空，收尾完成后任务进入该状态';
COMMENT ON COLUMN {t}.progress_percent IS '进度百分比（0～100），由步骤推进时写入';
COMMENT ON COLUMN {t}.step IS '下一步的序号（从 0 起）：只有与步骤消息中的序号一致才执行，重投与重复投递因此不会重复执行同一步';
COMMENT ON COLUMN {t}.attempt IS '最近一次处理本任务步骤消息时的投递次数（从 1 起），用于排查重投';
COMMENT ON COLUMN {t}.cancel_requested IS '是否已请求取消：运行中的任务由执行者在下一步的事务内看到后进入收尾或直接取消';
COMMENT ON COLUMN {t}.params IS '任务参数与创建者快照（JSON 对象，≤ 8 KiB），创建后不变';
COMMENT ON COLUMN {t}.checkpoint IS '步骤之间的进度（如分片上传的 upload_id、分片号与 ETag、键集游标，≤ 256 KiB），与下一步消息同事务写入';
COMMENT ON COLUMN {t}.result IS '每步累计的结果（计数与对象键，≤ 64 KiB），任何终态都有；不存预签名 URL';
COMMENT ON COLUMN {t}.error IS '失败、取消或收尾目标的原因（google.rpc.Status 的 protojson）；没有时为空';
COMMENT ON COLUMN {t}.start_time IS '首步开始执行的时间；排队中为空';
COMMENT ON COLUMN {t}.end_time IS '进入终态的时间；未结束时为空，保留期从它起算';
COMMENT ON COLUMN {t}.progress_time IS '最近一次推进的时间（创建时取创建时间）：超过 stuck_after 未推进的排队中或运行中任务由清理任务置为失败';
COMMENT ON COLUMN {t}.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN {t}.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN {t}.created_by IS '创建者主体（决定任务的可见性与审计操作者）';
COMMENT ON COLUMN {t}.updated_by IS '最后更新主体（执行者与清理任务为 system:<服务名>）';
`

// SchemaUp 返回创建任务表 table 的 DDL：表、CHECK 约束、索引（两个租户内列表索引与两个清理用部分索引
// (state, progress_time) WHERE 未结束、(end_time) WHERE 已结束）、注释；ENABLE + FORCE ROW LEVEL SECURITY 与
// 租户策略；只对平台账号、且只在 app.bypass_rls = on（db.AsPlatform）时放行的平台策略。平台账号在本表上只有
// SELECT（先收回默认权限可能授予的其他权限）：清理任务只以它跨租户只读列出，删除与置失败在应用账号的租户事务中执行。
func SchemaUp(table string, r Roles) (string, error) {
	if err := validateTable(table); err != nil {
		return "", err
	}
	if r.Platform == "" {
		return "", errors.New("lro: 迁移需要平台账号名")
	}
	if err := db.ValidateIdentifier(r.Platform); err != nil {
		return "", fmt.Errorf("lro: 平台账号名: %w", err)
	}
	rls, err := db.EnableRLS(table, db.RLSOptions{PlatformRole: r.Platform})
	if err != nil {
		return "", fmt.Errorf("lro: %w", err)
	}
	return strings.ReplaceAll(schemaTemplate, "{t}", table) + rls +
		"REVOKE ALL ON " + table + " FROM " + r.Platform + ";\n" +
		"GRANT SELECT ON " + table + " TO " + r.Platform + ";\n", nil
}

// SchemaDown 返回删除任务表的 DDL（策略与索引随表删除；仅限本地与测试环境，PG-50）。
func SchemaDown(table string) (string, error) {
	if err := validateTable(table); err != nil {
		return "", err
	}
	return "DROP TABLE IF EXISTS " + table + ";\n", nil
}

// Migration 返回以 version 为版本号的 goose Go 迁移（Up 为 SchemaUp，Down 为 SchemaDown），由服务登记到自己的
// 迁移版本段（如 db.WithGoMigrations）。
func Migration(version int64, table string, r Roles) (*goose.Migration, error) {
	if version <= 0 {
		return nil, fmt.Errorf("lro: 迁移版本号 %d 必须为正数", version)
	}
	up, err := SchemaUp(table, r)
	if err != nil {
		return nil, err
	}
	down, err := SchemaDown(table)
	if err != nil {
		return nil, err
	}
	return goose.NewGoMigration(version, exec(table, up), exec(table, down)), nil
}

func exec(table, stmt string) *goose.GoFunc {
	return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("lro: 迁移 %s: %w", table, err)
		}
		return nil
	}}
}

// longestSuffix 是由表名派生的最长对象名后缀（索引 idx_<表>_tenant_id_created_by_created_at）。
const longestSuffix = "_tenant_id_created_by_created_at"

// validateTable 校验表名：不带 schema 的标识符，且派生的约束、索引与策略名都不超过 63 字节（PG-08）。
func validateTable(table string) error {
	if err := db.ValidateIdentifier(table); err != nil {
		return fmt.Errorf("lro: 任务表名: %w", err)
	}
	if err := db.ValidateIdentifier("idx_" + table + longestSuffix); err != nil {
		return fmt.Errorf("lro: 任务表名 %q 过长，派生的索引名超过 63 字节: %w", table, err)
	}
	return nil
}
