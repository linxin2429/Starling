package dekstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/pressly/goose/v3"

	"github.com/linxin2429/Starling/pkg/db"
)

// Roles 是迁移中引用的部署角色名（PG-03）。
type Roles struct {
	// Platform 为平台任务账号（如 product_platform）：获得平台策略与 ListStale 所需的 SELECT。
	Platform string
}

// createTable 是 tenant_data_key 的表、索引与注释（与 iam 的同名表结构相同；PG-19 每张表、每列都有注释）。
const createTable = `CREATE TABLE tenant_data_key (
    id          uuid        NOT NULL,
    tenant_id   uuid        NOT NULL,
    version     integer     NOT NULL,
    wrapped     bytea       NOT NULL,
    kek_version integer     NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    created_by  text        NOT NULL,
    updated_by  text        NOT NULL,
    CONSTRAINT pk_tenant_data_key PRIMARY KEY (id),
    CONSTRAINT ck_tenant_data_key_version CHECK (version >= 1),
    CONSTRAINT ck_tenant_data_key_kek_version CHECK (kek_version >= 1)
);
CREATE UNIQUE INDEX uk_tenant_data_key_tenant_id_version ON tenant_data_key (tenant_id, version);
CREATE INDEX idx_tenant_data_key_kek_version ON tenant_data_key (kek_version);
COMMENT ON TABLE tenant_data_key IS '租户数据密钥（pkg/dekstore 实现 crypto.DEKStore）：被 KEK 包装的 DEK；由独立连接池读写，绝不加入业务事务';
COMMENT ON COLUMN tenant_data_key.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN tenant_data_key.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN tenant_data_key.version IS '租户内的 DEK 版本号，从 1 递增，写入字段密文头';
COMMENT ON COLUMN tenant_data_key.wrapped IS 'KMS 用 KEK 加密后的数据密钥';
COMMENT ON COLUMN tenant_data_key.kek_version IS '包装所用的 KEK 版本号；KEK 轮换后据此找出待重新包装的记录';
COMMENT ON COLUMN tenant_data_key.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN tenant_data_key.updated_at IS '最后更新时间（UTC，重新包装时更新）';
COMMENT ON COLUMN tenant_data_key.created_by IS '创建主体';
COMMENT ON COLUMN tenant_data_key.updated_by IS '最后更新主体';
`

// SchemaDown 是删除 tenant_data_key 的 DDL（策略随表删除；仅限本地与测试环境，PG-50）。
const SchemaDown = "DROP TABLE IF EXISTS tenant_data_key;\n"

// SchemaUp 返回创建 tenant_data_key 的 DDL：表、唯一约束与索引、注释；ENABLE + FORCE ROW LEVEL SECURITY 与租户策略
// rls_tenant_data_key_tenant；只对平台账号、且只在 app.bypass_rls = on（db.AsPlatform）时放行的平台策略
// rls_tenant_data_key_platform（平台账号为 BYPASSRLS 或 NOBYPASSRLS 时都正确）；平台账号在本表上只有 SELECT（ListStale）：
// 平台策略对全部命令放行，先收回默认权限可能授予的其他权限，跨租户改写 DEK 只能经显式授权。
// 应用账号的 DML 来自部署的默认权限；重新包装经租户连接池的 UpdateWrapped 完成，平台账号不需要写权限。
func SchemaUp(r Roles) (string, error) {
	if r.Platform == "" {
		return "", errors.New("dekstore: 迁移需要平台账号名")
	}
	if err := db.ValidateIdentifier(r.Platform); err != nil {
		return "", fmt.Errorf("dekstore: 平台账号名: %w", err)
	}
	rls, err := db.EnableRLS(Table, db.RLSOptions{PlatformRole: r.Platform})
	if err != nil {
		return "", fmt.Errorf("dekstore: %w", err)
	}
	return createTable + rls +
		"REVOKE ALL ON tenant_data_key FROM " + r.Platform + ";\n" +
		"GRANT SELECT ON tenant_data_key TO " + r.Platform + ";\n", nil
}

// Migration 返回以 version 为版本号的 goose Go 迁移（Up 为 SchemaUp，Down 为 SchemaDown），由服务登记到自己的迁移
// 版本段（如 db.WithGoMigrations）。
func Migration(version int64, r Roles) (*goose.Migration, error) {
	if version <= 0 {
		return nil, fmt.Errorf("dekstore: 迁移版本号 %d 必须为正数", version)
	}
	up, err := SchemaUp(r)
	if err != nil {
		return nil, err
	}
	return goose.NewGoMigration(version, exec(up), exec(SchemaDown)), nil
}

func exec(stmt string) *goose.GoFunc {
	return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("dekstore: 迁移 %s: %w", Table, err)
		}
		return nil
	}}
}
