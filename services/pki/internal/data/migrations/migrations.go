// Package migrations 内嵌 PKI 的 SQL 和需要配置角色名的 goose 迁移。
package migrations

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"strings"

	"github.com/pressly/goose/v3"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

// FS 是证书、CA 和请求去重的业务迁移。
//
//go:embed *.sql
var FS embed.FS

// Roles 区分运行、受限平台任务、离线导入和排障身份。
type Roles struct {
	App, Platform, Importer, ReadOnly string
}

// GoMigrations 注册共享 outbox 和角色授权。导入角色只能建立新代或更新密封材料，不能设置 CRL 编号。
func GoMigrations(r Roles) ([]*goose.Migration, error) {
	seen := map[string]bool{}
	for _, name := range []string{r.App, r.Platform, r.Importer, r.ReadOnly} {
		if err := db.ValidateIdentifier(name); err != nil {
			return nil, fmt.Errorf("pki: 迁移角色: %w", err)
		}
		if seen[name] {
			return nil, errors.New("pki: 运行、平台、导入和只读角色必须分离")
		}
		seen[name] = true
	}
	up := []string{
		"REVOKE ALL ON pki_ca, device_certificate, pki_request, mq_inbox, mq_outbox FROM " +
			r.Platform + ", " + r.Importer,
		"REVOKE ALL ON pki_ca FROM " + r.App + ", " + r.ReadOnly,
		"GRANT SELECT ON pki_ca TO " + r.App + ", " + r.Platform + ", " + r.Importer,
		"GRANT SELECT (id,generation,active,fingerprint,chain_pem,expire_time,crl_number) ON pki_ca TO " + r.ReadOnly,
		"GRANT UPDATE (crl_number,updated_at,updated_by) ON pki_ca TO " + r.Platform,
		"GRANT INSERT (id,generation,active,fingerprint,chain_pem,expire_time,private_key_cipher,key_version," +
			"wrapped_dek,kek_version,created_at,updated_at,created_by,updated_by) ON pki_ca TO " + r.Importer,
		"GRANT UPDATE (active,private_key_cipher,key_version,wrapped_dek,kek_version,updated_at,updated_by)" +
			" ON pki_ca TO " + r.Importer,
		"REVOKE UPDATE, DELETE, TRUNCATE ON device_certificate FROM " + r.App,
		"GRANT SELECT, INSERT ON device_certificate TO " + r.App,
		"GRANT UPDATE (revoked_at,revision,updated_by,updated_at) ON device_certificate TO " + r.App,
		"GRANT SELECT (issuer_id,serial_number,revoked_at,expire_time) ON device_certificate TO " + r.Platform,
		"CREATE POLICY rls_device_certificate_platform ON device_certificate FOR SELECT TO " + r.Platform +
			" USING (current_setting('app.bypass_rls', true) = 'on')",
		"REVOKE UPDATE, TRUNCATE ON pki_request FROM " + r.App,
		"GRANT SELECT, INSERT, DELETE ON pki_request TO " + r.App,
		"GRANT INSERT ON mq_outbox TO " + r.Platform + ", " + r.Importer,
	}
	down := []string{
		"DROP POLICY rls_device_certificate_platform ON device_certificate",
		"REVOKE ALL ON pki_ca FROM " + r.App + ", " + r.Importer + ", " + r.Platform + ", " + r.ReadOnly,
		"GRANT SELECT, INSERT, UPDATE, DELETE ON pki_ca TO " + r.App,
		"GRANT SELECT ON pki_ca TO " + r.ReadOnly,
		"REVOKE ALL ON device_certificate FROM " + r.Platform,
		"GRANT UPDATE, DELETE ON device_certificate, pki_request TO " + r.App,
		"REVOKE INSERT ON mq_outbox FROM " +
			r.Platform + ", " + r.Importer,
	}
	return []*goose.Migration{
		goose.NewGoMigration(20261216145600, exec(outbox.SchemaUp), exec(outbox.SchemaDown)),
		goose.NewGoMigration(20261216145800, exec(strings.Join(up, ";\n")), exec(strings.Join(down, ";\n"))),
		securityRoles(r),
	}, nil
}

func exec(stmt string) *goose.GoFunc {
	return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("pki: 迁移: %w", err)
		}
		return nil
	}}
}

// securityRoles 只开放平台枚举需要的列，不允许读取证书主体或安全样本值。
func securityRoles(r Roles) *goose.Migration {
	up := []string{
		"REVOKE ALL ON security_sample FROM " + r.Platform + ", " + r.Importer + ", " + r.ReadOnly,
		"REVOKE UPDATE, TRUNCATE ON security_sample FROM " + r.App,
		"GRANT SELECT, INSERT, DELETE ON security_sample TO " + r.App,
		"GRANT SELECT (tenant_id) ON device_certificate TO " + r.Platform,
		"GRANT SELECT (tenant_id, resolved) ON security_sample TO " + r.Platform,
		"CREATE POLICY rls_security_sample_platform ON security_sample FOR SELECT TO " + r.Platform +
			" USING (current_setting('app.bypass_rls', true) = 'on')",
	}
	down := []string{
		"DROP POLICY rls_security_sample_platform ON security_sample",
		"REVOKE SELECT (tenant_id) ON device_certificate FROM " + r.Platform,
		"REVOKE ALL ON security_sample FROM " + r.Platform,
	}
	return goose.NewGoMigration(20261227051902, exec(strings.Join(up, ";\n")), exec(strings.Join(down, ";\n")))
}
