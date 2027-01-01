package purge

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/linxin2429/Starling/pkg/db"
)

// Role 按 PG-03 的服务前缀取只删角色，兼容独立测试库。
func Role(app string) (string, error) {
	prefix, ok := strings.CutSuffix(app, "_app")
	if !ok || prefix == "" {
		return "", fmt.Errorf("purge: 应用角色 %q 缺少服务前缀或 _app 后缀", app)
	}
	role := prefix + "_purge"
	return role, db.ValidateIdentifier(role)
}

// SyncGrants 在 migrate up 成功后调用。up-to 可能尚未建立清单中的全部表。
func SyncGrants(ctx context.Context, cfg db.Config, app, raw string) error {
	manifest, err := ParseManifest([]byte(raw))
	if err != nil {
		return err
	}
	role, err := Role(app)
	if err != nil {
		return err
	}
	pool, err := db.Open(ctx, cfg, db.WithName("postgres-purge-grants"))
	if err != nil {
		return fmt.Errorf("purge: 迁移连接: %w", err)
	}
	defer pool.Close()
	return pool.InTx(ctx, func(ctx context.Context) error {
		tx := pool.Conn(ctx)
		var safe bool
		if err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_roles r
 WHERE rolname=? AND rolcanlogin
 AND NOT (rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb OR rolreplication OR rolinherit)
 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members m WHERE r.oid IN (m.roleid, m.member)))`, role).
			Scan(&safe).Error; err != nil {
			return fmt.Errorf("purge: 核对角色: %w", err)
		}
		if !safe {
			return fmt.Errorf("purge: %s 不存在或角色属性不符", role)
		}
		// PG 撤销表级权限时也撤销该角色对各列的对应权限。
		if err := tx.Exec(grantsSQL(role, manifest.Tables)).Error; err != nil {
			return fmt.Errorf("purge: 同步 %s 授权: %w", role, err)
		}
		return nil
	}, db.TenantOptional())
}

func grantsSQL(role string, tables []Table) string {
	var b strings.Builder
	fmt.Fprintf(&b, "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM %s;\n", role)
	for i := range tables {
		t := &tables[i]
		if !t.Deletable() {
			continue
		}
		fmt.Fprintf(&b, "GRANT DELETE, SELECT (%s) ON public.%s TO %s;\n",
			strings.Join(t.ReadColumns(), ","), t.Name, role)
	}
	return b.String()
}

// ReadColumns 限定为游标和筛选用列，不开放内容列。
func (t Table) ReadColumns() []string {
	if !t.Deletable() {
		return nil
	}
	cols := slices.Clone(t.Key)
	for _, c := range []string{t.TenantColumn, t.DeviceColumn, t.ProductColumn} {
		if c != "" && !slices.Contains(cols, c) {
			cols = append(cols, c)
		}
	}
	return cols
}
