package db

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// maxIdentifierLen 是 PostgreSQL 标识符的最大字节数（超出部分会被静默截断，PG-08）。
const maxIdentifierLen = 63

// identPattern 是允许的标识符：小写 snake_case，不需要加双引号（PG-08）。
var identPattern = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// ErrInvalidIdentifier 表示标识符不符合命名规范。
var ErrInvalidIdentifier = errors.New("db: 标识符非法（只允许小写字母、数字、下划线，且不超过 63 字节）")

// ValidateIdentifier 校验单个标识符（表名、列名、角色名等）。
func ValidateIdentifier(name string) error {
	if name == "" || len(name) > maxIdentifierLen || !identPattern.MatchString(name) {
		return fmt.Errorf("%w：%q", ErrInvalidIdentifier, name)
	}
	return nil
}

// splitTable 校验并拆分可带 schema 前缀的表名（schema.table），返回 schema（可能为空）与表名。
func splitTable(qualified string) (schema, table string, err error) {
	schema, table, found := strings.Cut(qualified, ".")
	if !found {
		schema, table = "", qualified
	} else if err := ValidateIdentifier(schema); err != nil {
		return "", "", err
	}
	if err := ValidateIdentifier(table); err != nil {
		return "", "", err
	}
	return schema, table, nil
}

// RLSOptions 是 RLS 策略生成选项。
type RLSOptions struct {
	// TenantColumn 为租户列名，默认 tenant_id。
	TenantColumn string
	// PlatformRole 非空时额外生成只对该角色生效的平台策略 rls_<表>_platform：
	// 仅当事务内 app.bypass_rls = on（db.AsPlatform）时放行跨租户读写。
	// 平台账号因此不需要 BYPASSRLS 属性，且必须显式进入平台模式才能跨租户（纵深防御）。
	PlatformRole string
}

// EnableRLS 生成为租户表启用行级安全的 SQL（PG-22、PG-23）：
//
//	ALTER TABLE <表> ENABLE ROW LEVEL SECURITY;
//	ALTER TABLE <表> FORCE ROW LEVEL SECURITY;
//	CREATE POLICY rls_<表>_tenant ON <表>
//	    USING (<租户列> = current_setting('app.tenant_id')::uuid)
//	    WITH CHECK (<租户列> = current_setting('app.tenant_id')::uuid);
//	[CREATE POLICY rls_<表>_platform ON <表> TO <平台角色> USING (…bypass…) WITH CHECK (…bypass…);]
//
// 租户策略使用不带 missing_ok 的 current_setting，未设置租户时语句报错（fail closed）。
// 生成结果可写入 goose 的 Go 迁移，或对照写入 SQL 迁移文件。
func EnableRLS(table string, opts RLSOptions) (string, error) {
	_, name, err := splitTable(table)
	if err != nil {
		return "", err
	}
	col := opts.TenantColumn
	if col == "" {
		col = "tenant_id"
	}
	if err := ValidateIdentifier(col); err != nil {
		return "", err
	}
	tenantPolicy, platformPolicy := policyNames(name)
	if err := ValidateIdentifier(tenantPolicy); err != nil {
		return "", fmt.Errorf("db: 表名过长，策略名超过 63 字节: %w", err)
	}
	cond := fmt.Sprintf("%s = current_setting('%s')::uuid", col, SettingTenantID)
	var b strings.Builder
	fmt.Fprintf(&b, "ALTER TABLE %s ENABLE ROW LEVEL SECURITY;\n", table)
	fmt.Fprintf(&b, "ALTER TABLE %s FORCE ROW LEVEL SECURITY;\n", table)
	fmt.Fprintf(&b, "CREATE POLICY %s ON %s\n    USING (%s)\n    WITH CHECK (%s);\n", tenantPolicy, table, cond, cond)
	if opts.PlatformRole != "" {
		if err := ValidateIdentifier(opts.PlatformRole); err != nil {
			return "", err
		}
		if err := ValidateIdentifier(platformPolicy); err != nil {
			return "", fmt.Errorf("db: 表名过长，策略名超过 63 字节: %w", err)
		}
		bypass := fmt.Sprintf("current_setting('%s', true) = 'on'", SettingBypassRLS)
		fmt.Fprintf(&b, "CREATE POLICY %s ON %s TO %s\n    USING (%s)\n    WITH CHECK (%s);\n",
			platformPolicy, table, opts.PlatformRole, bypass, bypass)
	}
	return b.String(), nil
}

// DisableRLS 生成撤销 EnableRLS 的 SQL（供 goose Down 段在本地与测试环境使用，PG-50）。
func DisableRLS(table string) (string, error) {
	_, name, err := splitTable(table)
	if err != nil {
		return "", err
	}
	tenantPolicy, platformPolicy := policyNames(name)
	var b strings.Builder
	fmt.Fprintf(&b, "DROP POLICY IF EXISTS %s ON %s;\n", platformPolicy, table)
	fmt.Fprintf(&b, "DROP POLICY IF EXISTS %s ON %s;\n", tenantPolicy, table)
	fmt.Fprintf(&b, "ALTER TABLE %s NO FORCE ROW LEVEL SECURITY;\n", table)
	fmt.Fprintf(&b, "ALTER TABLE %s DISABLE ROW LEVEL SECURITY;\n", table)
	return b.String(), nil
}

// policyNames 返回租户策略与平台策略的名称（PG-10）。
func policyNames(table string) (tenant, platform string) {
	return "rls_" + table + "_tenant", "rls_" + table + "_platform"
}
