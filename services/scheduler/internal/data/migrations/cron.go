package migrations

import (
	"fmt"
	"strings"
	"time"

	"github.com/pressly/goose/v3"

	"github.com/linxin2429/Starling/pkg/db"
)

// CronVersion 为建立周期调度表的 SQL 版本，支持 up-to 回归 P2 旧卷。
const CronVersion = 20261227051126

// cronAccess 只把跨租户扫描所需的定位、分片和时间列授予平台账号。
// 角色名已由 GoMigrations 校验。所有业务变更均由应用账号切到对应租户处理。
func cronAccess(r Roles) (*goose.Migration, error) {
	var up, down strings.Builder
	for _, t := range []struct {
		table, platformColumns string
	}{
		{"cron_schedule", "id, tenant_id, shard, blocked_at"},
		{"cron_cursor", "id, tenant_id, schedule_id, shard, wake_at, next_at, pending_decided_at"},
		{"cron_occurrence", "id, tenant_id, schedule_id, shard, created_at"},
		{"cron_capacity", "id, tenant_id"},
		{"cron_request", "id, tenant_id, shard, expires_at"},
		{"cron_inspection_progress", ""},
	} {
		var opts db.RLSOptions
		if t.platformColumns != "" {
			opts.PlatformRole = r.Platform
		}
		policy, err := db.EnableRLS(t.table, opts)
		if err != nil {
			return nil, err
		}
		up.WriteString(policy)
		revoke := fmt.Sprintf("REVOKE ALL ON %s FROM %s, %s;\n", t.table, r.App, r.Platform)
		up.WriteString(revoke)
		if t.platformColumns != "" {
			fmt.Fprintf(&up, "GRANT SELECT (%s) ON %s TO %s;\n", t.platformColumns, t.table, r.Platform)
		}
		dml := "SELECT, INSERT, UPDATE"
		switch t.table {
		case "cron_occurrence":
			dml = "SELECT, INSERT"
		case "cron_request":
			dml += ", DELETE"
		}
		fmt.Fprintf(&up, "GRANT %s ON %s TO %s;\n", dml, t.table, r.App)
		down.WriteString(revoke)
		fmt.Fprintf(&down, "DROP POLICY IF EXISTS rls_%s_tenant ON %s;\n", t.table, t.table)
		fmt.Fprintf(&down, "DROP POLICY IF EXISTS rls_%s_platform ON %s;\n", t.table, t.table)
	}
	return goose.NewGoMigration(CronVersion+1, exec(up.String()), exec(down.String())), nil
}

// PartitionSpecs 为已终结流水预建三个月的未来分区。保留期额外一小时覆盖分页和维护交叉。
func PartitionSpecs(r Roles) []db.PartitionSpec {
	return []db.PartitionSpec{{
		Table: "cron_occurrence", Retention: (30*24 + 1) * time.Hour,
		RLS: &db.RLSOptions{PlatformRole: r.Platform},
		Grants: []db.PartitionGrant{
			{Role: r.App, Revoke: true, Privileges: []string{"UPDATE", "DELETE", "TRUNCATE"}},
			{Role: r.Platform, Revoke: true, Privileges: []string{"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE"}},
		},
	}}
}
