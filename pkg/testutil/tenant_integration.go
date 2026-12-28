//go:build integration

package testutil

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// TenantRow 是校验用的一行合法数据。值为测试代码中固定的 SQL 值表达式，
// 可引用本行的 $id、$tenant、$now。不得使用外部输入。
type TenantRow map[string]string

// TenantIsolation 配置真实登录角色和本组需要覆盖的租户表。每次调用使用独占的测试库和池。
// Owner 只用于准备样本及补验受限表，不能代替 App。Platform 非空时核对精确的只读列清单。
type TenantIsolation struct {
	App, Owner, Platform *db.DB
	Additional           []*db.DB
	TenantID             string
	Now                  time.Time
	Defaults             TenantRow
	Tables               map[string]TenantRow
	Existing             []string          // 迁移已经写入一条有效记录，不再重复插入
	PlatformColumns      map[string]string // 表名到逗号分隔的列名。未列出的表和子表默认不授权
}

// CheckTenantIsolation 先建立并确认 A 的合法数据，在实际业务账号上切至 B，
// 不加租户谓词验证隔离，再直接发送无上下文 SQL 并切回 A。分区表还会直接访问命中分区。
func CheckTenantIsolation(t *testing.T, cfg TenantIsolation) {
	t.Helper()
	require.NotNil(t, cfg.App)
	require.NotEmpty(t, cfg.Tables)
	if cfg.TenantID == "" {
		cfg.TenantID = idgen.NewString()
	}
	tenant, err := uuid.Parse(cfg.TenantID)
	require.NoError(t, err)
	cfg.TenantID = tenant.String()
	if cfg.Now.IsZero() {
		cfg.Now = clock.Real().Now().UTC().Truncate(time.Minute)
	}
	for _, name := range cfg.Existing {
		require.Contains(t, cfg.Tables, name)
	}
	if cfg.Owner == nil {
		cfg.Owner = cfg.App
	}
	for _, name := range slices.Sorted(maps.Keys(cfg.Tables)) {
		t.Run(name, func(t *testing.T) { cfg.checkTable(t, name) })
	}
}

func (s *TenantIsolation) checkTable(t *testing.T, name string) {
	t.Helper()
	require.NoError(t, db.ValidateIdentifier(name))
	cols := tenantColumns(t, s.Owner, name)
	row := s.row(t, name, cols)
	if !slices.Contains(s.Existing, name) {
		for _, pool := range append([]*db.DB{s.App}, s.Additional...) {
			newTenantProbe(t, pool, name, s.TenantID).positiveInsert(t, row)
		}
	}
	physical := s.seed(t, name, row)
	s.checkRelation(t, name, row)
	if physical != name {
		require.NoError(t, db.ValidateIdentifier(physical))
		s.checkRelation(t, physical, row)
	}
}

func (s *TenantIsolation) seed(t *testing.T, name string, row tenantInsert) string {
	t.Helper()
	var relations []string
	err := s.Owner.InTx(db.WithTenant(t.Context(), s.TenantID), func(ctx context.Context) error {
		tx := s.Owner.Conn(ctx)
		if !slices.Contains(s.Existing, name) {
			if err := tx.Exec(row.statement(name, nil)).Error; err != nil {
				return err
			}
		}
		// 读取实际落盘位置。父表受保护不代表可以直读子分区。
		query := "SELECT c.relname FROM " + tenantTable(name) +
			" AS r JOIN pg_catalog.pg_class c ON c.oid=r.tableoid WHERE r.tenant_id=?"
		return tx.Raw(query, s.TenantID).Scan(&relations).Error
	})
	require.NoError(t, err, "样本不满足真实表约束，列 %s", strings.Join(row.names, ","))
	require.Len(t, relations, 1, "应在独立测试库建立一条真实记录")
	return relations[0]
}

func (s *TenantIsolation) checkRelation(t *testing.T, name string, row tenantInsert) {
	t.Helper()
	roles := append([]*db.DB{s.App}, s.Additional...)
	needOwner := true
	for _, pool := range roles {
		require.NotNil(t, pool)
		p := newTenantProbe(t, pool, name, s.TenantID)
		require.False(t, p.cols[0].Owns, "应用账号不得是表所有者")
		p.verify(t, row)
		if p.read != "" && p.writes["tenant_id"] {
			needOwner = false
		}
	}
	if needOwner && !slices.Contains(roles, s.Owner) {
		// 仅限离线作业的表对业务账号完全不可见。补查 owner 仍受 FORCE RLS 保护。
		p := newTenantProbe(t, s.Owner, name, s.TenantID)
		require.NotEmpty(t, p.read)
		p.verify(t, row)
	}
	if s.Platform != nil {
		s.checkPlatform(t, name)
	}
}
