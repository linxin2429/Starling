package data

import (
	"io/fs"
	"net/netip"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm/schema"

	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data/migrations"
)

// partitionedTablePattern 匹配分区表的 CREATE TABLE（migrationColumns 只识别以 ");" 结尾的普通表）；
// partitionedColumnPattern 只取一级缩进的行，跳过跨行 CHECK 约束的续行。
var (
	partitionedTablePattern  = regexp.MustCompile(`(?s)CREATE TABLE (\w+) \((.*?)\n\) PARTITION BY [^;]*;`)
	partitionedColumnPattern = regexp.MustCompile(`^ {4}(\w+)\s+`)
)

// partitionedTableColumns 从 SQL 迁移中提取分区表的列名。
func partitionedTableColumns(t *testing.T) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	files, err := fs.Glob(migrations.FS, "*.sql")
	require.NoError(t, err)
	for _, f := range files {
		b, err := fs.ReadFile(migrations.FS, f)
		require.NoError(t, err)
		up, _, _ := strings.Cut(string(b), "-- +goose Down")
		for _, m := range partitionedTablePattern.FindAllStringSubmatch(up, -1) {
			for line := range strings.SplitSeq(m[2], "\n") {
				c := partitionedColumnPattern.FindStringSubmatch(line)
				if len(c) == 2 && c[1] != "CONSTRAINT" {
					out[m[1]] = append(out[m[1]], c[1])
				}
			}
		}
		for _, m := range addColumnPattern.FindAllStringSubmatch(up, -1) {
			if _, ok := out[m[1]]; ok {
				out[m[1]] = append(out[m[1]], m[2])
			}
		}
	}
	return out
}

// TestLogModelsMatchMigrations 校验 audit_log / login_log 模型与列清单都覆盖迁移中的全部列（PG-71）。
func TestLogModelsMatchMigrations(t *testing.T) {
	t.Parallel()
	cols := partitionedTableColumns(t)
	cache := &sync.Map{}
	for _, tc := range []struct {
		model   any
		columns []string
	}{
		{&auditLogModel{}, auditLogColumns},
		{&loginLogModel{}, loginLogColumns},
	} {
		s, err := schema.Parse(tc.model, cache, schema.NamingStrategy{})
		require.NoError(t, err)
		want := slices.Clone(cols[s.Table])
		require.NotEmpty(t, want, "表 %s 不在迁移中", s.Table)
		slices.Sort(want)
		var fields []string
		for _, f := range s.Fields {
			fields = append(fields, f.DBName)
		}
		slices.Sort(fields)
		assert.Equal(t, want, fields, "%s 模型应覆盖全部列", s.Table)
		got := slices.Clone(tc.columns)
		slices.Sort(got)
		assert.Equal(t, want, got, "%s 列清单应覆盖全部列", s.Table)
	}
}

func TestAuditLogRowRoundTrip(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC)
	full := &biz.AuditRecord{
		ID: uuid.New(), CreatedAt: at, TenantID: biz.PlatformTenantID, ReceivedAt: at.Add(time.Second),
		Source: "iam", ActorType: biz.AuditActorUser, ActorID: "u1", ActorDisplayName: "Alice",
		ActorTenantID: biz.PlatformTenantID, SessionID: "s1", Method: "/iot.iam.v1.UserService/CreateUser",
		Permission: "iam:user:create", Action: "created", ResourceType: "iam.iot/User", ResourceName: "users/u1",
		OldValue: []byte(`{"a":1}`), NewValue: []byte(`{"a":2}`), ChangedFields: []string{"a"}, Truncated: true,
		Result: biz.LogResultFailed, ErrorReason: "X", RequestID: "r", TraceID: "t",
		ClientIP: netip.MustParseAddr("10.0.0.1"), SourceID: uuid.New(), OriginTenantID: testTenant,
		UpdatedAt: at.Add(time.Second), CreatedBy: biz.AuditCreatedBy, UpdatedBy: biz.AuditCreatedBy,
	}
	minimal := &biz.AuditRecord{
		ID: uuid.New(), CreatedAt: at, TenantID: testTenant, ReceivedAt: at, Source: "iam",
		ActorType: biz.AuditActorService, ActorID: "iam-cli", Action: "rewrapped", ResourceType: "iam.iot/Tenant",
		ChangedFields: []string{}, Result: biz.LogResultSucceeded, UpdatedAt: at, CreatedBy: biz.AuditCreatedBy,
		UpdatedBy: biz.AuditCreatedBy,
	}
	for _, r := range []*biz.AuditRecord{full, minimal} {
		row := auditLogToRow(r)
		got, err := auditLogFromRow(&row)
		require.NoError(t, err)
		assert.Equal(t, r, got)
	}
	row := auditLogToRow(minimal)
	assert.Nil(t, row.ActorTenantID)
	assert.Nil(t, row.SessionID)
	assert.Nil(t, row.ClientIP)
	assert.Nil(t, row.SourceID)
	assert.Nil(t, row.OriginTenantID)
	assert.Nil(t, row.OldValue)
	assert.True(t, full.IsMirror())
	assert.False(t, minimal.IsMirror())

	bad := "not-an-ip"
	row.ClientIP = &bad
	_, err := auditLogFromRow(&row)
	require.Error(t, err)
}

func TestLoginLogFromRow(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC)
	user, sess := uuid.New(), uuid.New()
	ip := "192.0.2.1"
	code := "acme"
	row := loginLogModel{
		ID: uuid.New(), CreatedAt: at, TenantID: testTenant, UserID: &user, Username: "alice", Event: "login",
		Result: loginLogResultSucceed, ClientIP: &ip, UserAgent: "ua", SessionID: &sess, AttemptedTenantCode: &code,
		UpdatedAt: at, CreatedBy: "user:" + user.String(), UpdatedBy: "user:" + user.String(),
	}
	got, err := loginLogFromRow(&row)
	require.NoError(t, err)
	assert.Equal(t, &biz.LoginLog{
		ID: row.ID,
		LoginLogEntry: biz.LoginLogEntry{
			TenantID: testTenant, UserID: user, Username: "alice", Event: biz.LoginEventLogin, Succeeded: true,
			ClientIP: netip.MustParseAddr(ip), UserAgent: "ua", SessionID: sess, AttemptedTenantCode: &code, At: at,
			By: row.CreatedBy,
		},
		UpdatedAt: at, UpdatedBy: row.UpdatedBy,
	}, got)
	assert.Equal(t, "users/"+user.String()+"/sessions/"+sess.String(), got.SessionResourceName())

	failed := loginLogModel{
		ID: uuid.New(), CreatedAt: at, TenantID: testTenant, Username: "bob", Event: "login",
		Result: loginLogResultFailed, FailureReason: biz.LoginFailBadCredentials, UpdatedAt: at,
		CreatedBy: "system:iam", UpdatedBy: "system:iam",
	}
	got, err = loginLogFromRow(&failed)
	require.NoError(t, err)
	assert.False(t, got.Succeeded)
	assert.Equal(t, uuid.Nil, got.UserID)
	assert.False(t, got.ClientIP.IsValid())
	assert.Empty(t, got.SessionResourceName())

	bad := "x"
	failed.ClientIP = &bad
	_, err = loginLogFromRow(&failed)
	require.Error(t, err)
}
