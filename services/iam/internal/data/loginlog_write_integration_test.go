//go:build integration

package data_test

import (
	"context"
	"database/sql"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

// loginLogRow 是 login_log 一行的读回结果（可空列用 sql.Null*）。
type loginLogRow struct {
	ID                  uuid.UUID
	CreatedAt           time.Time
	TenantID            uuid.UUID
	UserID              sql.NullString
	Username            string
	Event               string
	Result              string
	FailureReason       string
	ClientIP            sql.NullString
	UserAgent           string
	SessionID           sql.NullString
	AttemptedTenantCode sql.NullString
	UpdatedAt           time.Time
	CreatedBy           string
	UpdatedBy           string
}

func TestLoginLogWriter(t *testing.T) {
	u := newUserEnv(t)
	w := data.NewLoginLogWriter(u.data)
	ctx := t.Context()
	// 分区按当前月预建（testutil.NewDB 执行一次分区维护），日志时间取真实时钟。
	at := time.Now().UTC().Truncate(time.Microsecond)

	write := func(tenant uuid.UUID, e biz.LoginLogEntry) error {
		return u.tx.InTx(ctx, tenant, func(ctx context.Context) error { return w.WriteLoginLog(ctx, e) })
	}
	read := func(username string) loginLogRow {
		t.Helper()
		var rows []loginLogRow
		require.NoError(t, u.run(ctx, func(ctx context.Context) error {
			r, err := u.d.App.Conn(ctx).Raw(`SELECT id, created_at, tenant_id, user_id::text, username, event, result,
failure_reason, host(client_ip), user_agent, session_id::text, attempted_tenant_code, updated_at, created_by, updated_by
FROM login_log WHERE tenant_id = ? AND created_at = ? AND username = ? ORDER BY id`, u.tenant, at, username).Rows()
			if err != nil {
				return err
			}
			defer r.Close()
			for r.Next() {
				var x loginLogRow
				if err := r.Scan(&x.ID, &x.CreatedAt, &x.TenantID, &x.UserID, &x.Username, &x.Event, &x.Result,
					&x.FailureReason, &x.ClientIP, &x.UserAgent, &x.SessionID, &x.AttemptedTenantCode, &x.UpdatedAt,
					&x.CreatedBy, &x.UpdatedBy); err != nil {
					return err
				}
				rows = append(rows, x)
			}
			return r.Err()
		}))
		require.Len(t, rows, 1, username)
		return rows[0]
	}

	userID, sessionID := idgen.New(), idgen.New()
	full := biz.LoginLogEntry{
		TenantID: u.tenant, UserID: userID, Username: "alice", Event: biz.LoginEventLogin, Succeeded: true,
		ClientIP: netip.MustParseAddr("192.0.2.10"), UserAgent: "Mozilla/5.0", SessionID: sessionID, At: at,
		By: "user:" + userID.String(),
	}
	require.NoError(t, write(u.tenant, full))
	got := read("alice")
	assert.True(t, got.CreatedAt.Equal(at))
	assert.True(t, got.UpdatedAt.Equal(at))
	assert.Equal(t, u.tenant, got.TenantID)
	assert.Equal(t, userID.String(), got.UserID.String)
	assert.Equal(t, "login", got.Event)
	assert.Equal(t, "succeeded", got.Result)
	assert.Empty(t, got.FailureReason)
	assert.Equal(t, "192.0.2.10", got.ClientIP.String)
	assert.Equal(t, "Mozilla/5.0", got.UserAgent)
	assert.Equal(t, sessionID.String(), got.SessionID.String)
	assert.False(t, got.AttemptedTenantCode.Valid)
	assert.Equal(t, full.By, got.CreatedBy)
	assert.Equal(t, full.By, got.UpdatedBy)
	ts, ok := idgen.Timestamp(got.ID)
	require.True(t, ok, "ID 为 UUIDv7")
	assert.True(t, ts.Equal(at.Truncate(time.Millisecond)), "ID 的时间前缀等于 created_at（毫秒）")

	// 失败日志：可空列写 NULL；登录名与尝试的租户编码按字符截断。
	longName := strings.Repeat("名", 130)
	code := strings.Repeat("c", 40)
	require.NoError(t, write(u.tenant, biz.LoginLogEntry{
		TenantID: u.tenant, Username: longName, Event: biz.LoginEventChangeExpiredPassword,
		FailureReason: biz.LoginFailBadCredentials, AttemptedTenantCode: &code, At: at, By: "system:iam",
	}))
	got = read(strings.Repeat("名", 128))
	assert.False(t, got.UserID.Valid, "user_id 为 NULL")
	assert.False(t, got.SessionID.Valid, "session_id 为 NULL")
	assert.False(t, got.ClientIP.Valid, "client_ip 为 NULL")
	assert.Equal(t, "failed", got.Result)
	assert.Equal(t, "bad_credentials", got.FailureReason)
	assert.Equal(t, "change_expired_password", got.Event)
	assert.Equal(t, strings.Repeat("c", 32), got.AttemptedTenantCode.String)
	assert.Equal(t, "system:iam", got.CreatedBy)

	// RLS：在其他租户的事务内写入本租户的日志被拒。
	other := u.d.CreateTenant(t, testutil.TenantSpec{})
	err := write(other, biz.LoginLogEntry{TenantID: u.tenant, Username: "x", Event: biz.LoginEventLogin, At: at, By: "s"})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	require.Error(t, w.WriteLoginLog(ctx, full), "必须在事务内调用")
}
