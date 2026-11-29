package service

import (
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

var (
	logSvcTenant = uuid.MustParse("01900000-0000-7000-8000-0000000000d1")
	logSvcOther  = uuid.MustParse("01900000-0000-7000-8000-0000000000d2")
	logSvcUser   = uuid.MustParse("01900000-0000-7000-8000-0000000000d3")
)

// assertFilterErr 断言过滤错误为 INVALID_ARGUMENT（field.filter）。
func assertFilterErr(t *testing.T, err error, msg string) {
	t.Helper()
	require.Error(t, err, msg)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), msg)
	assert.Contains(t, errorx.From(err).Metadata(), "field.filter", msg)
}

func TestParseAuditLogFilter(t *testing.T) {
	t.Parallel()
	from := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	got, err := parseAuditLogFilter(`occur_time >= "2026-11-01T08:00:00+08:00" AND occur_time < "2026-11-02T00:00:00Z" ` +
		`source = iam actor_id = "u-1" resource_type = "iam.iot/User" resource_name = "users/1" action = deleted ` +
		`result = SUCCEEDED tenant = "tenants/` + logSvcOther.String() + `"`)
	require.NoError(t, err)
	assert.Equal(t, biz.LogTimeRange{From: from, To: to}, got.Range)
	assert.Equal(t, biz.AuditLogFilter{
		Source: "iam", ActorID: "u-1", ResourceType: "iam.iot/User", ResourceName: "users/1", Action: "deleted",
		Result: biz.LogResultSucceeded, Tenant: logSvcOther,
	}, got.Filter)
	assert.Equal(t, []string{
		"2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z", "iam", "u-1", "iam.iot/User", "users/1", "deleted", "succeeded",
		logSvcOther.String(),
	}, got.Canonical)

	empty, err := parseAuditLogFilter("")
	require.NoError(t, err)
	assert.Equal(t, biz.LogTimeRange{}, empty.Range)
	assert.Equal(t, biz.AuditLogFilter{}, empty.Filter)
	assert.Equal(t, make([]string, 9), empty.Canonical)

	// 短名与完整枚举名得到相同的条件摘要。
	short, err := parseAuditLogFilter("result = FAILED")
	require.NoError(t, err)
	full, err := parseAuditLogFilter(`result = "RESULT_FAILED"`)
	require.NoError(t, err)
	assert.Equal(t, short.Canonical, full.Canonical)
	assert.Equal(t, biz.LogResultFailed, full.Filter.Result)

	for _, bad := range []string{
		"occur_time > 2026-11-01T00:00:00Z",
		"occur_time <= 2026-11-01T00:00:00Z",
		"occur_time = 2026-11-01T00:00:00Z",
		"occur_time >= 2026-11-01T00:00:00Z occur_time >= 2026-11-02T00:00:00Z",
		"occur_time < 2026-11-01T00:00:00Z occur_time < 2026-11-02T00:00:00Z",
		"occur_time >= yesterday",
		"occur_time >= 1969-12-31T23:59:59Z",
		"source = iam source = data",
		"source != iam",
		`source = ""`,
		"action = del*",
		"result = UNSPECIFIED",
		"result = RESULT_UNSPECIFIED",
		"result = succeeded",
		"tenant = " + logSvcOther.String(),
		"tenant = tenants/x",
		"tenant = tenants/" + uuid.Nil.String(),
		"tenant = users/" + logSvcOther.String(),
		"user = users/" + logSvcUser.String(),
		"source = iam OR action = x",
	} {
		_, err := parseAuditLogFilter(bad)
		assertFilterErr(t, err, bad)
	}
}

func TestParseLoginLogFilter(t *testing.T) {
	t.Parallel()
	got, err := parseLoginLogFilter(`occur_time < "2026-11-02T00:00:00Z" user = "users/` + logSvcUser.String() + `" ` +
		`username = " Alice " event = LOGOUT result = "RESULT_FAILED" client_ip = "2001:db8::1"`)
	require.NoError(t, err)
	assert.Equal(t, biz.LogTimeRange{To: time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)}, got.Range)
	assert.Equal(t, biz.LoginLogFilter{
		UserID: logSvcUser, Username: "alice", Event: biz.LoginEventLogout, Result: biz.LogResultFailed,
		ClientIP: netip.MustParseAddr("2001:db8::1"),
	}, got.Filter)
	assert.Equal(t, []string{
		"", "2026-11-02T00:00:00Z", logSvcUser.String(), "alice", "logout", "failed", "2001:db8::1",
	}, got.Canonical)

	for _, pair := range [][2]string{
		{"event = LOGIN", "event = EVENT_LOGIN"},
		{"event = CHANGE_EXPIRED_PASSWORD", "event = EVENT_CHANGE_EXPIRED_PASSWORD"},
		{"event = REFRESH_TOKEN_REUSED", "event = EVENT_REFRESH_TOKEN_REUSED"},
		{"username = ALICE", "username = alice"},
		{"client_ip = 2001:0db8::0001", "client_ip = 2001:db8::1"},
	} {
		a, err := parseLoginLogFilter(pair[0])
		require.NoError(t, err, pair[0])
		b, err := parseLoginLogFilter(pair[1])
		require.NoError(t, err, pair[1])
		assert.Equal(t, a.Canonical, b.Canonical, pair[0])
		assert.Equal(t, a.Filter, b.Filter, pair[0])
	}

	for _, bad := range []string{
		"user = " + logSvcUser.String(),
		"user = users/x",
		"user = users/" + logSvcUser.String() + "/sessions/x",
		`username = "  "`,
		"event = EVENT_UNSPECIFIED",
		"event = login",
		"result = OK",
		"client_ip = 300.1.1.1",
		"client_ip = fe80::1%eth0",
		"client_ip = 10.0.0.0/8",
		"source = iam",
		"username = a username = b",
	} {
		_, err := parseLoginLogFilter(bad)
		assertFilterErr(t, err, bad)
	}
}

// FuzzParseAuditLogFilter 断言任意输入都不会 panic：要么成功并给出固定长度的条件摘要，要么返回 field.filter 错误。
func FuzzParseAuditLogFilter(f *testing.F) {
	for _, s := range []string{
		"", `occur_time >= "2026-11-01T00:00:00Z" AND action = "deleted"`, "result = SUCCEEDED tenant = tenants/x",
		`source = "a\"b"`, "occur_time < 1970-01-01T00:00:00Z", "resource_name = users/* OR x",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		got, err := parseAuditLogFilter(s)
		if err != nil {
			assertFilterErr(t, err, s)
			return
		}
		assert.Len(t, got.Canonical, 9)
	})
}

// FuzzParseLoginLogFilter 断言任意输入都不会 panic：要么成功并给出固定长度的条件摘要，要么返回 field.filter 错误。
func FuzzParseLoginLogFilter(f *testing.F) {
	for _, s := range []string{
		"", `user = "users/01900000-0000-7000-8000-0000000000d3" event = LOGIN`, "client_ip = 192.0.2.1",
		`username = "Alice" result = RESULT_FAILED`, "occur_time >= 2026-11-01T00:00:00.123456789+08:00",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		got, err := parseLoginLogFilter(s)
		if err != nil {
			assertFilterErr(t, err, s)
			return
		}
		assert.Len(t, got.Canonical, 7)
	})
}
