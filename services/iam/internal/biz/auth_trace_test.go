package biz_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// tracedTenant 在一个测试 span 内执行 fn，返回 span 上的 iot.tenant_id（不存在时 ok 为假）。
func tracedTenant(t *testing.T, fn func(ctx context.Context)) (string, bool) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	ctx, span := tp.Tracer("test").Start(t.Context(), "iam.Test")
	fn(ctx)
	span.End()
	spans := rec.Ended()
	require.Len(t, spans, 1)
	for _, kv := range spans[0].Attributes() {
		if kv.Key == attribute.Key("iot.tenant_id") {
			return kv.Value.AsString(), true
		}
	}
	return "", false
}

// TestAuthTraceTenant 断言匿名认证方法在可信地确定租户后为当前 span 补充 iot.tenant_id：登录按编码解析出租户后
// （即使随后登录失败）补充，未知租户不补充；刷新在 refresh token 校验通过后补充。
func TestAuthTraceTenant(t *testing.T) {
	t.Parallel()
	t.Run("登录解析出租户", func(t *testing.T) {
		t.Parallel()
		e := newAuthEnv(t)
		e.recordLogs()
		e.known(authPolicy(nil), nil)
		tid, ok := tracedTenant(t, func(ctx context.Context) {
			_, err := e.uc().Login(ctx, authInput(nil))
			require.ErrorIs(t, err, biz.ErrLoginFailed)
		})
		assert.True(t, ok)
		assert.Equal(t, tenantA.String(), tid)
	})
	t.Run("登录未知租户", func(t *testing.T) {
		t.Parallel()
		e := newAuthEnv(t)
		e.recordLogs()
		e.unknownTenant("ghost")
		e.snapshot(uuid.Nil, nil, nil)
		_, ok := tracedTenant(t, func(ctx context.Context) {
			_, err := e.uc().Login(ctx, authInput(func(in *biz.LoginInput) { in.TenantCode = "ghost" }))
			require.ErrorIs(t, err, biz.ErrLoginFailed)
		})
		assert.False(t, ok)
	})
	t.Run("刷新", func(t *testing.T) {
		t.Parallel()
		e := newAuthEnv(t)
		s := authRefreshSession(tenantA)
		e.refreshPrecheck(s)
		e.refreshRows(authRefreshRows{tenant: authTenant(), user: authUser(tenantA), session: s, policy: authPolicy(nil)})
		var rot authRotation
		e.refreshRotated(tenantA, &rot)
		e.refreshClaims(tenantA)
		tid, ok := tracedTenant(t, func(ctx context.Context) {
			_, err := e.uc().Refresh(ctx, authRefreshRaw(t, tenantA, authRefreshCur), authTrusted)
			require.NoError(t, err)
		})
		assert.True(t, ok)
		assert.Equal(t, tenantA.String(), tid)
	})
}
