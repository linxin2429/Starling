package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/biz/mock"
)

func TestDelegationAuditMiddleware(t *testing.T) {
	t.Parallel()
	delegated := &principal.Principal{
		Type: principal.TypeUser, ID: "u1", TenantID: evTenant.String(),
		HomeTenantID: "00000000-0000-7000-8000-000000000001", SessionID: "s1",
	}
	readRoute := biz.Route{Method: "GET", Template: "/api/v1/{name=users/*}", RPC: "/iot.iam.v1.UserService/GetUser"}
	okBackend := func(w http.ResponseWriter, _ *http.Request, _ map[string]string) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"name":"users/abc"}`))
		w.WriteHeader(http.StatusTeapot) // 第二次 WriteHeader 不生效
	}
	failBackend := func(w http.ResponseWriter, r *http.Request, _ map[string]string) {
		httpx.ErrorWriter{}.Write(w, r, errorx.NotFound("USER_NOT_FOUND", "用户不存在").WithDomain("iam.iot"))
	}
	cases := []struct {
		name       string
		res        *AuthResult
		backend    func(w http.ResponseWriter, r *http.Request, params map[string]string)
		publishErr error
		published  bool
		wantStatus int
		wantBody   string
		check      func(t *testing.T, rec biz.DelegationAuditRecord)
	}{
		{name: "没有认证结果直接放行", backend: okBackend, wantStatus: http.StatusOK, wantBody: "users/abc"},
		{name: "非代租户直接放行", res: &AuthResult{
			Principal: &principal.Principal{TenantID: evTenant.String()},
			Route:     readRoute,
		}, backend: okBackend, wantStatus: http.StatusOK},
		{
			name: "后端审计的方法直接放行", res: &AuthResult{Principal: delegated, Route: biz.Route{Audit: true}},
			backend: okBackend, wantStatus: http.StatusOK,
		},
		{
			name: "发布成功后写回", res: &AuthResult{Principal: delegated, Route: readRoute}, backend: okBackend,
			published: true, wantStatus: http.StatusOK, wantBody: "users/abc",
			check: func(t *testing.T, rec biz.DelegationAuditRecord) {
				assert.True(t, rec.Succeeded)
				assert.Equal(t, "users/abc", rec.ResourceName)
				assert.Equal(t, "req-1", rec.RequestID)
				assert.Equal(t, "198.51.100.7", rec.ClientIP)
			},
		},
		{
			name: "后端失败同样审计", res: &AuthResult{Principal: delegated, Route: readRoute}, backend: failBackend,
			published: true, wantStatus: http.StatusNotFound, wantBody: "USER_NOT_FOUND",
			check: func(t *testing.T, rec biz.DelegationAuditRecord) {
				assert.False(t, rec.Succeeded)
				assert.Equal(t, "USER_NOT_FOUND", rec.ErrorReason)
			},
		},
		{
			name: "发布失败丢弃后端响应", res: &AuthResult{Principal: delegated, Route: readRoute}, backend: okBackend,
			published: true, publishErr: errors.New("NATS 不可用"), wantStatus: http.StatusServiceUnavailable,
			wantBody: "UNAVAILABLE",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			pub := mock.NewMockAuditPublisher(gomock.NewController(t))
			if c.published {
				pub.EXPECT().PublishDelegationAudit(gomock.Any(), gomock.Any()).
					DoAndReturn(func(ctx context.Context, rec biz.DelegationAuditRecord) error {
						_, ok := ctx.Deadline()
						assert.True(t, ok, "发布有超时")
						if c.check != nil {
							c.check(t, rec)
						}
						return c.publishErr
					})
			}
			auditor, err := biz.NewDelegationAuditor(pub, nopMetrics{}, clock.NewFake(evNow))
			require.NoError(t, err)
			mw, err := NewDelegationAudit(auditor, httpx.ErrorWriter{}, time.Second,
				slog.New(slog.NewTextHandler(io.Discard, nil)))
			require.NoError(t, err)

			r := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/users/abc", http.NoBody)
			ctx := grpcx.WithClientInfo(r.Context(), grpcx.ClientInfo{IP: "198.51.100.7", Trusted: true})
			if c.res != nil {
				ctx = WithAuthResult(ctx, *c.res)
			}
			w := httptest.NewRecorder()
			var handler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mw.Middleware(c.backend)(w, r, map[string]string{"name": "users/abc"})
			})
			handler = httpx.Chain(handler, httpx.RequestID())
			r = r.WithContext(ctx)
			r.Header.Set(httpx.HeaderRequestID, "req-1")
			handler.ServeHTTP(w, r)
			assert.Equal(t, c.wantStatus, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), c.wantBody)
			if c.wantStatus == http.StatusOK {
				assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
			}
		})
	}
	_, err := NewDelegationAudit(nil, httpx.ErrorWriter{}, time.Second, slog.Default())
	require.Error(t, err)
}

func TestPublishContext(t *testing.T) {
	t.Parallel()
	// 客户端断开（请求 ctx 已取消）不取消审计发布；截止时间取请求截止时间与发布超时的较小者
	dl := time.Now().Add(time.Hour)
	parent, cancelParent := context.WithDeadline(context.Background(), dl)
	cancelParent()
	ctx, cancel := publishContext(parent, time.Minute)
	defer cancel()
	require.NoError(t, ctx.Err())
	got, ok := ctx.Deadline()
	require.True(t, ok)
	assert.WithinDuration(t, time.Now().Add(time.Minute), got, 10*time.Second)

	near := time.Now().Add(time.Second)
	parent, cancelParent = context.WithDeadline(context.Background(), near)
	defer cancelParent()
	ctx2, cancel2 := publishContext(parent, time.Minute)
	defer cancel2()
	got, _ = ctx2.Deadline()
	assert.Equal(t, near, got, "请求剩余截止时间更短时取它")

	ctx3, cancel3 := publishContext(context.Background(), time.Minute)
	defer cancel3()
	_, ok = ctx3.Deadline()
	assert.True(t, ok)
}
