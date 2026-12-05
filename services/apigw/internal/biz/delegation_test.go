package biz_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/biz/mock"
)

func TestDelegate(t *testing.T) {
	t.Parallel()
	p := &principal.Principal{
		Type: principal.TypeUser, ID: "u1", Name: "平台管理员", TenantID: homeTenant.String(), PlatformAdmin: true,
		Roles: []string{"platform_super_admin"}, DataScope: principal.ScopeSelf, OrgIDs: []string{"o1"},
		SessionID: "s1", PermVersion: 9,
	}
	got := biz.Delegate(p, targetTenant)
	assert.Equal(t, &principal.Principal{
		Type: principal.TypeUser, ID: "u1", Name: "平台管理员", TenantID: targetTenant.String(),
		HomeTenantID: homeTenant.String(), PlatformAdmin: true, Roles: []string{}, DataScope: principal.ScopeAll,
		SessionID: "s1",
	}, got)
	assert.Equal(t, homeTenant.String(), p.TenantID, "不修改原主体")
}

func TestNeedsDelegationAudit(t *testing.T) {
	t.Parallel()
	delegated := &principal.Principal{TenantID: targetTenant.String(), HomeTenantID: homeTenant.String()}
	plain := &principal.Principal{TenantID: homeTenant.String()}
	assert.True(t, biz.NeedsDelegationAudit(delegated, biz.Route{Audit: false}))
	assert.False(t, biz.NeedsDelegationAudit(delegated, biz.Route{Audit: true}), "后端审计的方法不重复写")
	assert.False(t, biz.NeedsDelegationAudit(plain, biz.Route{Audit: false}))
	assert.False(t, biz.NeedsDelegationAudit(nil, biz.Route{}))
}

func delegatedAccess() biz.DelegatedAccess {
	return biz.DelegatedAccess{
		Principal: &principal.Principal{
			Type: principal.TypeUser, ID: "u1", TenantID: targetTenant.String(), HomeTenantID: homeTenant.String(),
			SessionID: "s1",
		},
		Route: biz.Route{
			Method: "GET", Template: "/api/v1/{name=users/*}", RPC: "/iot.iam.v1.UserService/GetUser",
			Permission: "iam:user:read",
		},
		PathParams: map[string]string{"name": "users/abc"},
		Status:     200, RequestID: "req-1", TraceID: "0af7651916cd43dd8448eb211c80319c", ClientIP: "203.0.113.9",
	}
}

func TestDelegationAuditRecord(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(t0.Add(1234567 * time.Microsecond))
	a, err := biz.NewDelegationAuditor(mock.NewMockAuditPublisher(gomock.NewController(t)), newRecMetrics(), clk)
	require.NoError(t, err)

	rec, err := a.Record(delegatedAccess())
	require.NoError(t, err)
	occur := t0.Add(1234 * time.Millisecond)
	assert.Equal(t, occur, rec.OccurTime, "毫秒精度")
	ts, ok := idgen.Timestamp(rec.ID)
	require.True(t, ok, "UUIDv7")
	assert.Equal(t, occur, ts.UTC(), "ID 与发生时间取同一次时钟读数")
	assert.Equal(t, biz.DelegationAuditRecord{
		ID: rec.ID, OccurTime: occur, TenantID: targetTenant, ActorID: "u1", ActorTenantID: homeTenant.String(),
		SessionID: "s1", Method: "/iot.iam.v1.UserService/GetUser", Permission: "iam:user:read",
		Action: biz.DelegationAuditAction, ResourceType: "/api/v1/{name=users/*}", ResourceName: "users/abc",
		Succeeded: true, RequestID: "req-1", TraceID: "0af7651916cd43dd8448eb211c80319c", ClientIP: "203.0.113.9",
	}, rec)

	cases := []struct {
		name   string
		mutate func(acc *biz.DelegatedAccess)
		check  func(t *testing.T, rec biz.DelegationAuditRecord)
	}{
		{
			"失败带 reason", func(acc *biz.DelegatedAccess) { acc.Status, acc.ErrorReason = 404, "USER_NOT_FOUND" },
			func(t *testing.T, rec biz.DelegationAuditRecord) {
				assert.False(t, rec.Succeeded)
				assert.Equal(t, "USER_NOT_FOUND", rec.ErrorReason)
			},
		},
		{
			"成功时忽略 reason", func(acc *biz.DelegatedAccess) { acc.ErrorReason = "X" },
			func(t *testing.T, rec biz.DelegationAuditRecord) { assert.Empty(t, rec.ErrorReason) },
		},
		{"多个路径变量按名排序", func(acc *biz.DelegatedAccess) {
			acc.PathParams = map[string]string{"parent": "users/u", "b": "x"}
		}, func(t *testing.T, rec biz.DelegationAuditRecord) {
			assert.Equal(t, "b=x&parent=users/u", rec.ResourceName)
		}},
		{
			"没有路径变量", func(acc *biz.DelegatedAccess) { acc.PathParams = nil },
			func(t *testing.T, rec biz.DelegationAuditRecord) { assert.Empty(t, rec.ResourceName) },
		},
		{"超长截断", func(acc *biz.DelegatedAccess) {
			acc.Route.Template = "/" + strings.Repeat("模", 200)
			acc.PathParams = map[string]string{"name": strings.Repeat("a", 600)}
		}, func(t *testing.T, rec biz.DelegationAuditRecord) {
			assert.Len(t, []rune(rec.ResourceType), 128)
			assert.Len(t, rec.ResourceName, 512)
		}},
		{"路径变量含非法 UTF-8", func(acc *biz.DelegatedAccess) {
			acc.PathParams = map[string]string{"name": "users/\xff"}
		}, func(t *testing.T, rec biz.DelegationAuditRecord) {
			assert.True(t, utf8.ValidString(rec.ResourceName))
			assert.Equal(t, "users/�", rec.ResourceName)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			acc := delegatedAccess()
			c.mutate(&acc)
			rec, err := a.Record(acc)
			require.NoError(t, err)
			c.check(t, rec)
		})
	}
	acc := delegatedAccess()
	acc.Principal = &principal.Principal{TenantID: homeTenant.String()}
	_, err = a.Record(acc)
	require.Error(t, err, "不是代租户主体")
	acc = delegatedAccess()
	acc.Principal.TenantID = "t1"
	_, err = a.Record(acc)
	require.Error(t, err, "目标租户非法")
}

func TestDelegationAuditPublish(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	pub := mock.NewMockAuditPublisher(ctrl)
	m := newRecMetrics()
	a, err := biz.NewDelegationAuditor(pub, m, clock.NewFake(t0))
	require.NoError(t, err)
	ctx := context.Background()

	pub.EXPECT().PublishDelegationAudit(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, rec biz.DelegationAuditRecord) error {
			assert.Equal(t, targetTenant, rec.TenantID)
			return nil
		})
	require.NoError(t, a.Audit(ctx, delegatedAccess()))
	assert.Equal(t, 1, m.count("audit", "true"))

	pub.EXPECT().PublishDelegationAudit(gomock.Any(), gomock.Any()).Return(errors.New("NATS 不可用"))
	err = a.Audit(ctx, delegatedAccess())
	require.ErrorIs(t, err, biz.ErrDelegationAuditUnavailable)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	assert.Equal(t, 1, m.count("audit", "false"))

	acc := delegatedAccess()
	acc.Principal = nil
	require.ErrorIs(t, a.Audit(ctx, acc), biz.ErrDelegationAuditUnavailable, "记录构造失败同样 fail closed")
	assert.Equal(t, 2, m.count("audit", "false"))

	_, err = biz.NewDelegationAuditor(nil, m, clock.NewFake(t0))
	require.Error(t, err)
}
