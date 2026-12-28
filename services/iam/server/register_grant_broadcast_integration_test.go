//go:build integration

package server

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/mq"
)

// 在真实强读返回后、调用方接纳结果前提交撤权并投递同事务的 outbox。
type grantITIntercept struct {
	grpc.ClientConnInterface
	afterRead func()
}

func (c *grantITIntercept) Invoke(ctx context.Context, method string, in, out any, opts ...grpc.CallOption) error {
	if err := c.ClientConnInterface.Invoke(ctx, method, in, out, opts...); err != nil {
		return err
	}
	if c.afterRead != nil {
		c.afterRead()
	}
	return nil
}

func TestGrantRevocationBroadcast(t *testing.T) {
	x := newGrantITEnv(t)
	other := newAppITEnv(t, x.e, "standard")
	platform := newTenantITEnv(t, x.e)
	plan := func(t *testing.T, code string) {
		t.Helper()
		_, err := platform.tenants.UpdateTenant(platform.operator(t), &iamv1.UpdateTenantRequest{
			Tenant: &iamv1.Tenant{Name: "tenants/" + x.tenant.String(), Plan: "plans/" + code},
		})
		require.NoError(t, err)
	}
	for _, tc := range []struct {
		name   string
		revoke func(*testing.T, string)
	}{
		{"disable", func(t *testing.T, user string) {
			_, err := x.users.DisableUser(x.padm, &iamv1.DisableUserRequest{Name: user})
			require.NoError(t, err)
		}},
		{"delete", func(t *testing.T, user string) {
			_, err := x.users.DeleteUser(x.padm, &iamv1.DeleteUserRequest{Name: user})
			require.NoError(t, err)
		}},
		{"downgrade", func(t *testing.T, _ string) {
			plan(t, "standard")
			plan(t, "enterprise")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "downgrade" {
				plan(t, "enterprise")
			}
			user := x.user(t, "grant-"+tc.name, x.d1)
			_, err := x.users.AssignUserRoles(x.padm, &iamv1.AssignUserRolesRequest{Name: user, Roles: []string{x.lowRole}})
			require.NoError(t, err)
			check := grantITUser(t, 1, user, "device:device:read")
			first := x.review(t, "rule", check)
			require.True(t, first.GetResults()[0].GetAllowed())
			check.ExpectedEpochs = grantITEpochs(first)
			x.assertLeaseRevocation(t, other, check, first.GetPv(), func() { tc.revoke(t, user) })
			current := x.review(t, "rule", check)
			require.False(t, current.GetResults()[0].GetAllowed())
			if tc.name == "downgrade" {
				require.Equal(t, first.GetGrantEpoch()+1, current.GetGrantEpoch())
				check.ExpectedEpochs = nil
				require.True(t, x.review(t, "rule", check).GetResults()[0].GetAllowed())
			}
		})
	}
}

func (x *grantITEnv) assertLeaseRevocation(t *testing.T, other *appITEnv, check *iamv1.GrantCheck, pv int64, revoke func()) {
	t.Helper()
	conn := &grantITIntercept{ClientConnInterface: x.e.conn}
	leases := iamclient.NewGrantLeases(iamclient.New(conn), clock.NewFake(clock.Real().Now()))
	self := grantITUser(t, 1, other.owner)
	self.Purpose = iamv1.GrantPurpose_GRANT_PURPOSE_SELF_ADDRESS_VERIFY
	_, unaffected, err := leases.Check(x.service(t, "notify"), &iamv1.BatchCheckGrantsRequest{
		TenantId: other.tenant.String(), Checks: []*iamv1.GrantCheck{self},
	})
	require.NoError(t, err)
	require.True(t, unaffected.CanDispatch())
	req := &iamv1.BatchCheckGrantsRequest{TenantId: x.tenant.String(), Checks: []*iamv1.GrantCheck{check}}
	_, held, err := leases.Check(x.service(t, "rule"), req)
	require.NoError(t, err)
	require.True(t, held.CanDispatch())
	n := x.outboxRows(t)
	conn.afterRead = func() {
		revoke()
		require.True(t, held.CanDispatch(), "广播前本地尚未观测失效")
		x.deliverGrantBroadcast(t, leases, n, pv)
		require.False(t, held.Valid())
		require.False(t, held.CanDispatch())
	}
	got, late, err := leases.Check(x.service(t, "rule"), req)
	require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err), "同一次强读的旧响应必须作废")
	assert.Nil(t, got)
	assert.False(t, late.Valid())
	assert.True(t, unaffected.CanDispatch(), "其他租户的许可独立")
}

func (x *grantITEnv) deliverGrantBroadcast(t *testing.T, leases *iamclient.GrantLeases, offset int, pv int64) {
	t.Helper()
	var rows []struct {
		Subject, CEType string
		Payload         []byte
	}
	require.NoError(t, x.e.db.App.Conn(t.Context()).Raw(`SELECT subject, ce_type, payload FROM mq_outbox
 WHERE tenant_id = ? ORDER BY id OFFSET ?`, x.tenant, offset).Scan(&rows).Error)
	var deliveries int
	for _, row := range rows {
		require.NotEqual(t, "dom.iam.token.revoked", row.Subject)
		require.NotEqual(t, iamclient.SubjectAppChanged, row.Subject)
		if row.Subject != iamclient.SubjectPermissionChanged {
			continue
		}
		ev := &eventv1.DomainEvent{}
		require.NoError(t, proto.Unmarshal(row.Payload, ev))
		change := &iamv1.PermissionChangedPayload{}
		require.NoError(t, ev.GetPayload().UnmarshalTo(change))
		require.Equal(t, iamv1.PermissionChangedPayload_REASON_GRANT_EPOCH_CHANGED, change.GetReason())
		require.Equal(t, pv+1, change.GetPermVersion())
		require.Empty(t, change.GetRoleCodes())
		msg := &mq.Message{Subject: row.Subject, Data: row.Payload, Header: map[string][]string{
			mq.HeaderType: {row.CEType}, mq.HeaderTenant: {x.tenant.String()},
		}}
		for _, h := range leases.Handlers() {
			if h.Subject() == row.Subject {
				require.NoError(t, h.Handle(t.Context(), msg))
				deliveries++
			}
		}
	}
	require.Equal(t, 1, deliveries)
}

// 注入只针对权限广播的写失败。撤权、代次、审计和其他事件必须与该广播一起回滚。
func TestGrantBroadcastFailureRollsBack(t *testing.T) {
	x := newGrantITEnv(t)
	platform := newTenantITEnv(t, x.e)
	item := grantITUser(t, 1, x.owner)
	item.Purpose = iamv1.GrantPurpose_GRANT_PURPOSE_SELF_ADDRESS_VERIFY
	initial := x.review(t, "notify", item)
	require.True(t, initial.GetResults()[0].GetAllowed())
	item.ExpectedEpochs = grantITEpochs(initial)
	n := x.outboxRows(t)
	require.NoError(t, x.e.db.Migrator.Gorm().WithContext(t.Context()).Exec(`ALTER TABLE mq_outbox
 ADD CONSTRAINT ck_test_reject_permission CHECK (subject <> 'dom.iam.permission.changed') NOT VALID`).Error)
	_, err := x.users.DisableUser(x.padm, &iamv1.DisableUserRequest{Name: x.owner})
	require.Error(t, err)
	_, err = x.users.DeleteUser(x.padm, &iamv1.DeleteUserRequest{Name: x.owner})
	require.Error(t, err)
	_, err = platform.tenants.UpdateTenant(platform.operator(t), &iamv1.UpdateTenantRequest{
		Tenant: &iamv1.Tenant{Name: "tenants/" + x.tenant.String(), Plan: "plans/basic"},
	})
	require.Error(t, err)
	current := x.review(t, "notify", item)
	require.True(t, current.GetResults()[0].GetAllowed())
	assert.Equal(t, initial.GetTenantRevision(), current.GetTenantRevision())
	assert.Equal(t, initial.GetPv(), current.GetPv())
	assert.Equal(t, n, x.outboxRows(t))
}
