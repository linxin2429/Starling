package iamclient

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
)

const (
	grantUser = "0190f3c2-7a4b-7c3d-8e5f-000000000100"
	grantApp  = "0190f3c2-7a4b-7c3d-8e5f-000000000200"
	grantKey  = "0190f3c2-7a4b-7c3d-8e5f-000000000300"
	grantPerm = iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS
	grantSelf = iamv1.GrantPurpose_GRANT_PURPOSE_SELF_ADDRESS_VERIFY
)

type checkRPC struct {
	iamv1.InternalServiceClient
	grant      *iamv1.BatchCheckGrantsResponse
	recipients *iamv1.ResolveNotificationRecipientsResponse
	err        error
	hook       func()
}

func (c *checkRPC) call(ctx context.Context) error {
	if _, ok := principal.Token(ctx); ok {
		return errors.New("不应透传上游令牌")
	}
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("缺少截止时刻")
	}
	if c.hook != nil {
		c.hook()
	}
	return c.err
}

func (c *checkRPC) BatchCheckGrants(ctx context.Context, _ *iamv1.BatchCheckGrantsRequest,
	_ ...grpc.CallOption,
) (*iamv1.BatchCheckGrantsResponse, error) {
	return c.grant, c.call(ctx)
}

func (c *checkRPC) ResolveNotificationRecipients(ctx context.Context, _ *iamv1.ResolveNotificationRecipientsRequest,
	_ ...grpc.CallOption,
) (*iamv1.ResolveNotificationRecipientsResponse, error) {
	return c.recipients, c.call(ctx)
}

func newGrantBatch() (*iamv1.BatchCheckGrantsRequest, *iamv1.BatchCheckGrantsResponse, *clock.Fake) {
	clk := clock.NewFake(time.Date(2026, 12, 7, 11, 2, 3, 0, time.UTC))
	req := &iamv1.BatchCheckGrantsRequest{
		TenantId: tenantA,
		Checks: []*iamv1.GrantCheck{
			{
				CheckId: 72, AuthorizerId: grantUser, PrincipalType: commonv1.PrincipalType_PRINCIPAL_TYPE_USER,
				Purpose: grantPerm, RequiredPermissions: []string{"rule:rule:publish"},
				ExpectedEpochs: &iamv1.GrantEpochs{TenantEpoch: 3, PrincipalEpoch: 4, GrantEpoch: 5},
			},
			{
				CheckId: 19, AuthorizerId: grantApp, PrincipalType: commonv1.PrincipalType_PRINCIPAL_TYPE_APP,
				AccessKeyRef: grantKey, AppRevision: 12,
				Purpose: grantPerm, RequiredPermissions: []string{"rule:subscriptionGroup:pull"},
			},
		},
	}
	resp := &iamv1.BatchCheckGrantsResponse{
		TenantId: tenantA, TenantEpoch: 3, GrantEpoch: 5, Enabled: true,
		TenantRevision: 1, Pv: 4, OrgTreeVersion: 18, CheckTime: timestamppb.New(clk.Now()),
		Results: []*iamv1.GrantResult{
			{
				CheckId: 72, Purpose: grantPerm, Allowed: true, PrincipalEpoch: 4, Uv: 9,
				Scope: iamv1.DataScope_DATA_SCOPE_ALL,
			},
			{
				CheckId: 19, Purpose: grantPerm, Allowed: true, PrincipalEpoch: 6, Uv: 16, AppRevision: 12,
				Scope: iamv1.DataScope_DATA_SCOPE_CUSTOM, DepartmentIds: []string{deptA},
			},
		},
	}
	return req, resp, clk
}

func TestBatchCheckGrantsRejectsAmbiguousResults(t *testing.T) {
	t.Parallel()
	cases := map[string]func(*iamv1.BatchCheckGrantsResponse){
		"跨租户":   func(r *iamv1.BatchCheckGrantsResponse) { r.TenantId = deptA },
		"停租":    func(r *iamv1.BatchCheckGrantsResponse) { r.Enabled = false },
		"缺版本":   func(r *iamv1.BatchCheckGrantsResponse) { r.Pv = 0 },
		"缺时刻":   func(r *iamv1.BatchCheckGrantsResponse) { r.CheckTime = nil },
		"主体换代":  func(r *iamv1.BatchCheckGrantsResponse) { r.Results[0].PrincipalEpoch++ },
		"共享换代":  func(r *iamv1.BatchCheckGrantsResponse) { r.GrantEpoch++ },
		"租户换代":  func(r *iamv1.BatchCheckGrantsResponse) { r.TenantEpoch++ },
		"缺项":    func(r *iamv1.BatchCheckGrantsResponse) { r.Results = r.Results[:1] },
		"重复":    func(r *iamv1.BatchCheckGrantsResponse) { r.Results[0] = r.Results[1] },
		"乱序":    func(r *iamv1.BatchCheckGrantsResponse) { r.Results[0], r.Results[1] = r.Results[1], r.Results[0] },
		"用途":    func(r *iamv1.BatchCheckGrantsResponse) { r.Results[0].Purpose = grantSelf },
		"密钥":    func(r *iamv1.BatchCheckGrantsResponse) { r.Results[1].ExpireTime = r.CheckTime },
		"修订":    func(r *iamv1.BatchCheckGrantsResponse) { r.Results[1].AppRevision++ },
		"范围缺失":  func(r *iamv1.BatchCheckGrantsResponse) { r.Results[0].Scope = 0 },
		"错附部门":  func(r *iamv1.BatchCheckGrantsResponse) { r.Results[0].DepartmentIds = []string{deptA} },
		"越界部门":  func(r *iamv1.BatchCheckGrantsResponse) { r.Results[1].DepartmentIds = make([]string, 51) },
		"重复部门":  func(r *iamv1.BatchCheckGrantsResponse) { r.Results[1].DepartmentIds = []string{deptA, deptA} },
		"越权带范围": func(r *iamv1.BatchCheckGrantsResponse) { r.Results[0].Allowed = false },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			req, resp, clk := newGrantBatch()
			change(resp)
			c := Client{clk: clk, rpc: &checkRPC{grant: resp}}
			result, err := c.BatchCheckGrants(t.Context(), req)
			require.Nil(t, result)
			require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
		})
	}
}

func TestGrantRequests(t *testing.T) {
	t.Parallel()
	cases := map[string]func(*iamv1.BatchCheckGrantsRequest){
		"混用本人": func(r *iamv1.BatchCheckGrantsRequest) { r.Checks[0].Purpose = grantSelf },
		"普通空集": func(r *iamv1.BatchCheckGrantsRequest) { r.Checks[0].RequiredPermissions = nil },
		"通配权限": func(r *iamv1.BatchCheckGrantsRequest) { r.Checks[0].RequiredPermissions = []string{"rule:*:*"} },
		"缺少密钥": func(r *iamv1.BatchCheckGrantsRequest) { r.Checks[1].AccessKeyRef = "" },
		"修订缺失": func(r *iamv1.BatchCheckGrantsRequest) { r.Checks[1].AppRevision = 0 },
		"部分代次": func(r *iamv1.BatchCheckGrantsRequest) { r.Checks[0].ExpectedEpochs.GrantEpoch = 0 },
		"编号重复": func(r *iamv1.BatchCheckGrantsRequest) { r.Checks[0].CheckId = 19 },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			req, _, _ := newGrantBatch()
			change(req)
			c := Client{}
			_, err := c.BatchCheckGrants(t.Context(), req)
			require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
		})
	}
}

func TestSelfAddressGrant(t *testing.T) {
	t.Parallel()
	req, resp, clk := newGrantBatch()
	req.Checks = req.Checks[:1]
	resp.Results = resp.Results[:1]
	req.Checks[0].Purpose, req.Checks[0].RequiredPermissions = grantSelf, nil
	resp.Results[0].Purpose = grantSelf
	c := Client{clk: clk, rpc: &checkRPC{grant: resp}}
	_, err := c.BatchCheckGrants(t.Context(), req)
	require.Error(t, err, "本人挑战不得返回全部权限范围")
	resp.Results[0].Scope = iamv1.DataScope_DATA_SCOPE_SELF
	r, err := c.BatchCheckGrants(principal.WithToken(t.Context(), "user"), req)
	require.NoError(t, err)
	require.True(t, r.GetResults()[0].GetAllowed())
}

func TestLeaseDeadlines(t *testing.T) {
	t.Parallel()
	req, resp, clk := newGrantBatch()
	rpc := &checkRPC{grant: resp}
	c := Client{clk: clk, rpc: rpc}
	g := NewGrantLeases(&c, clk)
	rpc.hook = func() { clk.Advance(800 * time.Millisecond) }
	_, lease, err := g.Check(t.Context(), req)
	require.NoError(t, err)
	require.True(t, lease.CanDispatch())
	clk.Advance(200 * time.Millisecond)
	require.False(t, lease.CanDispatch(), "时限从发起时计算")
	require.True(t, lease.Valid())
	clk.Advance(4 * time.Second)
	require.False(t, lease.Valid())

	rpc.hook = nil
	resp.Results[1].ExpireTime = timestamppb.New(clk.Now().Add(300 * time.Millisecond))
	_, lease, err = g.Check(t.Context(), req)
	require.NoError(t, err)
	require.True(t, lease.Valid())
	clk.Advance(300 * time.Millisecond)
	require.False(t, lease.CanDispatch())
	require.False(t, lease.Valid())

	resp.Results[1] = &iamv1.GrantResult{CheckId: 19, Purpose: grantPerm}
	got, denied, err := g.Check(t.Context(), req)
	require.NoError(t, err)
	require.False(t, got.GetResults()[1].GetAllowed())
	require.False(t, denied.Valid())

	rpc.err = context.DeadlineExceeded
	_, failed, err := g.Check(t.Context(), req)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.False(t, failed.Valid())
	rpc.err = nil
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = c.BatchCheckGrants(ctx, req)
	require.ErrorIs(t, err, context.Canceled)
}

func TestResourceGrantBroadcastPreservesLeases(t *testing.T) {
	t.Parallel()
	req, resp, clk := newGrantBatch()
	rpc := &checkRPC{grant: resp}
	leases := NewGrantLeases(&Client{clk: clk, rpc: rpc}, clk)
	var handler Handler
	for _, h := range leases.Handlers() {
		if h.Subject() == SubjectPermissionChanged {
			handler = h
		}
	}
	require.NotNil(t, handler)
	message := func(reason iamv1.PermissionChangedPayload_Reason) *mq.Message {
		payload, err := anypb.New(&iamv1.PermissionChangedPayload{Reason: reason, ResourceGrantVersion: 7})
		require.NoError(t, err)
		data, err := proto.Marshal(&eventv1.DomainEvent{TenantId: tenantA, Payload: payload})
		require.NoError(t, err)
		return &mq.Message{
			Subject: SubjectPermissionChanged, Data: data,
			Header: nats.Header{mq.HeaderType: {TypePermissionChanged}, mq.HeaderTenant: {tenantA}},
		}
	}
	ctx := t.Context()
	_, active, err := leases.Check(ctx, req)
	require.NoError(t, err)
	changed := message(iamv1.PermissionChangedPayload_REASON_RESOURCE_GRANT_CHANGED)
	rpc.hook = func() { require.ErrorIs(t, handler.Handle(ctx, changed), errIgnored) }
	_, renewed, err := leases.Check(ctx, req)
	require.NoError(t, err)
	assert.True(t, active.Valid())
	assert.True(t, renewed.CanDispatch())

	// 同样带有资源授权版本的角色撤销仍须中断租约。
	require.NoError(t, handler.Handle(ctx, message(iamv1.PermissionChangedPayload_REASON_ROLE_DELETED)))
	assert.False(t, active.Valid())
	assert.False(t, renewed.Valid())
	rpc.hook = nil
	_, next, err := leases.Check(ctx, req)
	require.NoError(t, err)
	changed.Header.Set(mq.HeaderTenant, deptA)
	require.Error(t, handler.Handle(ctx, changed))
	assert.False(t, next.Valid(), "事件租户不一致仍须清空租约")
}

func TestGrantLeaseBroadcasts(t *testing.T) {
	t.Parallel()
	req, resp, clk := newGrantBatch()
	rpc := &checkRPC{grant: resp}
	g := NewGrantLeases(&Client{clk: clk, rpc: rpc}, clk)
	handlers := g.Handlers()
	require.Len(t, handlers, 4)
	for _, h := range handlers {
		t.Run(h.Subject(), func(t *testing.T) {
			message := func(tenant string) *mq.Message {
				v, ok := h.(grantInvalidator)
				require.True(t, ok)
				payload, err := anypb.New(v.payload())
				require.NoError(t, err)
				b, err := proto.Marshal(&eventv1.DomainEvent{TenantId: tenant, Payload: payload})
				require.NoError(t, err)
				return &mq.Message{
					Subject: h.Subject(), Data: b,
					Header: nats.Header{mq.HeaderType: {v.eventType}, mq.HeaderTenant: {tenant}},
				}
			}
			_, lease, err := g.Check(t.Context(), req)
			require.NoError(t, err)
			require.NoError(t, h.Handle(t.Context(), message(deptA)))
			assert.True(t, lease.Valid(), "另一租户不受牵连")
			require.NoError(t, h.Handle(t.Context(), message(tenantA)))
			assert.False(t, lease.Valid())
			rpc.hook = h.Reset
			_, late, err := g.Check(t.Context(), req)
			require.Error(t, err, "重连时丢弃在途响应")
			require.False(t, late.Valid())
			rpc.hook = nil
			_, fresh, err := g.Check(t.Context(), req)
			require.NoError(t, err)
			require.True(t, fresh.Valid())
			require.Error(t, h.Handle(t.Context(), &mq.Message{}))
			require.False(t, fresh.Valid())
		})
	}
}

func TestGrantOverloadIsTenantScoped(t *testing.T) {
	t.Parallel()
	req, resp, clk := newGrantBatch()
	calls := 0
	rpc := &checkRPC{grant: resp, hook: func() { calls++ }}
	client := &Client{clk: clk, rpc: rpc}
	check := func(want errorx.Code, wantCalls int) {
		t.Helper()
		_, err := client.BatchCheckGrants(t.Context(), req)
		assert.Equal(t, want, errorx.CodeOf(err))
		assert.Equal(t, wantCalls, calls)
	}
	rpc.err = errorx.ResourceExhausted(errorx.ReasonRateLimited, "繁忙")
	check(errorx.CodeResourceExhausted, 1)
	rpc.err = nil
	check(errorx.CodeResourceExhausted, 1)
	req.TenantId, resp.TenantId = deptA, deptA
	check(errorx.CodeOK, 2)
	req.TenantId, resp.TenantId = tenantA, tenantA
	rpc.err = errorx.ResourceExhausted(errorx.ReasonRateLimited, "繁忙")
	for i, wait := range []time.Duration{100, 200, 400, 800, 1000, 1000} {
		clk.Advance(wait*time.Millisecond - 1)
		check(errorx.CodeResourceExhausted, 2+i)
		clk.Advance(1)
		check(errorx.CodeResourceExhausted, 3+i)
	}
	clk.Advance(time.Second)
	rpc.err = nil
	check(errorx.CodeOK, 9)
	assert.Empty(t, client.grants.busy)
	rpc.err = errorx.ResourceExhausted(errorx.ReasonRateLimited, "繁忙")
	check(errorx.CodeResourceExhausted, 10)
	clk.Advance(10 * time.Second)
	req.TenantId, resp.TenantId = deptA, deptA
	check(errorx.CodeResourceExhausted, 11)
	assert.NotContains(t, client.grants.busy, tenantA)
}

func TestGrantChecksRequireOneSubjectSnapshot(t *testing.T) {
	t.Parallel()
	req, resp, clk := newGrantBatch()
	req.Checks[1] = proto.CloneOf(req.Checks[0])
	req.Checks[1].CheckId = 19
	req.Checks[1].ExpectedEpochs = nil
	req.Checks[1].RequiredPermissions = []string{"rule:rule:read"}
	resp.Results[1] = proto.CloneOf(resp.Results[0])
	resp.Results[1].CheckId = 19
	rpc := &checkRPC{grant: resp}
	client := Client{clk: clk, rpc: rpc}
	_, err := client.BatchCheckGrants(t.Context(), req)
	require.NoError(t, err)
	for _, change := range []func(*iamv1.GrantResult){
		func(r *iamv1.GrantResult) { r.PrincipalEpoch++ },
		func(r *iamv1.GrantResult) { r.Uv++ },
		func(r *iamv1.GrantResult) { r.Scope = iamv1.DataScope_DATA_SCOPE_SELF },
	} {
		rpc.grant = proto.CloneOf(resp)
		change(rpc.grant.Results[1])
		_, err = client.BatchCheckGrants(t.Context(), req)
		assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	}
	rpc.grant = proto.CloneOf(resp)
	rpc.grant.Results[1] = &iamv1.GrantResult{CheckId: 19, Purpose: grantPerm}
	leases := NewGrantLeases(&client, clk)
	rpc.hook = leases.Handlers()[0].Reset
	got, lease, err := leases.Check(t.Context(), req)
	require.Error(t, err, "失效前出发的旧拒绝响应也不能用来判定当前状态")
	assert.Nil(t, got)
	assert.False(t, lease.Valid())
}
