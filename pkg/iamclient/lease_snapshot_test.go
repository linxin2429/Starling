package iamclient

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
)

type grantRaceRPC struct {
	*checkRPC
	delayed       *iamv1.BatchCheckGrantsRequest
	snapshot      *iamv1.BatchCheckGrantsResponse
	read, release chan struct{}
}

func (c *grantRaceRPC) BatchCheckGrants(ctx context.Context, req *iamv1.BatchCheckGrantsRequest,
	opts ...grpc.CallOption,
) (*iamv1.BatchCheckGrantsResponse, error) {
	if req != c.delayed {
		return c.checkRPC.BatchCheckGrants(ctx, req, opts...)
	}
	close(c.read)
	select {
	case <-c.release:
		return c.snapshot, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type leaseAttempt struct {
	response *iamv1.BatchCheckGrantsResponse
	lease    GrantLease
	err      error
}

// 放行已取到旧快照的 A 之前先在同一副本完成 B。这里始终不发送失效广播。
func (c *grantRaceRPC) overlap(t *testing.T, g *GrantLeases, second func()) {
	t.Helper()
	attempt := make(chan leaseAttempt, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		r, l, err := g.Check(ctx, c.delayed)
		attempt <- leaseAttempt{r, l, err}
	}()
	select {
	case <-c.read:
	case early := <-attempt:
		t.Fatalf("早到响应，未进入复核：%v", early.err)
	}
	second()
	close(c.release)
	late := <-attempt
	require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(late.err))
	assert.Nil(t, late.response)
	assert.False(t, late.lease.Valid())
	assert.False(t, late.lease.CanDispatch())
}

func TestGrantLeaseOutOfOrder(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                               string
		allSubjects, lateDeny, newApproval bool
	}{
		{name: "停租", allSubjects: true},
		{name: "共享撤回", allSubjects: true},
		{name: "主体换代", newApproval: true},
		{name: "同项拒绝"},
		{name: "首次请求拒绝"},
		{name: "旧拒绝迟到", lateDeny: true, newApproval: true},
		{name: "低代次拒绝迟到", lateDeny: true, newApproval: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, resp, clk := newGrantBatch()
			appReq, appResp := proto.CloneOf(req), proto.CloneOf(resp)
			appReq.Checks, appResp.Results = appReq.Checks[1:], appResp.Results[1:]
			req.Checks, resp.Results = req.Checks[:1], resp.Results[:1]
			rpc := &grantRaceRPC{
				checkRPC: &checkRPC{}, delayed: proto.CloneOf(req), snapshot: proto.CloneOf(resp),
				read: make(chan struct{}), release: make(chan struct{}),
			}
			leases := NewGrantLeases(&Client{clk: clk, rpc: rpc}, clk)
			allow := func(q *iamv1.BatchCheckGrantsRequest, r *iamv1.BatchCheckGrantsResponse) GrantLease {
				t.Helper()
				rpc.grant = r
				_, held, err := leases.Check(t.Context(), q)
				require.NoError(t, err)
				require.True(t, held.CanDispatch())
				return held
			}
			foreignReq, foreignResp := proto.CloneOf(req), proto.CloneOf(resp)
			foreignReq.TenantId, foreignResp.TenantId = deptA, deptA
			foreign := allow(foreignReq, foreignResp)
			app := allow(appReq, appResp)
			held := allow(req, resp)
			second, next := proto.CloneOf(req), proto.CloneOf(resp)
			deny := &iamv1.GrantResult{CheckId: 72, Purpose: grantPerm}
			if !tc.newApproval {
				next.Results[0] = deny
			}
			if tc.lateDeny {
				rpc.snapshot.Results[0] = deny
			}
			switch tc.name {
			case "停租":
				next.Enabled = false
				next.TenantEpoch++
			case "共享撤回":
				next.GrantEpoch++
			case "主体换代":
				second.Checks[0].ExpectedEpochs = nil
				next.Results[0].PrincipalEpoch++
			case "首次请求拒绝":
				second.Checks[0].ExpectedEpochs = nil
			case "低代次拒绝迟到":
				rpc.snapshot.GrantEpoch--
			}
			var fresh GrantLease
			rpc.overlap(t, leases, func() {
				clk.Advance(100 * time.Millisecond)
				rpc.grant = next
				got, lease, err := leases.Check(t.Context(), second)
				require.NoError(t, err)
				require.Equal(t, tc.newApproval, got.GetResults()[0].GetAllowed())
				require.Equal(t, tc.newApproval, lease.Valid())
				require.Equal(t, tc.lateDeny, held.CanDispatch(), "在 A 返回前即生效")
				fresh = lease
			})
			assert.Equal(t, tc.newApproval, fresh.CanDispatch())
			assert.Equal(t, tc.lateDeny, held.Valid())
			assert.Equal(t, !tc.allSubjects, app.CanDispatch(), "单个主体的撤销不影响另一个主体")
			assert.True(t, foreign.CanDispatch(), "同一主体 ID 的其他租户不受影响")
		})
	}
}

func TestGrantLeaseDenialScopeAndExpiry(t *testing.T) {
	t.Parallel()
	req, r, clk := newGrantBatch()
	req.Checks, r.Results = req.Checks[:1], r.Results[:1]
	req.Checks[0].RequiredPermissions = []string{"rule:rule:read", "rule:rule:publish"}
	rpc := &checkRPC{grant: r}
	leases := NewGrantLeases(&Client{clk: clk, rpc: rpc}, clk)
	_, held, err := leases.Check(t.Context(), req)
	require.NoError(t, err)
	denied := proto.CloneOf(r)
	denied.Results[0] = &iamv1.GrantResult{CheckId: 72, Purpose: grantPerm}
	rpc.grant = denied
	for _, change := range []func(*iamv1.GrantCheck){
		func(c *iamv1.GrantCheck) { c.RequiredPermissions = []string{"rule:rule:delete"} },
		func(c *iamv1.GrantCheck) { c.ExpectedEpochs.PrincipalEpoch-- },
		func(c *iamv1.GrantCheck) { c.ExpectedEpochs.PrincipalEpoch++ },
		func(c *iamv1.GrantCheck) { c.ExpectedEpochs.GrantEpoch-- },
		func(c *iamv1.GrantCheck) { c.ExpectedEpochs.TenantEpoch-- },
	} {
		other := proto.CloneOf(req)
		change(other.Checks[0])
		_, invalid, err := leases.Check(t.Context(), other)
		require.NoError(t, err)
		require.False(t, invalid.Valid())
		assert.True(t, held.CanDispatch(), "无关授权的拒绝不撤销该许可")
	}
	req.Checks[0].RequiredPermissions = []string{"rule:rule:publish", "rule:rule:read"}
	_, _, err = leases.Check(t.Context(), req)
	require.NoError(t, err)
	require.False(t, held.CanDispatch(), "同一集合排序差异不影响拒绝生效")
	clk.Advance(4 * time.Second)
	req.Checks[0].AuthorizerId = deptA
	rpc.grant = r
	_, another, err := leases.Check(t.Context(), req)
	require.NoError(t, err)
	clk.Advance(time.Second)
	_, _, err = leases.Check(t.Context(), req)
	require.NoError(t, err)
	require.True(t, another.Valid())
	gen := leases.active[tenantA]
	require.Len(t, gen.subjects, 1, "持续活跃的租户也清理无效主体")
	require.Len(t, gen.checks, 2)
	clk.Advance(GrantLifetime)
	req.TenantId, r.TenantId = deptA, deptA
	_, _, err = leases.Check(t.Context(), req)
	require.NoError(t, err)
	require.NotContains(t, leases.active, tenantA)
}

func TestGrantLeaseOverlappingApprovals(t *testing.T) {
	t.Parallel()
	req, r, clk := newGrantBatch()
	rpc := &checkRPC{grant: r}
	leases := NewGrantLeases(&Client{clk: clk, rpc: rpc}, clk)
	var newer GrantLease
	rpc.hook = func() {
		rpc.hook = nil
		clk.Advance(250 * time.Millisecond)
		_, renewed, err := leases.Check(t.Context(), req)
		require.NoError(t, err)
		newer = renewed
	}
	_, earlier, err := leases.Check(t.Context(), req)
	require.NoError(t, err)
	require.True(t, earlier.CanDispatch())
	require.True(t, newer.CanDispatch())
	clk.Advance(GrantLifetime - 250*time.Millisecond)
	req.TenantId, r.TenantId = deptA, deptA
	_, _, err = leases.Check(t.Context(), req)
	require.NoError(t, err)
	assert.False(t, earlier.Valid())
	assert.True(t, newer.Valid(), "迟到的同代批准不能缩短新许可的标记保留期")
	clk.Advance(250 * time.Millisecond)
	assert.False(t, newer.Valid())
}

func TestGrantLeaseOverlappingRateLimits(t *testing.T) {
	t.Parallel()
	req, r, clk := newGrantBatch()
	rpc := &checkRPC{grant: r, err: errorx.ResourceExhausted(errorx.ReasonRateLimited, "繁忙")}
	leases := NewGrantLeases(&Client{clk: clk, rpc: rpc}, clk)
	rejected := func() {
		t.Helper()
		_, held, err := leases.Check(t.Context(), req)
		require.Equal(t, errorx.CodeResourceExhausted, errorx.CodeOf(err))
		assert.False(t, held.Valid())
	}
	rpc.hook = func() {
		rpc.hook = nil
		rejected()
		clk.Advance(60 * time.Millisecond)
	}
	rejected()
	rpc.err = nil
	clk.Advance(39 * time.Millisecond)
	rejected()
	clk.Advance(time.Millisecond)
	_, held, err := leases.Check(t.Context(), req)
	require.NoError(t, err, "同一轮并发拒绝只退避一次")
	require.True(t, held.CanDispatch())
}
