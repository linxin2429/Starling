package data

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

type targetClient struct {
	devicev1.InternalServiceClient
	seen     []*devicev1.ResolveDeviceTargetsRequest
	targets  []*devicev1.DeviceTarget
	token    string
	err      error
	inFlight func()
	observed int64
	purged   bool
}

func (c *targetClient) ResolveDeviceTargets(ctx context.Context, req *devicev1.ResolveDeviceTargetsRequest, _ ...grpc.CallOption) (*devicev1.ResolveDeviceTargetsResponse, error) {
	c.seen = append(c.seen, req)
	c.token, _ = principal.Token(ctx)
	if c.inFlight != nil {
		c.inFlight()
		c.inFlight = nil
	}
	return &devicev1.ResolveDeviceTargetsResponse{Targets: c.targets}, c.err
}

func (c *targetClient) ObserveVersionBounded(_ string, version, _ int64) bool {
	c.observed = version
	return true
}

func (c *targetClient) Purge() {
	c.purged = true
}

func TestDeviceVisibilityCache(t *testing.T) {
	clk := clock.NewFake(time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC))
	k := biz.Key{TenantID: idgen.New(), ID: idgen.New()}
	product := idgen.New()
	p := principal.Principal{Type: principal.TypeUser, ID: idgen.NewString(), TenantID: k.TenantID.String(), DataScope: principal.ScopeOrg, OrgIDs: []string{idgen.NewString()}}
	expected := biz.Device{ProductID: product, Name: "dev"}
	c := &targetClient{targets: []*devicev1.DeviceTarget{{DeviceId: k.ID.String(), ProductId: product.String(), DeviceName: expected.Name}}}
	d, err := NewDevices(c, c, prometheus.NewRegistry(), clk)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, d.Close(context.WithoutCancel(t.Context()))) })
	ctx := principal.WithToken(t.Context(), "end_user")
	resolve := func(calls int, want error) {
		t.Helper()
		got, err := d.Resolve(ctx, &p, k)
		require.ErrorIs(t, err, want)
		if want == nil {
			require.Equal(t, expected, got)
		} else {
			require.Empty(t, got)
		}
		require.Len(t, c.seen, calls)
		require.Empty(t, c.token)
	}
	resolve(1, nil)
	req := c.seen[0]
	require.Equal(t, p.TenantID, req.GetTenantId())
	require.Equal(t, []string{k.ID.String()}, req.GetDeviceIds().GetDeviceIds())
	require.Equal(t, p.OrgIDs, req.GetScope().GetDepartmentIds())
	require.Equal(t, "user:"+p.ID, req.GetScope().GetCreator())
	clk.Advance(9 * time.Second)
	resolve(1, nil)
	clk.Advance(2 * time.Second)
	resolve(2, nil)
	p.OrgIDs = []string{idgen.NewString()}
	resolve(3, nil)
	p.Type = principal.TypeApp
	resolve(4, nil)
	require.True(t, d.ObserveVersionBounded(idgen.NewString(), 6, 10))
	resolve(4, nil)
	require.True(t, d.ObserveVersionBounded(p.TenantID, 8, 10))
	require.Equal(t, int64(8), c.observed)
	resolve(5, nil)
	d.Purge()
	require.True(t, c.purged)
	// 模拟权限变更恰好先于回源响应到达。初始代号已过期的查询必须失败，下一次重新解析。
	c.inFlight = func() { d.ObserveVersionBounded(p.TenantID, 9, 10) }
	resolve(6, biz.ErrUnavailable)
	resolve(7, nil)
	p.TenantID = idgen.NewString()
	resolve(7, biz.ErrDenied)
}

func TestDeviceVisibilityErrors(t *testing.T) {
	k := biz.Key{TenantID: idgen.New(), ID: idgen.New()}
	p := principal.Principal{Type: principal.TypeApp, ID: idgen.NewString(), TenantID: k.TenantID.String(), DataScope: principal.ScopeAll}
	bad := &devicev1.DeviceTarget{DeviceId: k.ID.String(), ProductId: "bad", DeviceName: "dev"}
	foreign := &devicev1.DeviceTarget{DeviceId: idgen.NewString(), ProductId: idgen.NewString(), DeviceName: "other"}
	for _, tc := range []struct {
		name      string
		targets   []*devicev1.DeviceTarget
		err, want error
	}{
		{"upstream timeout", nil, context.DeadlineExceeded, biz.ErrUnavailable},
		{"upstream not found", nil, biz.ErrDeviceNotFound, biz.ErrDeviceNotFound},
		{"rate limited", nil, biz.RateLimited(time.Second), biz.ErrRate},
		{"missing", nil, nil, biz.ErrDeviceNotFound},
		{"other device", []*devicev1.DeviceTarget{foreign}, nil, biz.ErrDeviceNotFound},
		{"bad identity", []*devicev1.DeviceTarget{bad}, nil, biz.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &targetClient{targets: tc.targets, err: tc.err}
			d, err := NewDevices(c, c, prometheus.NewRegistry(), clock.Real())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, d.Close(context.WithoutCancel(t.Context()))) })
			for range 2 {
				_, err = d.Resolve(t.Context(), &p, k)
				require.ErrorIs(t, err, tc.want)
			}
			require.Len(t, c.seen, 2)
		})
	}
}
