package data_test

import (
	"context"
	"net"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

// fakeInternal 是 bufconn 上的 iam InternalService：按 handle 返回 ListTenantStates 的结果。
type fakeInternal struct {
	iamv1.UnimplementedInternalServiceServer
	handle func(req *iamv1.ListTenantStatesRequest) (*iamv1.ListTenantStatesResponse, error)
}

func (f *fakeInternal) ListTenantStates(_ context.Context, req *iamv1.ListTenantStatesRequest,
) (*iamv1.ListTenantStatesResponse, error) {
	return f.handle(req)
}

type staticToken string

func (s staticToken) Token(context.Context) (string, error) { return string(s), nil }

func newTenantSource(t *testing.T, f *fakeInternal) *data.TenantSource {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	iamv1.RegisterInternalServiceServer(gs, f)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	cfg := grpcx.DefaultClientConfig("passthrough:///bufnet")
	cfg.MaxAttempts = 1
	conn, err := grpcx.Dial(cfg, staticToken("t"), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(ctx)
	}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	src, err := data.NewTenantSource(conn)
	require.NoError(t, err)
	return src
}

func TestTenantSource(t *testing.T) {
	t.Parallel()
	a, b := uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000a1"), uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000a2")
	var got *iamv1.ListTenantStatesRequest
	src := newTenantSource(t, &fakeInternal{handle: func(req *iamv1.ListTenantStatesRequest,
	) (*iamv1.ListTenantStatesResponse, error) {
		got = req
		return &iamv1.ListTenantStatesResponse{TenantStates: []*iamv1.TenantState{
			{TenantId: a.String(), State: iamv1.Tenant_STATE_ACTIVE, AggregateVersion: 3},
			{TenantId: b.String(), State: iamv1.Tenant_STATE_DISABLED, AggregateVersion: 9},
		}, NextPageToken: "next"}, nil
	}})
	page, err := src.ListTenantStates(context.Background(), "tok", 1000)
	require.NoError(t, err)
	assert.Equal(t, "tok", got.GetPageToken())
	assert.Equal(t, int32(1000), got.GetPageSize())
	assert.Equal(t, biz.TenantPage{Records: []biz.TenantRecord{
		{TenantID: a, Entry: biz.TenantEntry{Status: biz.TenantActive, Version: 3}},
		{TenantID: b, Entry: biz.TenantEntry{Status: biz.TenantDisabled, Version: 9}},
	}, NextPageToken: "next"}, page)
}

func TestTenantSourceErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		resp    *iamv1.ListTenantStatesResponse
		err     error
		wantErr error
	}{
		{name: "游标失效", err: status.Error(codes.InvalidArgument, "bad token"), wantErr: biz.ErrPageTokenInvalid},
		{name: "iam 不可用", err: status.Error(codes.Unavailable, "down")},
		{name: "租户 ID 非法", resp: &iamv1.ListTenantStatesResponse{TenantStates: []*iamv1.TenantState{
			{TenantId: "t1", State: iamv1.Tenant_STATE_ACTIVE, AggregateVersion: 1},
		}}},
		{name: "状态非法", resp: &iamv1.ListTenantStatesResponse{TenantStates: []*iamv1.TenantState{
			{TenantId: uuid.NewString(), AggregateVersion: 1},
		}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			src := newTenantSource(t, &fakeInternal{handle: func(*iamv1.ListTenantStatesRequest,
			) (*iamv1.ListTenantStatesResponse, error) {
				return c.resp, c.err
			}})
			_, err := src.ListTenantStates(context.Background(), "", 10)
			require.Error(t, err)
			if c.wantErr != nil {
				require.ErrorIs(t, err, c.wantErr)
			} else {
				assert.NotErrorIs(t, err, biz.ErrPageTokenInvalid)
			}
		})
	}
	_, err := data.NewTenantSource(nil)
	require.Error(t, err)
}
