package service

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

type queryCall struct {
	method, permission string
	req, reply         proto.Message
}

func (f *queryStorage) calls() []queryCall {
	start, end := timestamppb.New(f.ts), timestamppb.New(f.ts.Add(time.Minute))
	parent := "devices/" + f.device.String()
	name := parent + "/latestProperties"
	const prop = "data:property:read"
	return []queryCall{
		{
			datav1.PropertyService_GetLatestProperties_FullMethodName, prop,
			&datav1.GetLatestPropertiesRequest{Name: name}, &datav1.LatestProperties{},
		},
		{
			datav1.PropertyService_BatchGetLatestProperties_FullMethodName, prop,
			&datav1.BatchGetLatestPropertiesRequest{Names: []string{name}}, &datav1.BatchGetLatestPropertiesResponse{},
		},
		{
			datav1.PropertyService_ListPropertyRecords_FullMethodName, prop,
			&datav1.ListPropertyRecordsRequest{Parent: parent, PropertyIds: []string{"Temp"}, StartTime: start, EndTime: end}, &datav1.ListPropertyRecordsResponse{},
		},
		{
			datav1.PropertyService_AggregatePropertyRecords_FullMethodName, prop,
			&datav1.AggregatePropertyRecordsRequest{
				Parent: "products/" + f.product.String(), Devices: []string{parent}, PropertyPaths: []string{"Temp"},
				StartTime: start, EndTime: end, Interval: durationpb.New(time.Minute), Functions: []datav1.AggregateFunction{datav1.AggregateFunction_AGGREGATE_FUNCTION_COUNT},
			},
			&datav1.AggregatePropertyRecordsResponse{},
		},
		{
			datav1.DeviceLogService_ListEventLogs_FullMethodName, "data:eventLog:read",
			&datav1.ListEventLogsRequest{Parent: parent, StartTime: start, EndTime: end}, &datav1.ListEventLogsResponse{},
		},
		{
			datav1.DeviceLogService_ListStatusLogs_FullMethodName, "data:statusLog:read",
			&datav1.ListStatusLogsRequest{Parent: parent, StartTime: start, EndTime: end}, &datav1.ListStatusLogsResponse{},
		},
		{
			datav1.DeviceLogService_ListMessageLogs_FullMethodName, "data:messageLog:read",
			&datav1.ListMessageLogsRequest{Parent: parent, StartTime: start, EndTime: end}, &datav1.ListMessageLogsResponse{},
		},
		{
			datav1.DeviceLogService_ListConnectionLogs_FullMethodName, "data:connectionLog:read",
			&datav1.ListConnectionLogsRequest{Parent: parent, StartTime: start, EndTime: end}, &datav1.ListConnectionLogsResponse{},
		},
		{
			datav1.DeviceLogService_ListDeviceLogs_FullMethodName, "data:deviceLog:read",
			&datav1.ListDeviceLogsRequest{Parent: parent, StartTime: start, EndTime: end}, &datav1.ListDeviceLogsResponse{},
		},
		{
			datav1.DeviceLogService_ListJobLogs_FullMethodName, "data:jobLog:read",
			&datav1.ListJobLogsRequest{Parent: parent, StartTime: start, EndTime: end}, &datav1.ListJobLogsResponse{},
		},
		{
			datav1.DeviceLogService_ListOtaLogs_FullMethodName, "data:otaLog:read",
			&datav1.ListOtaLogsRequest{Parent: parent, StartTime: start, EndTime: end}, &datav1.ListOtaLogsResponse{},
		},
		{
			datav1.MessageTraceService_GetMessageTrace_FullMethodName, "data:messageTrace:read",
			&datav1.GetMessageTraceRequest{Name: "messageTraces/" + f.mid.String()}, &datav1.MessageTrace{},
		},
	}
}

type queryIdentities struct {
	users           map[string]*principal.Principal
	tenant, pid     uuid.UUID
	dept            string
	revoked         atomic.Bool
	active, overlap atomic.Int32
}

func actors(f *queryStorage) *queryIdentities {
	a := &queryIdentities{users: map[string]*principal.Principal{}, tenant: f.tenant, pid: f.product, dept: idgen.NewString()}
	for _, role := range []string{"admin", "app", "service", "platform", "delegated", "viewer", "forbidden", "other", "hidden", "self", "tree", "unknown"} {
		a.users[role] = &principal.Principal{ID: idgen.NewString(), Type: principal.TypeUser, TenantID: f.tenant.String(), DataScope: principal.ScopeAll}
	}
	u := a.users
	u["service"].Type = principal.TypeService
	u["app"].Type = principal.TypeApp
	u["platform"].TenantID = idgen.NewString()
	u["platform"].PlatformAdmin = true
	u["other"].TenantID = idgen.NewString()
	u["delegated"].PlatformAdmin = true
	u["delegated"].DataScope = principal.ScopeUnspecified
	u["delegated"].HomeTenantID = u["platform"].TenantID
	u["hidden"].DataScope, u["self"].DataScope = principal.ScopeSelf, principal.ScopeSelf
	u["tree"].DataScope, u["tree"].OrgIDs = principal.ScopeOrgAndBelow, []string{a.dept}
	u["unknown"].DataScope = principal.ScopeUnspecified
	return a
}

func (a *queryIdentities) VerifyPrincipalToken(_ context.Context, token string) (*principal.Principal, error) {
	p := a.users[token]
	if p == nil {
		return nil, biz.ErrPermissionDenied
	}
	return p, nil
}

func (a *queryIdentities) Authorize(ctx context.Context, p *principal.Principal, permission string) error {
	want := metadata.ValueFromIncomingContext(ctx, "test-permission")
	if len(want) != 1 || permission != want[0] || p == a.users["forbidden"] {
		return biz.ErrPermissionDenied
	}
	if p == a.users["viewer"] && !viewerPermitted(permission) {
		return biz.ErrPermissionDenied
	}
	return nil
}

func viewerPermitted(permission string) bool {
	return permission == "data:property:read" || permission == "data:eventLog:read" || permission == "data:statusLog:read" ||
		permission == "data:jobLog:read" || permission == "data:otaLog:read"
}

func (a *queryIdentities) Lookup(_ context.Context, actor query.Actor, ids []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	n := a.active.Add(1)
	defer a.active.Add(-1)
	if n > 1 {
		a.overlap.Add(1)
	}
	if n > 2 {
		return nil, biz.ErrRateLimited
	}
	s := actor.Scope
	if actor.TenantID != a.tenant || a.revoked.Load() {
		return nil, nil
	}
	below := s.DataScope == principal.ScopeOrgAndBelow && len(s.DepartmentIDs) == 1 && s.DepartmentIDs[0] == a.dept
	if s.DataScope != principal.ScopeAll && s.Creator != "user:"+a.users["self"].ID && !below {
		return nil, nil
	}
	out := make(map[uuid.UUID]uuid.UUID, len(ids))
	for _, id := range ids {
		out[id] = a.pid
	}
	return out, nil
}

func startQueryGRPC(t *testing.T, f *queryStorage) (*grpc.ClientConn, *queryIdentities) {
	t.Helper()
	users := actors(f)
	f.visible = users
	f.s.options.Observe = nil
	srv, err := grpcx.NewServer(grpcx.DefaultServerConfig(), grpcx.ServerDeps{
		Logger: slog.New(slog.DiscardHandler), Verifier: users, Authorizer: users, Domain: "data.iot",
	})
	require.NoError(t, err)
	datav1.RegisterPropertyServiceServer(srv.GRPC(), f.s)
	datav1.RegisterDeviceLogServiceServer(srv.GRPC(), f.s)
	datav1.RegisterMessageTraceServiceServer(srv.GRPC(), f.s)
	ln := bufconn.Listen(4 << 20)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("关闭 gRPC 失败: %v", err)
		}
	})
	cc, err := grpc.NewClient("passthrough:///query", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cc.Close()) })
	return cc, users
}

func TestQueryRPCPermissions(t *testing.T) {
	f, _ := newQueryRPC(t)
	cc, users := startQueryGRPC(t, f)
	cases := map[string]codes.Code{
		"": codes.Unauthenticated, "service": codes.PermissionDenied, "forbidden": codes.PermissionDenied,
		"other": codes.NotFound, "platform": codes.NotFound, "unknown": codes.NotFound, "hidden": codes.NotFound,
		"admin": codes.OK, "app": codes.OK, "self": codes.OK, "tree": codes.OK, "delegated": codes.OK, "viewer": codes.OK,
	}
	for _, call := range f.calls() {
		for role, want := range cases {
			if role == "viewer" && !viewerPermitted(call.permission) {
				want = codes.PermissionDenied
			}
			ctx := metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, role, "test-permission", call.permission)
			err := cc.Invoke(ctx, call.method, call.req, call.reply)
			require.Equal(t, want, status.Code(err), "role %q %s: %v", role, call.method, err)
			if role == "viewer" && err == nil {
				raw, err := proto.Marshal(call.reply)
				require.NoError(t, err)
				require.NotContains(t, string(raw), "127.0.0.1")
				require.NotContains(t, string(raw), "edge")
			}
		}
	}
	ctx := metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, "admin", "test-permission", "data:property:read")
	client := datav1.NewPropertyServiceClient(cc)
	var g errgroup.Group
	for range 10 {
		g.Go(func() error {
			_, err := client.GetLatestProperties(ctx, &datav1.GetLatestPropertiesRequest{Name: "devices/" + idgen.NewString() + "/latestProperties"})
			return err
		})
	}
	require.NoError(t, g.Wait())
	require.Zero(t, users.overlap.Load())
	users.revoked.Store(true)
	_, err := client.GetLatestProperties(ctx, &datav1.GetLatestPropertiesRequest{Name: "devices/" + f.device.String() + "/latestProperties"})
	require.Equal(t, codes.NotFound, status.Code(err))
}
