//go:build integration

package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

const testProductKey = "p123456789"

type (
	inventory struct {
		rules                                          *ruleStub
		tenant, product, device, rawDevice, rawProduct uuid.UUID
		rawVersion                                     *atomic.Int64
	}
	devicesStub struct {
		devicev1.UnimplementedInternalServiceServer
		inventory
	}
)

func (s *devicesStub) ResolveDeviceTargets(_ context.Context, req *devicev1.ResolveDeviceTargetsRequest) (
	*devicev1.ResolveDeviceTargetsResponse, error,
) {
	resp := &devicev1.ResolveDeviceTargetsResponse{ExcludedCount: 1}
	ids := req.GetDeviceIds().GetDeviceIds()
	if len(ids) == 1 && (ids[0] == s.device.String() || ids[0] == s.rawDevice.String()) && req.GetTenantId() == s.tenant.String() &&
		principal.DataScope(req.GetScope().GetDataScope()) == principal.ScopeAll {
		resp.ExcludedCount = 0
		product := s.product
		if ids[0] == s.rawDevice.String() {
			product = s.rawProduct
		}
		resp.Targets = []*devicev1.DeviceTarget{{DeviceId: ids[0], ProductId: product.String(), DeviceName: "lamp", Disabled: new(s.rules.disabled.Load()), CreateTime: timestamppb.Now()}}
	}
	return resp, nil
}

type iamStub struct {
	rules *ruleStub
	iamv1.UnimplementedInternalServiceServer
}

func (s *iamStub) ResolveRolePermissions(_ context.Context, req *iamv1.ResolveRolePermissionsRequest) (
	*iamv1.ResolveRolePermissionsResponse, error,
) {
	permissions := map[string][]string{"writer": {"command:*:*"}, "reader": {"command:command:read"}}
	return &iamv1.ResolveRolePermissionsResponse{Permissions: permissions[req.GetRole()], PermVersion: 1}, nil
}

type productStub struct {
	productv1.UnimplementedInternalServiceServer
	inventory
}

func (s *productStub) ResolveProductConfig(_ context.Context, req *productv1.ResolveProductConfigRequest) (
	*productv1.ProductConfig, error,
) {
	ref := req.GetProduct()
	if version := s.rawVersion.Load(); version >= 0 && ref.GetTenantId() == s.tenant.String() && ref.GetProductId() == s.rawProduct.String() {
		return &productv1.ProductConfig{
			TenantId: s.tenant.String(), ProductId: s.rawProduct.String(), ProductKey: "raw12345678",
			NodeType: productv1.NodeType_NODE_TYPE_DIRECT, DataFormat: productv1.DataFormat_DATA_FORMAT_RAW,
			Revision: version, ThingModelVersion: 1, ScriptVersion: version,
		}, nil
	}
	if req.GetProductKey() != testProductKey && (ref.GetTenantId() != s.tenant.String() || ref.GetProductId() != s.product.String()) {
		return nil, grpcx.ToStatus(errorx.NotFound("PRODUCT_NOT_FOUND", "产品不存在"), "product.iot", nil, nil).Err()
	}
	return &productv1.ProductConfig{
		TenantId: s.tenant.String(), ProductId: s.product.String(), ProductKey: testProductKey,
		NodeType: productv1.NodeType_NODE_TYPE_DIRECT, DataFormat: productv1.DataFormat_DATA_FORMAT_ALINK_JSON,
		Revision: 1, ThingModelVersion: 1, ScriptVersion: 1,
		Runtime:      &productv1.RuntimeConfig{NumericIdCompat: true},
		TopicClasses: []*productv1.TopicClass{{Path: "ctrl/+", Access: productv1.TopicClass_ACCESS_SUB}},
	}, nil
}

func (s *productStub) ResolveThingModel(context.Context, *productv1.ResolveThingModelRequest) (
	*productv1.ResolveThingModelResponse, error,
) {
	const model = `{"schema":"starling.tsl/v1","properties":[
 {"identifier":"light","name":"灯","accessMode":"rw","dataType":{"type":"bool"}}],
 "services":[{"identifier":"reboot","name":"重启","callType":"async"},
 {"identifier":"check","name":"检查","callType":"sync","outputs":[
 {"identifier":"ok","name":"结果","dataType":{"type":"bool"}}]}]}`
	hash := sha256.Sum256([]byte(model))
	return &productv1.ResolveThingModelResponse{Version: 1, Content: model, ContentSha256: hex.EncodeToString(hash[:])}, nil
}

type schedulerStub struct {
	schedulerv1.UnimplementedInternalServiceServer
	fail       atomic.Bool
	mu         sync.Mutex
	registered []*schedulerv1.TimerSpec
}

func (s *schedulerStub) ScheduleTimers(_ context.Context, req *schedulerv1.ScheduleTimersRequest) (
	*schedulerv1.ScheduleTimersResponse, error,
) {
	if s.fail.Load() {
		return nil, status.Error(codes.Unavailable, "暂时无法登记")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	resp := &schedulerv1.ScheduleTimersResponse{}
	for _, in := range req.GetTimers() {
		s.registered = append(s.registered, proto.CloneOf(in))
		resp.Results = append(resp.Results, &schedulerv1.ScheduleResult{Outcome: schedulerv1.ScheduleResult_OUTCOME_CREATED})
	}
	return resp, nil
}

func (s *schedulerStub) CancelTimers(_ context.Context, req *schedulerv1.CancelTimersRequest) (
	*schedulerv1.CancelTimersResponse, error,
) {
	resp := &schedulerv1.CancelTimersResponse{}
	for range req.GetTimers() {
		resp.Results = append(resp.Results, &schedulerv1.CancelResult{Outcome: schedulerv1.CancelResult_OUTCOME_CANCELED})
	}
	return resp, nil
}

func (s *schedulerStub) find(t *testing.T, kind, key string) *schedulerv1.TimerSpec {
	t.Helper()
	return s.findVersion(t, kind, key, 0)
}

func (s *schedulerStub) findVersion(t *testing.T, kind, key string, version int64) *schedulerv1.TimerSpec {
	t.Helper()
	var got *schedulerv1.TimerSpec
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, spec := range s.registered {
			if spec.GetKind() == kind && spec.GetKey() == key && (version == 0 || spec.GetVersion() == version) {
				got = spec
				return true
			}
		}
		return false
	}, 10*time.Second, 20*time.Millisecond)
	return got
}

type scriptGate struct {
	entered chan struct{}
	release chan struct{}
}

type scriptStub struct {
	scriptv1.UnimplementedInternalServiceServer
	gate atomic.Pointer[scriptGate]
}

func (s *scriptStub) EncodeRaw(ctx context.Context, req *scriptv1.EncodeRawRequest) (*scriptv1.EncodeRawResponse, error) {
	if g := s.gate.Load(); g != nil {
		select {
		case g.entered <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case <-g.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	resp := &scriptv1.EncodeRawResponse{}
	for _, in := range req.GetInputs() {
		resp.Outputs = append(resp.Outputs, &scriptv1.ScriptOutput{Id: in.GetId(), Status: scriptv1.ScriptOutput_STATUS_OK, Data: []byte("binary")})
	}
	return resp, nil
}

func verifier(t *testing.T, pub, audience string) *authn.PrincipalTokenVerifier {
	t.Helper()
	keys, policies, err := authn.NewVerifierKeys(map[string]authn.VerifierKeyConfig{
		"commandit1": {PublicKey: pub, Service: "command", PrincipalTypes: []string{"service"}},
	})
	require.NoError(t, err)
	cfg := authn.DefaultPrincipalTokenConfig()
	cfg.Audience = audience
	v, err := authn.NewPrincipalTokenVerifier(cfg, keys, clock.Real(), authn.WithKeyPolicies(policies))
	require.NoError(t, err)
	return v
}

func startUpstreams(t *testing.T, ids inventory, scheduler *schedulerStub, script *scriptStub, pub string) string {
	t.Helper()
	iam := verifier(t, pub, authn.AudienceInternalIAM)
	callers := verifier(t, pub, authn.DefaultPrincipalTokenConfig().Audience)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, in any, info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		v := callers
		if strings.HasPrefix(info.FullMethod, "/iot.iam.") {
			v = iam
		}
		headers := metadata.ValueFromIncomingContext(ctx, grpcx.HeaderPrincipal)
		if len(headers) != 1 {
			return nil, status.Error(codes.Unauthenticated, "缺少服务令牌")
		}
		p, err := v.VerifyPrincipalToken(ctx, headers[0])
		if err != nil || p.Type != principal.TypeService || p.ID != "command" {
			return nil, status.Error(codes.PermissionDenied, "调用方必须是 command")
		}
		return handler(ctx, in)
	}))
	devicev1.RegisterInternalServiceServer(server, &devicesStub{inventory: ids})
	productv1.RegisterInternalServiceServer(server, &productStub{inventory: ids})
	iamv1.RegisterInternalServiceServer(server, &iamStub{rules: ids.rules})
	rulev1.RegisterInternalServiceServer(server, ids.rules)
	schedulerv1.RegisterInternalServiceServer(server, scheduler)
	scriptv1.RegisterInternalServiceServer(server, script)
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var group sync.WaitGroup
	group.Go(func() { _ = server.Serve(ln) })
	t.Cleanup(func() { server.Stop(); group.Wait() })
	return ln.Addr().String()
}

func newInventory() inventory {
	version := new(atomic.Int64)
	version.Store(3)
	return inventory{rules: new(ruleStub), rawVersion: version, tenant: idgen.New(), product: idgen.New(), device: idgen.New(), rawDevice: idgen.New(), rawProduct: idgen.New()}
}
