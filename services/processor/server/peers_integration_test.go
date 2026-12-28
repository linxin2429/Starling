//go:build integration

package server

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/services/processor/conf"
)

const modelDoc = `{"schema":"starling.tsl/v1","properties":[{"identifier":"power","name":"电量","accessMode":"r","dataType":{"type":"int","specs":{"min":0,"max":100}}}]}`

// debugKey 是开启调试的产品，成功的报文也留下追踪。其余产品除 ReplayModel 外都为默认配置。
const debugKey = "DebugProduct"

type peers struct {
	tenant, product           uuid.UUID
	otherTenant, otherProduct uuid.UUID
	schedule                  chan *schedulerv1.TimerSpec
	scheduled                 sync.Map
	cancel                    chan *schedulerv1.TimerRef
	down, productDown         atomic.Bool
	repaired                  atomic.Bool
	otherDown, encodeHang     atomic.Bool
	modelDown, encodeDown     atomic.Bool
	quota, timerTimeout       atomic.Bool
	resolveCalls              atomic.Int32
	decodeCalls               atomic.Int32
	tooLargeReplies           atomic.Int32
	started                   chan struct{}
	release                   chan struct{}
}

type products struct {
	productv1.UnimplementedInternalServiceServer
	*peers
}

func (p *products) ResolveProductConfig(ctx context.Context, r *productv1.ResolveProductConfigRequest) (
	*productv1.ProductConfig, error,
) {
	if p.productDown.Load() {
		return nil, status.Error(codes.Unavailable, "产品不可用")
	}
	key := r.GetProductKey()
	if key == "" {
		key = "Product1"
	}
	if err := p.delayed(ctx, key); err != nil {
		return nil, err
	}
	return p.configuration(key)
}

func (p *products) delayed(ctx context.Context, key string) error {
	if strings.HasPrefix(key, "PendingKey") {
		p.started <- struct{}{}
		select {
		case <-p.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if key == "SlowConfig" && p.resolveCalls.Add(1) > 1 {
		select {
		case <-time.After(3 * time.Second):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (p *products) configuration(key string) (*productv1.ProductConfig, error) {
	if key == "InternalConfig" {
		return nil, status.Error(codes.Internal, "回源失败")
	}
	if key == "BrokenConfig" {
		return nil, grpcx.ToStatus(errorx.Internal(errorx.ReasonInternal, "已损坏").WithMetadata(
			"cause", "data_corrupted"), "product.iot", nil, nil).Err()
	}
	tenant, product := p.tenant, p.product
	modelVersion, debug := int64(1), false
	switch {
	case strings.HasPrefix(key, "BadModel"):
		product = idgen.Derive(product, uint32(key[len(key)-1]-'0')+1)
		modelVersion = 10
	case key == "ReplayModel":
		modelVersion, debug = 11, true
	case key == debugKey:
		debug = true
	case key == "OtherProduct":
		tenant, product = p.otherTenant, p.otherProduct
	}
	return &productv1.ProductConfig{
		TenantId: tenant.String(), ProductId: product.String(), ProductKey: key,
		ThingModelVersion: modelVersion, Revision: 1, ScriptVersion: 3, Runtime: &productv1.RuntimeConfig{
			OfflineDebounce: durationpb.New(5 * time.Second), LateThreshold: durationpb.New(time.Hour),
			DebugEnabled: debug,
		}, TopicClasses: []*productv1.TopicClass{
			{Path: "temp", Access: productv1.TopicClass_ACCESS_PUB, ScriptEnabled: true},
		},
	}, nil
}

func (p *products) ResolveThingModel(_ context.Context, req *productv1.ResolveThingModelRequest) (
	*productv1.ResolveThingModelResponse, error,
) {
	if p.modelDown.Load() {
		return nil, status.Error(codes.Internal, "模型查询失败")
	}
	if req.GetVersion() >= 10 && !p.repaired.Load() {
		return nil, grpcx.ToStatus(errorx.Internal(errorx.ReasonInternal, "模型已损坏").WithMetadata(
			"cause", "data_corrupted"), "product.iot", nil, nil).Err()
	}
	return &productv1.ResolveThingModelResponse{
		Content: modelDoc, Version: req.GetVersion(),
		ContentSha256: fmt.Sprintf("%x", sha256.Sum256([]byte(modelDoc))),
	}, nil
}

type timers struct {
	schedulerv1.UnimplementedInternalServiceServer
	*peers
}

func (s *timers) ScheduleTimers(ctx context.Context, r *schedulerv1.ScheduleTimersRequest) (
	*schedulerv1.ScheduleTimersResponse, error,
) {
	out := new(schedulerv1.ScheduleTimersResponse)
	for _, task := range r.Timers {
		if s.quota.Load() {
			out.Results = append(out.Results, &schedulerv1.ScheduleResult{
				Outcome: schedulerv1.ScheduleResult_OUTCOME_QUOTA_EXCEEDED,
			})
			continue
		}
		id, exists := s.scheduled.LoadOrStore(string(task.Payload), idgen.NewString())
		fireID, _ := id.(string)
		outcome := schedulerv1.ScheduleResult_OUTCOME_CREATED
		if exists {
			outcome = schedulerv1.ScheduleResult_OUTCOME_UNCHANGED
		}
		s.schedule <- task
		out.Results = append(out.Results, &schedulerv1.ScheduleResult{
			Outcome: outcome, FireId: fireID, CurrentVersion: task.Version,
		})
	}
	if s.timerTimeout.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return out, nil
}

func (s *timers) CancelTimers(_ context.Context, r *schedulerv1.CancelTimersRequest) (
	*schedulerv1.CancelTimersResponse, error,
) {
	for _, task := range r.Timers {
		s.cancel <- task
	}
	return new(schedulerv1.CancelTimersResponse), nil
}

type runner struct {
	scriptv1.UnimplementedInternalServiceServer
	*peers
}

func outputs(inputs []*scriptv1.ScriptInput, data string) []*scriptv1.ScriptOutput {
	out := make([]*scriptv1.ScriptOutput, len(inputs))
	for i, in := range inputs {
		out[i] = &scriptv1.ScriptOutput{Id: in.Id, Status: scriptv1.ScriptOutput_STATUS_OK, Data: []byte(data)}
	}
	return out
}

func (s *runner) DecodeRaw(ctx context.Context, r *scriptv1.DecodeRawRequest) (*scriptv1.DecodeRawResponse, error) {
	s.decodeCalls.Add(1)
	if s.down.Load() || (r.GetScript().GetTenantId() == s.otherTenant.String() && s.otherDown.Load()) {
		return nil, status.Error(codes.Unavailable, "池不可用")
	}
	if len(r.Inputs[0].Data) == 64<<10 {
		select {
		case <-time.After(45 * time.Millisecond * time.Duration(len(r.Inputs))):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	switch string(r.Inputs[0].Data) {
	case "corrupted":
		return nil, grpcx.ToStatus(errorx.Internal(errorx.ReasonInternal, "源码与登记不符").WithMetadata(
			"cause", "source_mismatch"), "script.iot", nil, nil).Err()
	case "too-large":
		const item = `{"id":"1","method":"thing.property.post","params":{"power":1}}`
		items := "[" + strings.Repeat(item+",", 3999) + item + "]"
		return &scriptv1.DecodeRawResponse{Outputs: outputs(r.Inputs, items)}, nil
	case "reply":
		return &scriptv1.DecodeRawResponse{Outputs: outputs(r.Inputs,
			`{"id":"1","method":"thing.property.set","code":200}`)}, nil
	case "mixed-debug":
		return &scriptv1.DecodeRawResponse{Outputs: outputs(r.Inputs, `[
			{"id":"raw-debug-1","version":"1.0","method":"thing.property.post","params":{"power":8}},
			{"id":"cmd","method":"thing.property.set","code":200,"msg":"ok","data":{}}
		]`)}, nil
	}
	return &scriptv1.DecodeRawResponse{Outputs: outputs(r.Inputs,
		`{"id":"123","method":"thing.property.post","params":{"power":10}}`)}, nil
}

func (s *runner) EncodeRaw(ctx context.Context, r *scriptv1.EncodeRawRequest) (*scriptv1.EncodeRawResponse, error) {
	if s.encodeHang.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if s.encodeDown.Load() {
		return nil, status.Error(codes.Unavailable, "编码故障")
	}
	for _, input := range r.Inputs {
		if reply, err := alink.ParseReply(input.Data); err == nil && reply.Code == alink.CodeTooLarge {
			s.tooLargeReplies.Add(1)
		}
	}
	return &scriptv1.EncodeRawResponse{Outputs: outputs(r.Inputs, "binary-ack")}, nil
}

func (*runner) TransformPayload(_ context.Context, r *scriptv1.TransformPayloadRequest) (
	*scriptv1.TransformPayloadResponse, error,
) {
	return &scriptv1.TransformPayloadResponse{Outputs: outputs(r.Inputs, `{"converted":true}`)}, nil
}

func serviceAuth(t *testing.T, c *conf.Config) grpc.UnaryServerInterceptor {
	t.Helper()
	keys, err := c.ServiceToken.SigningKeys()
	require.NoError(t, err)
	verify, err := authn.NewPrincipalTokenVerifier(c.PrincipalToken.PrincipalTokenConfig, keys, clock.Real())
	require.NoError(t, err)
	return func(ctx context.Context, in any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if info.FullMethod == grpc_health_v1.Health_Check_FullMethodName {
			return next(ctx, in)
		}
		tokens := metadata.ValueFromIncomingContext(ctx, grpcx.HeaderPrincipal)
		if len(tokens) != 1 {
			return nil, status.Error(codes.Unauthenticated, "缺少服务令牌")
		}
		p, err := verify.VerifyPrincipalToken(ctx, tokens[0])
		if err != nil || p.ID != "processor" || p.Type != principal.TypeService {
			return nil, status.Error(codes.PermissionDenied, "服务身份不符")
		}
		return next(ctx, in)
	}
}

func startPeers(t *testing.T, c *conf.Config) *peers {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	c.Product.Target, c.Scheduler.Target = addr, addr
	c.Script.Pools["p0"] = grpcx.ClientConfig{Target: addr, Timeout: 2 * time.Second, MaxAttempts: 1}
	server := grpc.NewServer(grpc.UnaryInterceptor(serviceAuth(t, c)),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}))
	p := &peers{
		tenant: idgen.New(), product: idgen.New(), otherTenant: idgen.New(), otherProduct: idgen.New(),
		started: make(chan struct{}, 4), release: make(chan struct{}),
		schedule: make(chan *schedulerv1.TimerSpec, 64), cancel: make(chan *schedulerv1.TimerRef, 64),
	}
	productv1.RegisterInternalServiceServer(server, &products{peers: p})
	schedulerv1.RegisterInternalServiceServer(server, &timers{peers: p})
	scriptv1.RegisterInternalServiceServer(server, &runner{peers: p})
	grpc_health_v1.RegisterHealthServer(server, health.NewServer())
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	t.Cleanup(func() { server.Stop(); require.NoError(t, <-done) })
	return p
}
