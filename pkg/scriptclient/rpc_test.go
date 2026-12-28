package scriptclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
)

const draftFunction = scriptv1.RunDraftScriptRequest_FUNCTION_RAW_TO_PROTOCOL

type (
	batchHandler func(context.Context, *scriptv1.ScriptRef, []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, error)
	draftHandler func(context.Context, *scriptv1.RunDraftScriptRequest) (*scriptv1.RunDraftScriptResponse, error)
)

type server struct {
	scriptv1.UnimplementedInternalServiceServer
	run       batchHandler
	draft     draftHandler
	health    *health.Server
	rule      func(*scriptv1.BatchTransformRuleRequest) (*scriptv1.BatchTransformRuleResponse, error)
	draftRule func(*scriptv1.RunDraftRuleScriptRequest) (*scriptv1.RunDraftRuleScriptResponse, error)
}

func (s *server) DecodeRaw(ctx context.Context, req *scriptv1.DecodeRawRequest) (*scriptv1.DecodeRawResponse, error) {
	out, err := s.run(ctx, req.GetScript(), req.GetInputs())
	return &scriptv1.DecodeRawResponse{Outputs: out}, err
}

func (s *server) EncodeRaw(ctx context.Context, req *scriptv1.EncodeRawRequest) (*scriptv1.EncodeRawResponse, error) {
	out, err := s.run(ctx, req.GetScript(), req.GetInputs())
	return &scriptv1.EncodeRawResponse{Outputs: out}, err
}

func (s *server) TransformPayload(ctx context.Context, req *scriptv1.TransformPayloadRequest) (*scriptv1.TransformPayloadResponse, error) {
	out, err := s.run(ctx, req.GetScript(), req.GetInputs())
	return &scriptv1.TransformPayloadResponse{Outputs: out}, err
}

func (s *server) RunDraftScript(ctx context.Context, req *scriptv1.RunDraftScriptRequest) (*scriptv1.RunDraftScriptResponse, error) {
	if s.draft == nil {
		return &scriptv1.RunDraftScriptResponse{Output: &scriptv1.ScriptOutput{Id: req.GetInput().GetId(), Status: scriptv1.ScriptOutput_STATUS_OK}}, nil
	}
	return s.draft(ctx, req)
}

// fakeClient 使用真实 grpcx 客户端、gRPC 服务器、protobuf 编解码和 HTTP/2 传输，每池独立监听。
func fakeClient(t *testing.T, cfg Config, servers map[string]*server, opts ...Option) *Client {
	t.Helper()
	listeners := make(map[string]*bufconn.Listener, len(servers))
	for name, svc := range servers {
		srv := grpc.NewServer()
		scriptv1.RegisterInternalServiceServer(srv, svc)
		svc.health = health.NewServer()
		grpc_health_v1.RegisterHealthServer(srv, svc.health)
		l := bufconn.Listen(128 << 10)
		listeners[name] = l
		done := make(chan error, 1)
		go func() { done <- srv.Serve(l) }()
		t.Cleanup(func() {
			srv.Stop()
			if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				t.Error(err)
			}
		})
	}
	opts = append(opts, WithDialOptions(grpc.WithContextDialer(func(ctx context.Context, name string) (net.Conn, error) {
		l := listeners[name]
		if l == nil {
			return nil, errors.New("脚本池拒绝连接")
		}
		return l.DialContext(ctx)
	})))
	return startClient(t, cfg, prometheus.NewRegistry(), slog.New(slog.DiscardHandler), opts...)
}

func startClient(t *testing.T, cfg Config, reg prometheus.Registerer, logger *slog.Logger, opts ...Option) *Client {
	t.Helper()
	c, err := New(cfg, tokens("processor-service"), reg, logger, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close(t.Context())) })
	return c
}

func input(n int) []Input {
	items := make([]Input, n)
	for i := range items {
		items[i] = Input{ID: strconv.Itoa(i), Topic: "/pk/dn/user/data", Data: []byte{byte(i)}}
	}
	return items
}

func echo(inputs []*scriptv1.ScriptInput) []*scriptv1.ScriptOutput {
	out := make([]*scriptv1.ScriptOutput, len(inputs))
	for i, item := range inputs {
		out[i] = &scriptv1.ScriptOutput{Id: item.GetId(), Status: scriptv1.ScriptOutput_STATUS_OK, Data: item.GetData()}
	}
	return out
}

func TestCallerIdentityRoutingAndDraft(t *testing.T) {
	t.Parallel()
	ref := script()
	cfg := config()
	cfg.Pools["p1"] = grpcx.ClientConfig{Target: "passthrough:///p1", MaxAttempts: 1}
	cfg.Dedicated = map[uuid.UUID]string{ref.TenantID: "p1"}
	verify := func(ctx context.Context, limit time.Duration, method string) {
		got, ok := grpc.Method(ctx)
		assert.True(t, ok)
		assert.Equal(t, method, got)
		md, _ := metadata.FromIncomingContext(ctx)
		assert.Equal(t, []string{"processor-service"}, md.Get(grpcx.HeaderPrincipal))
		assert.Equal(t, []string{"request"}, md.Get(grpcx.HeaderRequestID))
		deadline, ok := ctx.Deadline()
		assert.True(t, ok)
		assert.Positive(t, time.Until(deadline))
		assert.LessOrEqual(t, time.Until(deadline), limit+50*time.Millisecond)
	}
	implemented := []scriptv1.RunDraftScriptRequest_Function{scriptv1.RunDraftScriptRequest_FUNCTION_PROTOCOL_TO_RAW}
	var calls atomic.Int32
	svc := &server{
		run: func(ctx context.Context, s *scriptv1.ScriptRef, in []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, error) {
			index := calls.Add(1) - 1
			verify(ctx, 2*time.Second, []string{
				scriptv1.InternalService_DecodeRaw_FullMethodName, scriptv1.InternalService_EncodeRaw_FullMethodName, scriptv1.InternalService_TransformPayload_FullMethodName,
			}[index])
			assert.Equal(t, ref.TenantID.String(), s.GetTenantId())
			assert.Equal(t, ref.ProductID.String(), s.GetProductId())
			assert.Equal(t, ref.Version, s.GetVersion())
			assert.Equal(t, "/pk/dn/user/data", in[0].GetTopic())
			return echo(in), nil
		},
		draft: func(ctx context.Context, req *scriptv1.RunDraftScriptRequest) (*scriptv1.RunDraftScriptResponse, error) {
			verify(ctx, 5*time.Second, scriptv1.InternalService_RunDraftScript_FullMethodName)
			assert.Equal(t, ref.TenantID.String(), req.GetTenantId())
			assert.Equal(t, ref.ProductID.String(), req.GetProductId())
			assert.Equal(t, draftFunction, req.GetScriptFunction())
			assert.Equal(t, "source", req.GetSource())
			assert.Empty(t, req.GetInput().GetData())
			return &scriptv1.RunDraftScriptResponse{
				Output:               &scriptv1.ScriptOutput{Id: req.GetInput().GetId(), Status: scriptv1.ScriptOutput_STATUS_COMPILE_ERROR, ErrorMessage: "入口未定义"},
				ImplementedFunctions: implemented,
				Duration:             durationpb.New(17 * time.Millisecond),
			}, nil
		},
	}
	c := fakeClient(t, cfg, map[string]*server{"p1": svc})
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(grpcx.HeaderRequestID, "request"))
	ctx = principal.WithToken(ctx, "user-credential")
	ctx = metadata.AppendToOutgoingContext(ctx, grpcx.HeaderPrincipal, "upstream-user")
	in := input(3)
	for _, call := range []func(context.Context, ScriptRef, []Input) ([]Output, error){c.Decode, c.Encode, c.Transform} {
		out, err := call(ctx, ref, in)
		require.NoError(t, err)
		require.Len(t, out, 3)
		for i, v := range out {
			assert.Equal(t, Output{ID: in[i].ID, Data: in[i].Data, DeviceCode: 200, Status: scriptv1.ScriptOutput_STATUS_OK}, v)
		}
	}
	assert.EqualValues(t, 3, calls.Load())
	d, err := c.RunDraft(ctx, ref.TenantID, ref.ProductID, "source", draftFunction, Input{ID: "draft"})
	require.NoError(t, err)
	assert.Equal(t, DraftResult{
		Output:   Output{ID: "draft", Status: scriptv1.ScriptOutput_STATUS_COMPILE_ERROR, ErrorMessage: "入口未定义"},
		Duration: 17 * time.Millisecond, ImplementedFunctions: implemented,
	}, d)
}

func TestBatchBoundaries(t *testing.T) {
	t.Parallel()
	transport := func(t *testing.T, svc *server) *Client {
		t.Helper()
		return fakeClient(t, config(), map[string]*server{"p0": svc})
	}
	run := func(t *testing.T, in []Input, expected []int, largeOutput bool, connect func(*testing.T, *server) *Client) {
		t.Helper()
		var mu sync.Mutex
		var sizes []int
		svc := &server{run: func(_ context.Context, _ *scriptv1.ScriptRef, items []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, error) {
			mu.Lock()
			sizes = append(sizes, len(items))
			mu.Unlock()
			var n int
			for _, item := range items {
				n += len(item.GetData())
			}
			assert.LessOrEqual(t, n, 7<<19)
			out := echo(items)
			if largeOutput {
				for _, v := range out {
					v.Data = bytes.Repeat([]byte{1}, 256<<10)
				}
			}
			return out, nil
		}}
		c := connect(t, svc)
		out, err := c.Decode(t.Context(), script(), in)
		require.NoError(t, err)
		require.Len(t, out, len(in))
		mu.Lock()
		assert.Equal(t, expected, sizes)
		mu.Unlock()
		for i, item := range out {
			assert.Equal(t, in[i].ID, item.ID)
			if largeOutput {
				require.Len(t, item.Data, 256<<10)
			} else {
				assert.Equal(t, in[i].Data, item.Data)
			}
		}
	}
	t.Run("按条数", func(t *testing.T) { run(t, input(33), []int{16, 16, 1}, false, transport) })
	t.Run("单批输出超过默认接收上限", func(t *testing.T) { run(t, input(16), []int{16}, true, transport) })
	t.Run("按字节", func(t *testing.T) {
		in := input(16)
		for i := range in {
			in[i].Data = bytes.Repeat([]byte{byte(i)}, 256<<10)
		}
		run(t, in, []int{14, 2}, false, localDecode)
	})
}

// localDecode 在生成客户端组装完请求后直接交给处理函数。逐批校验编码大小，
// 避免把 HTTP/2 往返搬运 8 MiB 数据的耗时计入分批算法测试。
func localDecode(t *testing.T, svc *server) *Client {
	t.Helper()
	call := func(ctx context.Context, method string, req, reply any, _ *grpc.ClientConn,
		_ grpc.UnaryInvoker, _ ...grpc.CallOption,
	) error {
		require.Equal(t, scriptv1.InternalService_DecodeRaw_FullMethodName, method)
		request, ok := req.(*scriptv1.DecodeRawRequest)
		require.True(t, ok)
		require.LessOrEqual(t, proto.Size(request), 4<<20, "每批请求应能通过 gRPC 默认接收上限")
		out, err := svc.DecodeRaw(ctx, request)
		if err != nil {
			return err
		}
		response, ok := reply.(*scriptv1.DecodeRawResponse)
		require.True(t, ok)
		response.Outputs = out.GetOutputs()
		return ctx.Err()
	}
	return startClient(t, config(), nil, nil, WithDialOptions(grpc.WithUnaryInterceptor(call)))
}

func TestInvalidInput(t *testing.T) {
	t.Parallel()
	c := fakeClient(t, config(), nil)
	for i, in := range [][]Input{
		{{ID: ""}},
		{{ID: "x", Topic: ""}},
		{{ID: "a", Topic: "t"}, {ID: "a", Topic: "t"}},
		{{ID: "!", Topic: "t"}},
		{{ID: "a", Data: make([]byte, 256<<10+1), Topic: "t"}},
		{{ID: "a", Data: make([]byte, maxBytes+1), Topic: "t"}},
		{{ID: "a", Topic: string(make([]byte, 257))}},
	} {
		out, err := c.Transform(t.Context(), script(), in)
		require.ErrorIs(t, err, ErrInvalidArgument, "输入 %d", i)
		for _, v := range out {
			assert.Same(t, err, v.Err)
		}
	}
	_, err := c.Decode(t.Context(), ScriptRef{}, input(1))
	assert.ErrorIs(t, err, ErrInvalidArgument)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = c.Decode(ctx, script(), input(1))
	assert.ErrorIs(t, err, context.Canceled)
	_, err = c.RunDraft(ctx, script().TenantID, script().ProductID, "x", draftFunction, Input{ID: "t"})
	assert.ErrorIs(t, err, context.Canceled)
	ctx, cancel = context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err = c.Encode(ctx, script(), input(1))
	assert.ErrorIs(t, err, ErrNotSent)
	assert.ErrorIs(t, err, ErrPoolUnavailable)
	assert.True(t, c.PoolAvailable("p0"))
}

func TestPartialBatchFailure(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		err    error
		want   error
		code   int32
		reason string
	}{
		{errRPC(errorx.Unavailable(errorx.ReasonUnavailable, "unavailable")), ErrPoolUnavailable, 0, ""},
		{errRPC(errorx.NotFound("SCRIPT_NOT_FOUND", "missing")), nil, 6800, "not_found"},
		{errRPC(errorx.ResourceExhausted("SCRIPT_TENANT_BUSY", "busy")), ErrTenantOverloaded, 0, ""},
	} {
		t.Run(fmt.Sprint(tt.err), func(t *testing.T) {
			var calls atomic.Int32
			c := fakeClient(t, config(), map[string]*server{"p0": {run: func(_ context.Context, _ *scriptv1.ScriptRef, items []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, error) {
				if calls.Add(1) == 1 {
					return echo(items), nil
				}
				return nil, tt.err
			}}})
			in := input(64)
			out, err := c.Decode(t.Context(), script(), in)
			require.ErrorIs(t, err, tt.want)
			require.EqualValues(t, 2, calls.Load())
			require.Len(t, out, len(in))
			for i, v := range out {
				assert.Equal(t, in[i].ID, v.ID)
				if i < 16 {
					assert.EqualValues(t, 200, v.DeviceCode)
					assert.NoError(t, v.Err)
				} else {
					assert.Equal(t, tt.code, v.DeviceCode)
					assert.Equal(t, tt.reason, v.Reason)
					assert.Equal(t, err, v.Err)
				}
			}
		})
	}
}

func errRPC(err error) error {
	return grpcx.ToStatus(err, "script.iot", nil, nil).Err()
}

func TestStatuses(t *testing.T) {
	t.Parallel()
	tests := []struct {
		status     scriptv1.ScriptOutput_Status
		deviceCode int32
		reason     string
	}{
		{scriptv1.ScriptOutput_STATUS_OK, 200, ""},
		{scriptv1.ScriptOutput_STATUS_EXCEPTION, 6801, "exception"},
		{scriptv1.ScriptOutput_STATUS_TIMEOUT, 6802, "timeout"},
		{scriptv1.ScriptOutput_STATUS_OUTPUT_INVALID, 6801, "output_invalid"},
		{scriptv1.ScriptOutput_STATUS_OUTPUT_TOO_LARGE, 6801, "output_too_large"},
	}
	svc := &server{run: func(_ context.Context, _ *scriptv1.ScriptRef, items []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, error) {
		out := echo(items)
		for i, v := range out {
			v.Status = tests[i].status
			if i > 0 {
				v.ErrorMessage = "脚本出错"
				v.Data = nil
			}
		}
		return out, nil
	}}
	c := fakeClient(t, config(), map[string]*server{"p0": svc})
	out, err := c.Decode(t.Context(), script(), input(len(tests)))
	require.NoError(t, err)
	for i, tt := range tests {
		assert.Equal(t, tt.deviceCode, out[i].DeviceCode)
		assert.Equal(t, tt.reason, out[i].Reason)
		assert.Equal(t, tt.status, out[i].Status)
		if i > 0 {
			assert.Equal(t, "脚本出错", out[i].ErrorMessage)
		}
	}
}

func TestErrorTypes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		err    error
		want   error
		code   int32
		reason string
		trip   bool
	}{
		{errRPC(errorx.NotFound("SCRIPT_NOT_FOUND", "missing")), nil, 6800, "not_found", false},
		{errRPC(errorx.FailedPrecondition("SCRIPT_COMPILE_FAILED", "compile")), nil, 6801, "compile_failed", false},
		{errRPC(errorx.FailedPrecondition("SCRIPT_CIRCUIT_OPEN", "open")), nil, 6801, "circuit_open", false},
		{errRPC(errorx.ResourceExhausted("SCRIPT_TENANT_BUSY", "busy")), ErrTenantOverloaded, 0, "", false},
		{errRPC(errorx.InvalidArgument(errorx.ReasonInvalidArgument, "invalid")), ErrInvalidArgument, 0, "", false},
		{errRPC(errorx.Internal(errorx.ReasonInternal, "bad script").WithMetadata("cause", "source_mismatch")), ErrScriptCorrupted, 0, "", false},
		{errRPC(errorx.Internal(errorx.ReasonInternal, "panic")), ErrPoolUnavailable, 0, "", true},
		{errRPC(errorx.Unavailable(errorx.ReasonUnavailable, "server error")), ErrPoolUnavailable, 0, "", true},
		{errRPC(errorx.Internal(errorx.ReasonInternal, "bad").WithDomain("product.iot").WithMetadata("cause", "source_mismatch")), ErrPoolUnavailable, 0, "", true},
		{status.Error(codes.InvalidArgument, "no error domain"), ErrPoolUnavailable, 0, "", true},
		{status.Error(codes.PermissionDenied, "permission"), ErrPoolUnavailable, 0, "", true},
		{status.Error(codes.DeadlineExceeded, "network"), ErrPoolUnavailable, 0, "", true},
		{status.Error(codes.Unavailable, "offline"), ErrPoolUnavailable, 0, "", true},
		{status.Error(codes.Unimplemented, "unimplemented"), ErrPoolUnavailable, 0, "", true},
		{status.Error(codes.Unauthenticated, "denied"), ErrPoolUnavailable, 0, "", true},
		{status.Error(codes.Canceled, "remote cancellation"), ErrPoolUnavailable, 0, "", true},
	}
	for i, tt := range tests {
		t.Run(fmt.Sprintf("%02d %v", i, tt.err), func(t *testing.T) {
			var calls atomic.Int32
			cfg := config()
			cfg.PoolBreaker.Failures = 2
			svc := &server{run: func(_ context.Context, _ *scriptv1.ScriptRef, _ []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, error) {
				calls.Add(1)
				return nil, tt.err
			}}
			c := fakeClient(t, cfg, map[string]*server{"p0": svc})
			for range 5 {
				out, err := c.Encode(t.Context(), script(), input(4))
				require.ErrorIs(t, err, tt.want)
				if err != nil {
					assert.ErrorContains(t, err, "p0")
				}
				for _, v := range out {
					assert.Equal(t, tt.code, v.DeviceCode)
					assert.Equal(t, tt.reason, v.Reason)
					assert.Equal(t, scriptv1.ScriptOutput_STATUS_UNSPECIFIED, v.Status)
					assert.Equal(t, err, v.Err)
				}
			}
			if tt.trip {
				assert.EqualValues(t, 2, calls.Load())
			} else {
				assert.EqualValues(t, 5, calls.Load())
			}
			assert.Equal(t, !tt.trip, c.PoolAvailable("p0"))
		})
	}
}
