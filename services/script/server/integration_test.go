//go:build integration

package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/script/internal/biz"
)

const tenantB = "0190f1ce-1234-7000-8000-000000000012"

var workerPath string

// TestMain 用发布方式构建实际子进程，父进程保留竞态检测。测试结束后清除测试专用文件。
func TestMain(m *testing.M) {
	base := filepath.Join("..", "..", "..", "tmp")
	if err := os.MkdirAll(base, 0o700); err != nil {
		panic(err)
	}
	dir, err := os.MkdirTemp(base, "script-worker-")
	if err != nil {
		panic(err)
	}
	workerPath = filepath.Join(dir, "script")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	cmd := exec.CommandContext(ctx, "go", "build", "-o", workerPath, "../cmd/script")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	cancel()
	if err != nil {
		_ = os.RemoveAll(dir)
		panic(fmt.Errorf("构建 script 子进程失败: %w: %s", err, out))
	}
	code := m.Run()
	if err := os.RemoveAll(dir); err != nil {
		panic(err)
	}
	os.Exit(code)
}

type productServer struct {
	productv1.UnimplementedInternalServiceServer
	verifier *authn.PrincipalTokenVerifier
	mu       sync.Mutex
	calls    map[int64]int
	gate     chan struct{}
}

func (p *productServer) count(v int64) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls[v]
}

func (p *productServer) ResolveProductScript(ctx context.Context, req *productv1.ResolveProductScriptRequest) (*productv1.ProductScript, error) {
	tokens := metadata.ValueFromIncomingContext(ctx, grpcx.HeaderPrincipal)
	if len(tokens) != 1 {
		return nil, status.Error(codes.Unauthenticated, "缺少令牌")
	}
	who, err := p.verifier.VerifyPrincipalToken(ctx, tokens[0])
	if err != nil || who.Type != principal.TypeService || who.ID != "script" {
		return nil, status.Error(codes.PermissionDenied, "回源没有使用本服务的签名")
	}
	ref := req.GetProduct()
	if (ref.GetTenantId() != tenantA && ref.GetTenantId() != tenantB) || ref.GetProductId() != productA {
		return nil, status.Error(codes.InvalidArgument, "产品或租户无效")
	}
	version := req.GetVersion()
	p.mu.Lock()
	p.calls[version]++
	p.mu.Unlock()
	src := `function rawDataToProtocol(b){return [b.length]}
		function protocolToRawData(j){return [j.a]}
		function transformPayload(t,b){return [t,b.length]}`
	switch version {
	case 2:
		return &productv1.ProductScript{Version: version, Source: src, SourceSha256: "bad"}, nil
	case 3:
		return nil, status.Error(codes.Unavailable, "暂时不可用")
	case 4:
		return nil, grpcx.ToStatus(errorx.NotFound("PRODUCT_SCRIPT_NOT_FOUND", "无此版本"), "product.iot", nil, nil).Err()
	case 5:
		src = "function protocolToRawData(j){return new Uint8Array(262144)}"
	case 6:
		src = "function unused(){return 7n**300000000n} function rawDataToProtocol(){return {}}"
	case 7:
		select {
		case <-p.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	case 8:
		src = "function bad("
	case 9:
		src = "function transformPayload(){return [1]}"
	case 10:
		src = `function run(n,encode) {
			switch(n) {
			case 1: throw new Error("secret");
			case 2: while(true){}
			case 3: return 1;
			case 4: return encode?new Uint8Array(262145):["x".repeat(262145)];
			}
			return [8]
		}
		function rawDataToProtocol(b){return run(b[5]-48,false)}
		function protocolToRawData(j){return run(j.n,true)}
		function transformPayload(t,b){return run(b[5]-48,false)}`
	case 11:
		src = "function rawDataToProtocol() { while(true){} }"
	}
	sum := sha256.Sum256([]byte(src))
	return &productv1.ProductScript{Version: version, Source: src, SourceSha256: hex.EncodeToString(sum[:])}, nil
}

type serviceEnv struct {
	source *productServer
	client scriptv1.InternalServiceClient
	tokens map[string]string
}

func prepare(t *testing.T) *serviceEnv {
	t.Helper()
	cfg, keys := settings(t)
	a := application(t, &cfg)
	scriptKey := keys["script"]
	trust, err := authn.NewKeySet(nil, scriptKey.Public())
	require.NoError(t, err)
	verifier, err := authn.NewPrincipalTokenVerifier(cfg.PrincipalToken.PrincipalTokenConfig, trust, a.Clock())
	require.NoError(t, err)
	source := &productServer{verifier: verifier, calls: make(map[int64]int), gate: make(chan struct{})}
	ps := grpc.NewServer()
	productv1.RegisterInternalServiceServer(ps, source)
	productLn := bufconn.Listen(1 << 20)
	stopped := make(chan error, 1)
	go func() { stopped <- ps.Serve(productLn) }()
	t.Cleanup(func() {
		ps.Stop()
		require.NoError(t, <-stopped)
	})
	ln := bufconn.Listen(1 << 20)
	h, err := register(t.Context(), a, &cfg, host{
		executable:  workerPath,
		listen:      func(context.Context, string, string) (net.Listener, error) { return ln, nil },
		productOpts: []grpc.DialOption{grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return productLn.DialContext(ctx) })},
	})
	require.NoError(t, err)
	require.NotEmpty(t, h.GRPCAddr())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- h.Run(ctx) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })
	cc := dial(t, ln)
	health := healthv1.NewHealthClient(cc)
	require.Eventually(t, func() bool {
		call, stop := context.WithTimeout(ctx, 200*time.Millisecond)
		defer stop()
		res, err := health.Check(call, &healthv1.HealthCheckRequest{})
		return err == nil && res.GetStatus() == healthv1.HealthCheckResponse_SERVING
	}, 4*time.Second, 20*time.Millisecond)
	require.NotEmpty(t, h.AdminAddr())
	env := &serviceEnv{source: source, client: scriptv1.NewInternalServiceClient(cc), tokens: make(map[string]string)}
	for name, key := range keys {
		env.tokens[name] = issue(t, key, &principal.Principal{ID: name, Type: principal.TypeService})
	}
	env.tokens["forged"] = issue(t, keys["processor"], &principal.Principal{ID: "product", Type: principal.TypeService})
	env.tokens["user"] = issue(t, keys["processor"], &principal.Principal{ID: "user", TenantID: tenantA, Type: principal.TypeUser})
	return env
}

func issue(t *testing.T, key authn.SigningKey, p *principal.Principal) string {
	t.Helper()
	keys, err := authn.NewKeySet(&key)
	require.NoError(t, err)
	issuer, err := authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), keys, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	token, _, err := issuer.Issue(p)
	require.NoError(t, err)
	return token
}

func (e *serviceEnv) call(ctx context.Context, caller string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, grpcx.HeaderPrincipal, e.tokens[caller])
}

func (e *serviceEnv) decode(ctx context.Context, tenant string, version int64) error {
	r, err := e.client.DecodeRaw(e.call(ctx, "processor"), &scriptv1.DecodeRawRequest{
		Script: &scriptv1.ScriptRef{TenantId: tenant, ProductId: productA, Version: version},
		Inputs: []*scriptv1.ScriptInput{{Id: "data", Data: []byte{1, 2}}},
	})
	if err != nil {
		return grpcx.FromError(err)
	}
	if len(r.Outputs) != 1 || r.Outputs[0].GetId() != "data" || string(r.Outputs[0].GetData()) != "[2]" {
		return errors.New("未得到解码结果")
	}
	return nil
}

func TestServiceIntegration(t *testing.T) {
	e := prepare(t)
	t.Run("cache", func(t *testing.T) { e.testCache(t) })
	t.Run("access", func(t *testing.T) { e.testAccess(t) })
	t.Run("size", func(t *testing.T) { e.testBatchLimit(t) })
	t.Run("draft", func(t *testing.T) { e.testDraft(t) })
	t.Run("breaker", func(t *testing.T) { e.testBreaker(t) })
	t.Run("statuses", func(t *testing.T) { e.testStatuses(t) })
	t.Run("loop", func(t *testing.T) { e.testLoop(t) })
}

func (e *serviceEnv) testStatuses(t *testing.T) {
	ref := &scriptv1.ScriptRef{TenantId: tenantA, ProductId: productA, Version: 10}
	inputs := make([]*scriptv1.ScriptInput, 6)
	for i := range inputs {
		inputs[i] = &scriptv1.ScriptInput{Id: strconv.Itoa(i), Data: []byte(fmt.Sprintf(`{"n":%d}`, i)), Topic: "test"}
	}
	check := func(outputs []*scriptv1.ScriptOutput, err error) {
		t.Helper()
		require.NoError(t, err)
		require.Len(t, outputs, len(inputs))
		for i, expected := range []scriptv1.ScriptOutput_Status{
			scriptv1.ScriptOutput_STATUS_OK, scriptv1.ScriptOutput_STATUS_EXCEPTION, scriptv1.ScriptOutput_STATUS_TIMEOUT,
			scriptv1.ScriptOutput_STATUS_OUTPUT_INVALID, scriptv1.ScriptOutput_STATUS_OUTPUT_TOO_LARGE, scriptv1.ScriptOutput_STATUS_OK,
		} {
			require.Equal(t, inputs[i].Id, outputs[i].Id)
			require.Equal(t, expected, outputs[i].Status, outputs[i].ErrorMessage)
			require.NotContains(t, outputs[i].ErrorMessage, "secret")
		}
	}
	ctx := e.call(t.Context(), "processor")
	a, err := e.client.DecodeRaw(ctx, &scriptv1.DecodeRawRequest{Script: ref, Inputs: inputs})
	check(a.GetOutputs(), err)
	b, err := e.client.EncodeRaw(ctx, &scriptv1.EncodeRawRequest{Script: ref, Inputs: inputs})
	check(b.GetOutputs(), err)
	c, err := e.client.TransformPayload(ctx, &scriptv1.TransformPayloadRequest{Script: ref, Inputs: inputs})
	check(c.GetOutputs(), err)
}

func (e *serviceEnv) testLoop(t *testing.T) {
	inputs := make([]*scriptv1.ScriptInput, biz.MaxItems)
	for i := range inputs {
		inputs[i] = &scriptv1.ScriptInput{Id: strconv.Itoa(i)}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	clk := clock.Real()
	start := clk.Now()
	_, err := e.client.DecodeRaw(e.call(ctx, "processor"), &scriptv1.DecodeRawRequest{
		Script: &scriptv1.ScriptRef{TenantId: tenantA, ProductId: productA, Version: 11}, Inputs: inputs,
	})
	elapsed := clk.Since(start)
	t.Logf("256 条死循环输入实际耗时 %s", elapsed)
	require.ErrorIs(t, grpcx.FromError(err), biz.ErrCircuitOpen)
	require.Less(t, elapsed, biz.BatchTimeout)
	require.NoError(t, e.decode(ctx, tenantB, 1))
}

func (e *serviceEnv) testCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for range 2 {
		require.NoError(t, e.decode(ctx, tenantA, 1))
	}
	require.Equal(t, 1, e.source.count(1))
	for _, tc := range []struct {
		version int64
		target  *errorx.Error
		calls   int
	}{
		{2, biz.ErrSourceMismatch, 1},
		{3, biz.ErrUnavailable, 2},
		{4, biz.ErrScriptNotFound, 1},
		{8, biz.ErrCompileFailed, 1},
		{9, biz.ErrCompileFailed, 1},
	} {
		for range 2 {
			err := e.decode(ctx, tenantA, tc.version)
			require.ErrorIs(t, err, tc.target)
			v, ok := errors.AsType[*errorx.Error](err)
			require.True(t, ok)
			require.Equal(t, "script.iot", v.Domain())
			switch tc.version {
			case 2:
				require.Equal(t, "source_mismatch", v.Metadata()["cause"])
			case 3:
				require.Equal(t, "2000", v.Metadata()["retry_after_ms"])
			}
		}
		require.Equal(t, tc.calls, e.source.count(tc.version))
	}
	var g errgroup.Group
	for range 12 {
		g.Go(func() error { return e.decode(ctx, tenantA, 7) })
	}
	require.Eventually(t, func() bool { return e.source.count(7) > 0 }, time.Second, 5*time.Millisecond)
	close(e.source.gate)
	require.NoError(t, g.Wait())
	require.Equal(t, 1, e.source.count(7))
}

func (e *serviceEnv) testAccess(t *testing.T) {
	ctx := t.Context()
	ref := &scriptv1.ScriptRef{TenantId: tenantA, ProductId: productA, Version: 1}
	input := []*scriptv1.ScriptInput{{Id: "msg", Data: []byte(`{"a":8}`), Topic: "custom"}}
	for _, who := range []string{"forged", "user", "script", "command", "processor"} {
		r, err := e.client.EncodeRaw(e.call(ctx, who), &scriptv1.EncodeRawRequest{Script: ref, Inputs: input})
		if who == "processor" || who == "command" {
			require.NoError(t, err)
			require.Equal(t, []byte{8}, r.Outputs[0].Data)
		} else {
			require.Equal(t, codes.Unauthenticated, status.Code(err))
		}
	}
	req := &scriptv1.TransformPayloadRequest{Script: ref, Inputs: input}
	_, err := e.client.TransformPayload(e.call(ctx, "command"), req)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	r, err := e.client.TransformPayload(e.call(ctx, "processor"), req)
	require.NoError(t, err)
	require.Equal(t, `["custom",7]`, string(r.Outputs[0].Data))
	input[0].Topic = ""
	_, err = e.client.TransformPayload(e.call(ctx, "processor"), req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func (e *serviceEnv) testBatchLimit(t *testing.T) {
	inputs := make([]*scriptv1.ScriptInput, 65)
	for i := range inputs {
		inputs[i] = &scriptv1.ScriptInput{Id: strconv.Itoa(i), Data: []byte("{}")}
	}
	r, err := e.client.EncodeRaw(e.call(t.Context(), "command"), &scriptv1.EncodeRawRequest{
		Script: &scriptv1.ScriptRef{TenantId: tenantA, ProductId: productA, Version: 5}, Inputs: inputs,
	})
	require.NoError(t, err)
	require.Len(t, r.Outputs, 65)
	for i, v := range r.Outputs {
		require.Equal(t, strconv.Itoa(i), v.Id)
		if i < 64 {
			require.Equal(t, scriptv1.ScriptOutput_STATUS_OK, v.Status)
			require.Len(t, v.Data, biz.MaxPayload)
		} else {
			require.Equal(t, scriptv1.ScriptOutput_STATUS_OUTPUT_TOO_LARGE, v.Status)
		}
	}
}

func (e *serviceEnv) testDraft(t *testing.T) {
	const decode = scriptv1.RunDraftScriptRequest_FUNCTION_RAW_TO_PROTOCOL
	const encode = scriptv1.RunDraftScriptRequest_FUNCTION_PROTOCOL_TO_RAW
	for _, tc := range []struct {
		src    string
		status scriptv1.ScriptOutput_Status
		fns    []scriptv1.RunDraftScriptRequest_Function
	}{
		{"function bad(", scriptv1.ScriptOutput_STATUS_COMPILE_ERROR, nil},
		{"throw 'secret'", scriptv1.ScriptOutput_STATUS_EXCEPTION, nil},
		{"while(true){}", scriptv1.ScriptOutput_STATUS_TIMEOUT, nil},
		{"const protocolToRawData = () => [1]", scriptv1.ScriptOutput_STATUS_COMPILE_ERROR, []scriptv1.RunDraftScriptRequest_Function{encode}},
		{"let rawDataToProtocol=b=>{if(!b.length)throw 'secret'}; function protocolToRawData(){return [1]}", scriptv1.ScriptOutput_STATUS_EXCEPTION, []scriptv1.RunDraftScriptRequest_Function{decode, encode}},
	} {
		r, err := e.client.RunDraftScript(e.call(t.Context(), "product"), &scriptv1.RunDraftScriptRequest{
			TenantId: tenantA, ProductId: productA, Source: tc.src, ScriptFunction: decode, Input: &scriptv1.ScriptInput{Id: "draft"},
		})
		require.NoError(t, err)
		require.Equal(t, tc.status, r.Output.Status, r.Output.ErrorMessage)
		require.NotContains(t, r.Output.ErrorMessage, "secret")
		require.Equal(t, tc.fns, r.ImplementedFunctions)
	}
}

func (e *serviceEnv) testBreaker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for range 5 {
		other := make(chan error, 1)
		go func() { other <- e.decode(ctx, tenantB, 1) }()
		err := e.decode(ctx, tenantA, 6)
		require.ErrorIs(t, err, biz.ErrCompileFailed)
		require.NoError(t, <-other)
	}
	require.ErrorIs(t, e.decode(ctx, tenantA, 6), biz.ErrCircuitOpen)
	require.NoError(t, e.decode(ctx, tenantB, 1))
	require.Equal(t, 1, e.source.count(6))
}
