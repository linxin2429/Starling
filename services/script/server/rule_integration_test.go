//go:build integration

package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/script/conf"
	"github.com/linxin2429/Starling/services/script/internal/biz"
)

const ruleCode = `let count=0;
function transform(x){
	if (x.loop) while (true) {}
	if (x.fail) throw new Error("never_log");
	return [{count:count++,v:x.t,clock:typeof Date,random:typeof Math.random}];
}`

type ruleServer struct {
	rulev1.UnimplementedInternalServiceServer
	verifier *authn.PrincipalTokenVerifier
	calls    atomic.Int32
}

func (s *ruleServer) ResolveRuleScript(ctx context.Context, req *rulev1.ResolveRuleScriptRequest) (*rulev1.ResolveRuleScriptResponse, error) {
	tokens := metadata.ValueFromIncomingContext(ctx, grpcx.HeaderPrincipal)
	if len(tokens) != 1 {
		return nil, status.Error(codes.Unauthenticated, "缺少独立身份")
	}
	who, err := s.verifier.VerifyPrincipalToken(ctx, tokens[0])
	if err != nil || who.Type != principal.TypeService || who.ID != "script" {
		return nil, status.Error(codes.PermissionDenied, "签发方不是规则池")
	}
	if req.GetTenantId() != tenantA || req.GetRuleId() != productA {
		return nil, status.Error(codes.NotFound, "没有该版本")
	}
	s.calls.Add(1)
	hash := sha256.Sum256([]byte(ruleCode))
	return &rulev1.ResolveRuleScriptResponse{Source: ruleCode, SourceSha256: hex.EncodeToString(hash[:])}, nil
}

func ruleFixture(t *testing.T) (*ruleServer, *serviceEnv) {
	t.Helper()
	cfg, keys := settings(t)
	cfg.Pool.Name = "r0"
	cfg.Rule.Target = "passthrough:///rule"
	cfg.Internal.Callers = map[string][]string{"rule": {"script:ruleScript:batchTransform", "script:ruleScript:runDraft"}}
	cfg.ServiceToken.Active = "scriptr0dev1"
	cfg.ServiceToken.Keys = map[string]conf.ServiceKey{"scriptr0dev1": cfg.ServiceToken.Keys["scriptdev1"]}
	scriptKey := keys["script"]
	scriptKey.ID = cfg.ServiceToken.Active
	ruleKey, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	ruleKey.ID = "ruledev1"
	pub, err := authn.MarshalPublicKeyPEM(ruleKey.Public().Key)
	require.NoError(t, err)
	cfg.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{"ruledev1": {Service: "rule", PublicKey: string(pub), PrincipalTypes: []string{"service"}}}
	a := application(t, &cfg)
	trust, err := authn.NewKeySet(nil, scriptKey.Public())
	require.NoError(t, err)
	v, err := authn.NewPrincipalTokenVerifier(cfg.PrincipalToken.PrincipalTokenConfig, trust, a.Clock())
	require.NoError(t, err)
	source := &ruleServer{verifier: v}
	srv := grpc.NewServer()
	rulev1.RegisterInternalServiceServer(srv, source)
	backend := bufconn.Listen(1 << 20)
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Serve(backend) }()
	t.Cleanup(func() { srv.Stop(); require.NoError(t, <-stopped) })
	ln := bufconn.Listen(1 << 20)
	h, err := register(t.Context(), a, &cfg, host{
		executable:  workerPath,
		listen:      func(context.Context, string, string) (net.Listener, error) { return ln, nil },
		productOpts: []grpc.DialOption{grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return backend.DialContext(ctx) })},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- h.Run(ctx) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })
	env := &serviceEnv{client: scriptv1.NewInternalServiceClient(dial(t, ln)), tokens: map[string]string{}}
	env.tokens["rule"] = issue(t, ruleKey, &principal.Principal{ID: "rule", Type: principal.TypeService})
	env.tokens["processor"] = issue(t, keys["processor"], &principal.Principal{ID: "processor", Type: principal.TypeService})
	return source, env
}

func TestRuleServiceIntegration(t *testing.T) {
	src, e := ruleFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	hash := sha256.Sum256([]byte(ruleCode))
	ref := &scriptv1.RuleScriptRef{TenantId: tenantA, RuleId: productA, VersionId: idgen.NewString(), NodeId: "sensor", SourceSha256: hex.EncodeToString(hash[:])}
	req := &scriptv1.BatchTransformRuleRequest{Script: ref, Inputs: []*scriptv1.ScriptInput{
		{Id: "a", Data: []byte(`{"t":1}`)},
		{Id: "b", Data: []byte(`{"fail":true}`)},
		{Id: "c", Data: []byte(`{"loop":true}`)},
		{Id: "d", Data: []byte(`{"t":2}`)},
	}}
	_, err := e.client.BatchTransformRule(e.call(ctx, "processor"), req)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = e.client.EncodeRaw(e.call(ctx, "rule"), &scriptv1.EncodeRawRequest{
		Script: &scriptv1.ScriptRef{TenantId: tenantA, ProductId: productA, Version: 1}, Inputs: req.Inputs,
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	caller := e.call(ctx, "rule")
	for range 2 {
		out, err := e.client.BatchTransformRule(caller, req)
		require.NoError(t, err)
		require.Len(t, out.Outputs, 4)
		require.JSONEq(t, `[{"count":0,"v":1,"clock":"undefined","random":"undefined"}]`, string(out.Outputs[0].GetData()))
		require.Equal(t, scriptv1.ScriptOutput_STATUS_EXCEPTION, out.Outputs[1].GetStatus())
		require.NotContains(t, out.Outputs[1].GetErrorMessage(), "never_log")
		require.Equal(t, scriptv1.ScriptOutput_STATUS_TIMEOUT, out.Outputs[2].GetStatus())
		require.JSONEq(t, `[{"count":0,"v":2,"clock":"undefined","random":"undefined"}]`, string(out.Outputs[3].GetData()))
	}
	require.Equal(t, int32(1), src.calls.Load())
	for _, code := range []string{"const transform=x=>[x.t]", "function invalid("} {
		out, err := e.client.RunDraftRuleScript(caller, &scriptv1.RunDraftRuleScriptRequest{
			TenantId: tenantA, RuleId: productA, NodeId: ref.GetNodeId(), Source: code, Input: req.Inputs[0],
		})
		require.NoError(t, err)
		if strings.HasPrefix(code, "const") {
			require.JSONEq(t, "[1]", string(out.GetOutput().GetData()))
		} else {
			require.Equal(t, scriptv1.ScriptOutput_STATUS_COMPILE_ERROR, out.GetOutput().GetStatus())
		}
	}
	require.Equal(t, int32(1), src.calls.Load())
	ref.SourceSha256 = strings.Repeat("b", 64)
	_, err = e.client.BatchTransformRule(caller, req)
	require.ErrorIs(t, grpcx.FromError(err), biz.ErrSourceMismatch)
	require.Equal(t, int32(2), src.calls.Load())
}

func TestRuleMemoryIsolation(t *testing.T) {
	product := prepare(t)
	src, rule := ruleFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	checkProduct := func() {
		t.Helper()
		require.NoError(t, product.decode(ctx, tenantA, 1))
	}
	hash := sha256.Sum256([]byte(ruleCode))
	ref := &scriptv1.RuleScriptRef{
		TenantId: tenantA, RuleId: productA, VersionId: idgen.NewString(),
		NodeId: "sensor", SourceSha256: hex.EncodeToString(hash[:]),
	}
	input := &scriptv1.ScriptInput{Id: "data", Data: []byte(`{"t":3}`)}
	caller := rule.call(ctx, "rule")
	checkRule := func() {
		t.Helper()
		r, err := rule.client.BatchTransformRule(caller, &scriptv1.BatchTransformRuleRequest{
			Script: ref, Inputs: []*scriptv1.ScriptInput{input},
		})
		require.NoError(t, err)
		require.Len(t, r.GetOutputs(), 1)
		require.JSONEq(t, `[{"count":0,"v":3,"clock":"undefined","random":"undefined"}]`, string(r.Outputs[0].GetData()))
	}
	// 故意复用租户和对象 ID。触发一次子进程内存限制，两个服务端及其源码缓存均应继续可用。
	checkProduct()
	checkRule()
	output, err := rule.client.RunDraftRuleScript(caller, &scriptv1.RunDraftRuleScriptRequest{
		TenantId: tenantA, RuleId: productA, NodeId: ref.GetNodeId(), Input: input,
		Source: `const transform = () => ["never_log".repeat(60000000)]`,
	})
	require.NoError(t, err)
	require.Equal(t, scriptv1.ScriptOutput_STATUS_EXCEPTION, output.GetOutput().GetStatus())
	require.Contains(t, output.GetOutput().GetErrorMessage(), "内存")
	require.NotContains(t, output.GetOutput().GetErrorMessage(), "never_log")
	require.Empty(t, output.GetOutput().GetData())
	checkRule()
	checkProduct()
	require.Equal(t, int32(1), src.calls.Load())
}
