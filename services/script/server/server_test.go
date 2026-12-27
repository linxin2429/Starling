package server

import (
	"context"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/script/conf"
	"github.com/linxin2429/Starling/services/script/internal/biz"
	"github.com/linxin2429/Starling/services/script/internal/data"
	"github.com/linxin2429/Starling/services/script/internal/service"
)

const (
	tenantA  = "0190f1ce-1234-7000-8000-000000000011"
	productA = "0190f1ce-1234-7000-8000-000000000099"
)

func settings(t *testing.T) (conf.Config, map[string]authn.SigningKey) {
	t.Helper()
	cfg := conf.DefaultConfig()
	cfg.Pool.Name = "p0"
	cfg.GRPC.Addr = "127.0.0.1:0"
	cfg.App.Admin.Addr = "127.0.0.1:0"
	cfg.App.Env = app.EnvTest
	cfg.App.Shutdown.DrainDelay = 0
	cfg.Exec.Slots = 2
	cfg.Tenant.MaxConcurrency = 1
	cfg.Product.Target = "passthrough:///product"
	cfg.Product.MaxAttempts = 1
	keys := map[string]authn.SigningKey{}
	cfg.PrincipalToken.Keys = make(map[string]authn.VerifierKeyConfig)
	for _, name := range []string{"processor", "product", "command", "script"} {
		key, err := authn.GenerateSigningKey()
		require.NoError(t, err)
		key.ID = name + "dev1"
		keys[name] = key
		if name == "script" {
			pem, err := key.MarshalPEM()
			require.NoError(t, err)
			cfg.ServiceToken.Keys = map[string]conf.ServiceKey{key.ID: {PrivateKey: string(pem)}}
			continue
		}
		pub, err := authn.MarshalPublicKeyPEM(key.Public().Key)
		require.NoError(t, err)
		cfg.PrincipalToken.Keys[key.ID] = authn.VerifierKeyConfig{PublicKey: string(pub), Service: name, PrincipalTypes: []string{"service"}}
	}
	return cfg, keys
}

func application(t *testing.T, cfg *conf.Config) *app.App {
	t.Helper()
	a, err := app.New(t.Context(), cfg.App, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, a.Close(context.WithoutCancel(t.Context()))) })
	return a
}

func TestStartupFailure(t *testing.T) {
	cfg, _ := settings(t)
	a := application(t, &cfg)
	_, err := register(t.Context(), a, &cfg, host{executable: filepath.Join(t.TempDir(), "missing")})
	require.ErrorContains(t, err, "启动执行池")
	cfg.Pool.Name = ""
	_, err = New(t.Context(), &cfg, app.WithoutDefaultLogger())
	require.ErrorContains(t, err, "pool.name")
	c := WorkerCommand()
	require.True(t, c.Hidden)
	c.SetErr(io.Discard)
	c.SetOut(io.Discard)
	c.SetArgs([]string{"--memory-limit-bytes=0"})
	require.ErrorContains(t, c.ExecuteContext(t.Context()), "内存限制")
}

type verifiedCaller struct{}

// 只替代验签步骤，单独覆盖已验明身份后的 API-121 与内部权限矩阵。实际令牌绑定另在集成测试检查。
func (verifiedCaller) VerifyPrincipalToken(_ context.Context, name string) (*principal.Principal, error) {
	p := &principal.Principal{ID: name, Type: principal.TypeService, TenantID: tenantA}
	switch name {
	case "user":
		p.Type = principal.TypeUser
	case "app":
		p.Type = principal.TypeApp
	}
	return p, nil
}

type success struct{}

func (success) Execute(context.Context, biz.Batch) ([]biz.Result, error) {
	return []biz.Result{{Status: biz.OK}}, nil
}

func dial(t *testing.T, ln *bufconn.Listener) *grpc.ClientConn {
	t.Helper()
	cc, err := grpc.NewClient("passthrough:///script", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(17<<20)), grpc.WithDisableRetry())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cc.Close()) })
	return cc
}

func TestAuthorization(t *testing.T) {
	cfg, _ := settings(t)
	a := application(t, &cfg)
	m, err := data.NewMetrics(a.Metrics(), a.Clock(), a.Logger(), cfg.Pool.Name, cfg.Exec.Slots)
	require.NoError(t, err)
	srv, err := transport(a, &cfg, m, verifiedCaller{})
	require.NoError(t, err)
	scriptv1.RegisterInternalServiceServer(srv.GRPC(), service.New(a.Clock(), success{}))
	ln := bufconn.Listen(1 << 20)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, ln) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })
	c := scriptv1.NewInternalServiceClient(dial(t, ln))
	ref := &scriptv1.ScriptRef{TenantId: tenantA, ProductId: productA, Version: 1}
	in := []*scriptv1.ScriptInput{{Id: "1", Topic: "t", Data: []byte("{}")}}
	for _, caller := range []string{"processor", "command", "product", "other", "user", "app"} {
		t.Run(caller, func(t *testing.T) {
			call := metadata.AppendToOutgoingContext(ctx, grpcx.HeaderPrincipal, caller)
			check := func(allowed bool, err error) {
				t.Helper()
				if allowed {
					require.NoError(t, err)
				} else {
					require.Equal(t, codes.PermissionDenied, status.Code(err))
				}
			}
			_, err := c.DecodeRaw(call, &scriptv1.DecodeRawRequest{Script: ref, Inputs: in})
			check(caller == "processor", err)
			_, err = c.EncodeRaw(call, &scriptv1.EncodeRawRequest{Script: ref, Inputs: in})
			check(caller == "processor" || caller == "command", err)
			_, err = c.TransformPayload(call, &scriptv1.TransformPayloadRequest{Script: ref, Inputs: in})
			check(caller == "processor", err)
			_, err = c.RunDraftScript(call, &scriptv1.RunDraftScriptRequest{
				TenantId: tenantA, ProductId: productA, Source: "x",
				Input: in[0], ScriptFunction: scriptv1.RunDraftScriptRequest_FUNCTION_RAW_TO_PROTOCOL,
			})
			check(caller == "product", err)
		})
	}
	_, err = c.DecodeRaw(ctx, &scriptv1.DecodeRawRequest{Script: ref, Inputs: in})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}
