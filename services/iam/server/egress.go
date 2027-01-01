package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	egressv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/egress/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/conf"
)

type egressAuthorizer struct{}

func (egressAuthorizer) Authorize(_ context.Context, p *principal.Principal, permission string) error {
	if p.Type == principal.TypeService && p.ID == conf.Name {
		switch permission {
		case "iam:oidcCode:exchange", "iam:oidcMetadata:read", "iam:ldapCredential:verify", "iam:ldapUser:read":
			return nil
		}
	}
	return errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用方无权调用身份源接口")
}

// 出站单元不进入主单元的 openInfra，避免加载数据库、消息、密钥和令牌签发组件。
func newEgress(ctx context.Context, cfg conf.EgressConfig) (_ *Handle, err error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	a, err := app.New(ctx, cfg.App)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, a.Close(context.WithoutCancel(ctx)))
		}
	}()
	keys, policies, err := authn.NewVerifierKeys(cfg.PrincipalToken.Keys)
	if err != nil {
		return nil, err
	}
	token := authn.DefaultPrincipalTokenConfig()
	token.Audience = "iot-internal-iam-egress"
	v, err := authn.NewPrincipalTokenVerifier(token, keys, a.Clock(), authn.WithKeyPolicies(policies))
	if err != nil {
		return nil, err
	}
	gs, err := grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{
		Logger: a.Logger(), Registry: a.Metrics(), Health: a.Health(), Domain: "iam.iot",
		Verifier: v, Authorizer: egressAuthorizer{}, TrustedClientInfoIssuers: []string{},
	})
	if err != nil {
		return nil, err
	}
	// IA-06 启用身份源访问前，已鉴权的四个方法均明确返回 UNIMPLEMENTED。
	egressv1.RegisterInternalServiceServer(gs.GRPC(), egressv1.UnimplementedInternalServiceServer{})
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", cfg.GRPC.Addr)
	if err != nil {
		return nil, fmt.Errorf("iam-egress: 监听 gRPC %s: %w", cfg.GRPC.Addr, err)
	}
	a.Add(app.ComponentFunc("grpc", func(ctx context.Context) error { return gs.Serve(ctx, ln) }))
	return &Handle{app: a, grpcLn: ln}, nil
}
