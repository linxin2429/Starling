package server

import (
	"context"
	"fmt"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

func (w *wiring) registerAPI(ctx context.Context) error {
	a, cfg := w.app, w.cfg
	reader, err := tdx.OpenReader(ctx, cfg.ReaderConfig(), w.tdDeps("reader"), tdx.WithLazyConnect())
	if err != nil {
		return fmt.Errorf("data: 创建查询连接: %w", err)
	}
	w.reader = reader
	a.OnStop("tdengine-reader", func(context.Context) error { return reader.Close() })
	w.leases = iamclient.NewGrantLeases(w.iam, a.Clock())
	handlers := append(w.leases.Handlers(),
		iamclient.NewPermissionHandler(w.authorizer, nil, iamclient.DefaultMaxVersionJump),
	)
	permissions, err := iamclient.NewBroadcast(w.mq, a.Logger(), handlers, iamclient.WithRegisterer(a.Metrics()))
	if err != nil {
		return fmt.Errorf("data: 创建权限广播组件: %w", err)
	}
	a.Add(permissions)
	if err := w.newGRPC(); err != nil {
		return err
	}
	if err := registerQuery(w); err != nil {
		return err
	}
	if err := w.addRollupAPI(w.control.RegisterInspection); err != nil {
		return err
	}
	if err := w.addInspection(); err != nil {
		return err
	}
	return registerDLQ(ctx, w)
}

func (w *wiring) newGRPC() error {
	cfg := w.cfg
	keys, policies, err := authn.NewVerifierKeys(cfg.PrincipalToken.Keys)
	if err != nil {
		return fmt.Errorf("data: 创建验签密钥集: %w", err)
	}
	verifier, err := authn.NewPrincipalTokenVerifier(cfg.PrincipalToken.PrincipalTokenConfig, keys,
		w.app.Clock(), authn.WithKeyPolicies(policies))
	if err != nil {
		return fmt.Errorf("data: 创建内部令牌校验器: %w", err)
	}
	messages := errorx.NewCatalog()
	service.RegisterMessages(messages)
	authn.RegisterMessages(messages)
	az, err := w.internalAuthorizer()
	if err != nil {
		return err
	}
	w.grpc, err = grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{
		Logger: w.app.Logger(), Registry: w.app.Metrics(), Health: w.app.Health(), Verifier: verifier,
		Authorizer: az, Catalog: messages, Domain: conf.Name + ".iot",
	})
	if err != nil {
		return fmt.Errorf("data: 创建 gRPC 服务端: %w", err)
	}
	return nil
}
