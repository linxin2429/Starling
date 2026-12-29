package server

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/internal/data"
	"github.com/linxin2429/Starling/services/scheduler/internal/service"
)

func registerAPI(a *app.App, cfg *conf.Config, m *data.Metrics, r service.Registrar, c service.Calendar) (
	*grpcx.Server, error,
) {
	keys, policies, err := authn.NewVerifierKeys(cfg.PrincipalToken.Keys)
	if err != nil {
		return nil, fmt.Errorf("scheduler: principal_token.keys: %w", err)
	}
	verifier, err := authn.NewPrincipalTokenVerifier(cfg.PrincipalToken.PrincipalTokenConfig, keys, a.Clock(),
		authn.WithKeyPolicies(policies))
	if err != nil {
		return nil, fmt.Errorf("scheduler: 内部令牌校验器: %w", err)
	}
	users := authz.New(authz.RoleProviderFunc(func(context.Context, string, string) (authz.Grant, error) {
		return authz.Grant{}, nil
	}), authz.WithStrictServiceScopes())
	methods := []string{
		schedulerv1.InternalService_ScheduleTimers_FullMethodName,
		schedulerv1.InternalService_ScheduleTimerIntents_FullMethodName,
		schedulerv1.InternalService_CancelTimers_FullMethodName,
		schedulerv1.InternalService_GetTimer_FullMethodName,
		schedulerv1.InternalService_UpsertCron_FullMethodName,
		schedulerv1.InternalService_DisableCron_FullMethodName,
		schedulerv1.InternalService_GetCron_FullMethodName,
		schedulerv1.InternalService_ListCronOccurrences_FullMethodName,
	}
	az, err := authz.NewCallerAuthorizer(users, cfg.Internal.Callers, methods, m.InternalCall)
	if err != nil {
		return nil, fmt.Errorf("scheduler: internal.callers: %w", err)
	}
	for caller, method := range az.Series() {
		m.InitCaller(caller, method)
	}
	messages := errorx.NewCatalog()
	authn.RegisterMessages(messages)
	messages.Register(errorx.LangEnUS, map[string]string{
		"CRON_REVISION_CONFLICT": "The calendar contents conflict with the current revision or effective time.",
	})
	gs, err := grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{
		Logger: a.Logger(), Registry: a.Metrics(), Health: a.Health(), Verifier: verifier, Authorizer: az,
		Catalog: messages, Domain: conf.Name + ".iot",
	}, grpc.UnaryInterceptor(countUnauthenticated(m)))
	if err != nil {
		return nil, fmt.Errorf("scheduler: gRPC 服务端: %w", err)
	}
	schedulerv1.RegisterInternalServiceServer(gs.GRPC(), service.NewInternalService(r, c, a.Clock(), m))
	return gs, nil
}

// 无令牌、无效令牌、非服务主体使用服务密钥签名等在白名单判定之前就会被拒绝，统一记 unknown。
func countUnauthenticated(m *data.Metrics) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		resp, err := next(ctx, req)
		if status.Code(err) == codes.Unauthenticated {
			switch info.FullMethod {
			case schedulerv1.InternalService_ScheduleTimers_FullMethodName,
				schedulerv1.InternalService_ScheduleTimerIntents_FullMethodName,
				schedulerv1.InternalService_CancelTimers_FullMethodName,
				schedulerv1.InternalService_GetTimer_FullMethodName,
				schedulerv1.InternalService_UpsertCron_FullMethodName,
				schedulerv1.InternalService_DisableCron_FullMethodName,
				schedulerv1.InternalService_GetCron_FullMethodName,
				schedulerv1.InternalService_ListCronOccurrences_FullMethodName:
				m.InternalCall(authz.UnknownCaller, info.FullMethod, authz.CallDenied)
			}
		}
		return resp, err
	}
}
