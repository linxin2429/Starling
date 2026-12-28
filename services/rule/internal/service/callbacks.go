package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

func serviceActor(ctx context.Context, tenant, caller string) (catalog.Actor, error) {
	p, ok := principal.From(ctx)
	if !ok || !p.IsService() || p.ID != caller || p.IssuedBy != caller || !validID(tenant) ||
		p.TenantID != "" && p.TenantID != tenant || p.HomeTenantID != "" || p.PlatformAdmin {
		return catalog.Actor{}, catalog.ErrDenied
	}
	return catalog.Actor{TenantID: tenant, Type: "SERVICE", ID: caller}, nil
}

func (s *Service) callback(ctx context.Context, tenant, caller string) (func(), error) {
	if _, err := serviceActor(ctx, tenant, caller); err != nil {
		return nil, err
	}
	select {
	case s.Callbacks <- struct{}{}:
		return func() { <-s.Callbacks }, nil
	default:
		return nil, errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "规则授权回调繁忙")
	}
}

// ResolveRuleScript 只允许脚本池读取已发布节点引用的源码，并对密文解密结果再次校验。
func (s *Service) ResolveRuleScript(
	ctx context.Context,
	in *rulev1.ResolveRuleScriptRequest,
) (*rulev1.ResolveRuleScriptResponse, error) {
	a, err := serviceActor(ctx, in.GetTenantId(), "script")
	if err != nil {
		return nil, err
	}
	ch, err := change(ctx, a, in)
	if err != nil {
		return nil, err
	}
	source, err := s.Catalog.ResolveScript(
		ctx,
		ch,
		in.GetRuleId(),
		in.GetVersionId(),
		in.GetNodeId(),
		in.GetSourceSha256(),
	)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256([]byte(source))
	if hex.EncodeToString(digest[:]) != in.GetSourceSha256() {
		return nil, catalog.ErrIncomplete
	}
	return &rulev1.ResolveRuleScriptResponse{Source: source, SourceSha256: in.GetSourceSha256()}, nil
}

// AuthorizeCommandDispatch 核对已登记的动作、目标和请求摘要，签发至多一秒的本次许可。
func (s *Service) AuthorizeCommandDispatch(
	ctx context.Context,
	in *rulev1.AuthorizeCommandDispatchRequest,
) (*rulev1.AuthorizeCommandDispatchResponse, error) {
	release, err := s.callback(ctx, in.GetTenantId(), "command")
	if err != nil {
		return nil, err
	}
	defer release()
	p, err := s.Runtime.AuthorizeCommandDispatch(
		ctx,
		in.GetTenantId(),
		in.GetActionId(),
		in.GetDeviceId(),
		in.GetVersionId(),
		in.GetRequestHash(),
	)
	if errorx.IsCode(err, errorx.CodePermissionDenied) {
		return &rulev1.AuthorizeCommandDispatchResponse{}, nil
	}
	if err != nil {
		return nil, err
	}
	if !s.Clock.Now().Before(p.ValidUntil) {
		return nil, catalog.ErrIncomplete
	}
	g := p.Grant
	return &rulev1.AuthorizeCommandDispatchResponse{
		Allowed: true, TenantEpoch: g.TenantEpoch, ValidUntil: stamp(p.ValidUntil),
		Grant: &commandv1.RuleCommandGrant{
			AuthorizerId: g.AuthorizerID, TenantEpoch: g.TenantEpoch, PrincipalEpoch: g.PrincipalEpoch,
			GrantEpoch: g.GrantEpoch, RequiredPermissions: g.Permissions, MembershipDigest: p.MembershipDigest,
			TargetPolicyRevision: p.TargetPolicyRevision, TargetPolicyDigest: p.TargetPolicyDigest,
			ProductId: p.ProductID, ModelVersion: p.ModelVersion, ScriptVersion: p.ScriptVersion,
		},
	}, nil
}

// CheckNotificationAuthorization 用原通知编号和目的路由复核本次出站权限。
func (s *Service) CheckNotificationAuthorization(
	ctx context.Context,
	in *rulev1.CheckNotificationAuthorizationRequest,
) (*rulev1.CheckNotificationAuthorizationResponse, error) {
	release, err := s.callback(ctx, in.GetTenantId(), "notify")
	if err != nil {
		return nil, err
	}
	defer release()
	until, ruleID, err := s.Runtime.CheckNotificationAuthorization(
		ctx,
		in.GetTenantId(),
		in.GetNotificationId(),
		in.GetActionId(),
		in.GetRouteId(),
		in.GetRouteRevision(),
		in.GetRequestDigest(),
	)
	if errorx.IsCode(err, errorx.CodePermissionDenied) {
		return &rulev1.CheckNotificationAuthorizationResponse{}, nil
	}
	if err != nil {
		return nil, err
	}
	if !s.Clock.Now().Before(until) || !validID(ruleID) {
		return nil, catalog.ErrIncomplete
	}
	return &rulev1.CheckNotificationAuthorizationResponse{
		Authorized: true, ValidUntil: stamp(until),
		EventType: "RULE", MergeScope: ruleID, OriginalMid: in.GetActionId(),
	}, nil
}

// AuthorizeSinkAttempt 按服务身份和分组限制调用方，租约与密文由外发模块复核。
func (s *Service) AuthorizeSinkAttempt(
	ctx context.Context,
	in *rulev1.AuthorizeSinkAttemptRequest,
) (*rulev1.AuthorizeSinkAttemptResponse, error) {
	release, err := s.callback(ctx, in.GetTenantId(), "rule-sink-"+in.GetGroup())
	if err != nil {
		return nil, err
	}
	defer release()
	return s.Sink.AuthorizeSinkAttempt(ctx, in)
}
