// Package sink 实现规则转发管理接口和内部一次性授权边界。
package sink

import (
	"context"
	"crypto/sha256"
	"uuid"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
	wire "github.com/linxin2429/Starling/services/rule/internal/sinkwire"
)

const collection = "ruleSinks"

// Service 在 eval 实例注册，内部授权方法另由 InternalService 调用。
type Service struct {
	v1.UnimplementedSinkServiceServer
	Management biz.Management
	Issuer     biz.Issuer
	Pager      *pagination.Pager
	Clock      clock.Clock
}

func parent(name string) (string, error) {
	id, err := aip.ParseName(name, collection, biz.ErrNotFound)
	if err != nil || id.Version() != 7 || name != collection+"/"+id.String() {
		return "", biz.ErrNotFound
	}
	return id.String(), nil
}

func child(name, kind string) (string, string, error) {
	p, id, err := aip.ParseChildName(name, collection, kind, biz.ErrNotFound)
	if err != nil || p.Version() != 7 || !valid(id, 7) || name != collection+"/"+p.String()+"/"+kind+"/"+id {
		return "", "", biz.ErrNotFound
	}
	return p.String(), id, nil
}

func valid(s string, version byte) bool {
	id, err := uuid.Parse(s)
	return err == nil && id[6]>>4 == version && id[8]>>6 == 2 && id.String() == s
}

// AuthorizeSinkAttempt 只承认与签发者、路由同组的服务主体。工作类型由数据库决定。
func (s *Service) AuthorizeSinkAttempt(ctx context.Context, r *v1.AuthorizeSinkAttemptRequest) (
	*v1.AuthorizeSinkAttemptResponse, error,
) {
	p, ok := principal.From(ctx)
	if !ok || !p.IsService() || p.ID != p.IssuedBy || p.ID != "rule-sink-"+r.GetGroup() ||
		p.PlatformAdmin || p.HomeTenantID != "" || p.TenantID != "" && p.TenantID != r.GetTenantId() {
		return nil, biz.ErrDenied
	}
	q := biz.Ticket{
		Tenant: r.GetTenantId(), Group: r.GetGroup(), WorkID: r.GetDeliveryId(), AttemptID: r.GetAttemptId(),
		RequestID: r.GetRequestId(), Generation: r.GetLeaseGeneration(),
	}
	if r.GetTestId() != "" {
		q.WorkID = r.GetTestId()
		q.Probe = true
	}
	if !valid(q.WorkID, 7) || !valid(q.AttemptID, 7) || !valid(q.RequestID, 4) || q.Generation <= 0 {
		return nil, biz.ErrDenied
	}
	material, err := s.Issuer.Issue(ctx, q)
	if err != nil {
		return nil, err
	}
	defer material.Clear()
	return wire.Response(material), nil
}

func (s *Service) change(ctx context.Context,
	req proto.Message, name, etag string, c biz.Change,
) (biz.Mutation, error) {
	a, err := biz.User(ctx, true)
	if err != nil {
		return biz.Mutation{}, err
	}
	if c.Operation != biz.Create {
		if c.Operation == biz.Reconcile {
			c.TargetID, c.DeliveryID, err = child(name, "deliveries")
		} else {
			c.TargetID, err = parent(name)
		}
		if err != nil {
			return biz.Mutation{}, err
		}
		c.Expected, err = aip.ExpectedRevision(ctx, etag)
		if err != nil {
			return biz.Mutation{}, err
		}
		if c.Expected <= 0 {
			return biz.Mutation{}, biz.ErrConflict
		}
	}
	if c.RequestID != "" {
		body, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
		if err != nil {
			return biz.Mutation{}, biz.ErrCorrupt.WithCause(err)
		}
		defer clear(body)
		c.RequestDigest = sha256.Sum256(body)
	}
	return s.Management.Change(ctx, a, c)
}

// CreateRuleSink 建立只含候选修订的目标。
func (s *Service) CreateRuleSink(ctx context.Context, r *v1.CreateRuleSinkRequest) (*v1.RuleSink, error) {
	v := r.GetRuleSink()
	if v.GetName() != "" {
		return nil, errorx.InvalidField("rule_sink.name", "资源名由服务生成")
	}
	x, err := s.change(ctx, r, "", "", biz.Change{
		Operation: biz.Create, DisplayName: new(v.GetDisplayName()),
		Config: wire.Destination(v.GetDestination()), RequestID: r.GetRequestId(),
	})
	if err != nil {
		return nil, err
	}
	return target(x.Target), nil
}

// UpdateRuleSink 掩码只允许改展示名和候选配置，不允许覆盖凭据、状态或修订。
func (s *Service) UpdateRuleSink(ctx context.Context, r *v1.UpdateRuleSinkRequest) (*v1.RuleSink, error) {
	v := r.GetRuleSink()
	mask, err := aip.ResolveMask(r.GetUpdateMask(), v, "display_name", "destination")
	if err != nil {
		return nil, err
	}
	c := biz.Change{Operation: biz.Edit}
	if aip.MaskHas(mask, "display_name") {
		c.DisplayName = new(v.GetDisplayName())
	}
	if aip.MaskHas(mask, "destination") {
		c.Config = wire.Destination(v.GetDestination())
		if c.Config == nil {
			return nil, biz.ErrEndpoint
		}
	}
	x, err := s.change(ctx, r, v.GetName(), v.GetEtag(), c)
	if err != nil {
		return nil, err
	}
	return target(x.Target), nil
}

// DeleteRuleSink 删除无绑定及未结责任的已停用目标。
func (s *Service) DeleteRuleSink(ctx context.Context, r *v1.DeleteRuleSinkRequest) (*emptypb.Empty, error) {
	if _, err := s.change(ctx, r, r.GetName(), r.GetEtag(), biz.Change{Operation: biz.Delete}); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// StageRuleSinkCredential 单独暂存凭据，清理明文后只返回凭据版本。
func (s *Service) StageRuleSinkCredential(ctx context.Context,
	r *v1.StageRuleSinkCredentialRequest,
) (*v1.RuleSink, error) {
	value := wire.Credential(r.GetCredential())
	if value == nil {
		return nil, biz.ErrEndpoint
	}
	defer value.Clear()
	x, err := s.change(ctx, r, r.GetName(), r.GetEtag(), biz.Change{
		Operation: biz.Stage, Credential: value,
		Revision: r.GetTargetRevision(), Reason: r.GetReason(), RequestID: r.GetRequestId(),
	})
	if err != nil {
		return nil, err
	}
	return target(x.Target), nil
}

// TestRuleSinkConnection 异步登记已保存修订的只读连通性测试。
func (s *Service) TestRuleSinkConnection(ctx context.Context,
	r *v1.TestRuleSinkConnectionRequest,
) (*v1.RuleSinkTest, error) {
	x, err := s.change(ctx, r, r.GetName(), r.GetEtag(), biz.Change{
		Operation: biz.Test, Revision: r.GetTargetRevision(),
		CredentialVersion: r.GetCredentialVersion(), RequestID: r.GetRequestId(),
	})
	if err != nil {
		return nil, err
	}
	return probe(x.Test), nil
}

// ReconcileRuleSinkDelivery 只触发同一业务键的一次读取，不接受指定结果。
func (s *Service) ReconcileRuleSinkDelivery(ctx context.Context, r *v1.ReconcileRuleSinkDeliveryRequest) (
	*v1.RuleSinkDelivery, error,
) {
	x, err := s.change(ctx, r, r.GetName(), r.GetEtag(), biz.Change{
		Operation: biz.Reconcile,
		Reason:    r.GetReason(), RequestID: r.GetRequestId(),
	})
	if err != nil {
		return nil, err
	}
	return delivery(x.Delivery), nil
}

// ActivateRuleSinkCredential 切换到刚核对通过的新凭据代次。
func (s *Service) ActivateRuleSinkCredential(ctx context.Context,
	r *v1.ActivateRuleSinkCredentialRequest,
) (*v1.RuleSink, error) {
	x, err := s.change(ctx, r, r.GetName(), r.GetEtag(), biz.Change{
		Operation: biz.Activate, Reason: r.GetReason(), RequestID: r.GetRequestId(),
		Revision: r.GetTargetRevision(), CredentialVersion: r.GetCredentialVersion(),
	})
	if err != nil {
		return nil, err
	}
	return target(x.Target), nil
}

// RevokeRuleSinkCredential 立即停止签发该凭据。
func (s *Service) RevokeRuleSinkCredential(ctx context.Context,
	r *v1.RevokeRuleSinkCredentialRequest,
) (*v1.RuleSink, error) {
	x, err := s.change(ctx, r, r.GetName(), r.GetEtag(), biz.Change{
		Operation: biz.Revoke, Reason: r.GetReason(), RequestID: r.GetRequestId(),
		Revision: r.GetTargetRevision(), CredentialVersion: r.GetCredentialVersion(),
	})
	if err != nil {
		return nil, err
	}
	return target(x.Target), nil
}

// PublishRuleSink 以原差异摘要和草稿修订发布配置。
func (s *Service) PublishRuleSink(ctx context.Context, r *v1.PublishRuleSinkRequest) (*v1.RuleSink, error) {
	x, err := s.change(ctx, r, r.GetName(), r.GetEtag(), biz.Change{
		Operation: biz.Publish, Reason: r.GetReason(), RequestID: r.GetRequestId(),
		Revision: r.GetDraftRevision(), DiffDigest: r.GetDiffDigest(),
	})
	if err != nil {
		return nil, err
	}
	return target(x.Target), nil
}

// EnableRuleSink 启用已发布并激活凭据的目标。
func (s *Service) EnableRuleSink(ctx context.Context, r *v1.EnableRuleSinkRequest) (*v1.RuleSink, error) {
	x, err := s.change(ctx, r, r.GetName(), r.GetEtag(), biz.Change{
		Operation: biz.Enable, Reason: r.GetReason(), RequestID: r.GetRequestId(),
	})
	if err != nil {
		return nil, err
	}
	return target(x.Target), nil
}

// DisableRuleSink 停止接收新动作并使旧授权失效。
func (s *Service) DisableRuleSink(ctx context.Context, r *v1.DisableRuleSinkRequest) (*v1.RuleSink, error) {
	x, err := s.change(ctx, r, r.GetName(), r.GetEtag(), biz.Change{
		Operation: biz.Disable, Reason: r.GetReason(), RequestID: r.GetRequestId(),
	})
	if err != nil {
		return nil, err
	}
	return target(x.Target), nil
}

// ResetRuleSinkCircuit 允许已断路目标开始单次半开探测。
func (s *Service) ResetRuleSinkCircuit(ctx context.Context, r *v1.ResetRuleSinkCircuitRequest) (*v1.RuleSink, error) {
	x, err := s.change(ctx, r, r.GetName(), r.GetEtag(), biz.Change{
		Operation: biz.Reset, Reason: r.GetReason(), RequestID: r.GetRequestId(),
	})
	if err != nil {
		return nil, err
	}
	return target(x.Target), nil
}
