package subscription

import (
	"context"

	"google.golang.org/protobuf/types/known/emptypb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// CreateRuleSubscription 固化来源与字段契约，初始停用。
func (s *Service) CreateRuleSubscription(ctx context.Context, r *v1.CreateRuleSubscriptionRequest) (
	*v1.RuleSubscription, error,
) {
	c, err := change(ctx, "create_subscription", "", "", false, r)
	if err != nil {
		return nil, err
	}
	sub, err := inputSub(r.GetRuleSubscription())
	if err != nil {
		return nil, err
	}
	return s.saveSub(ctx, c, biz.Edit{Sub: sub})
}

func (s *Service) saveSub(ctx context.Context, c biz.Command, e biz.Edit) (*v1.RuleSubscription, error) {
	reply, err := s.Domain.Manage(ctx, c, e)
	if err != nil {
		return nil, err
	}
	return outputSub(reply.Sub), nil
}

// GetRuleSubscription 读取当前订阅的公开配置。
func (s *Service) GetRuleSubscription(ctx context.Context, r *v1.GetRuleSubscriptionRequest) (
	*v1.RuleSubscription, error,
) {
	c, err := command(ctx, "get", r.GetName(), false)
	if err != nil {
		return nil, err
	}
	st, err := s.Domain.Read(ctx, c.Actor, c.Query)
	if err != nil {
		return nil, err
	}
	return outputSub(st.Sub), nil
}

// UpdateRuleSubscription 限定可修改的显示名和保留边界。
func (s *Service) UpdateRuleSubscription(ctx context.Context, r *v1.UpdateRuleSubscriptionRequest) (
	*v1.RuleSubscription, error,
) {
	in := r.GetRuleSubscription()
	c, err := change(ctx, "update_subscription", in.GetName(), in.GetEtag(), false, r)
	if err != nil {
		return nil, err
	}
	mask, err := aip.ResolveMask(r.GetUpdateMask(), in, "display_name", "retention_duration", "max_messages")
	if err != nil {
		return nil, err
	}
	sub, err := inputSub(in)
	if err != nil {
		return nil, err
	}
	edit := biz.Edit{Sub: sub, Mask: mask, AcceptLoss: r.GetAcceptLoss()}
	if len(r.GetDiffDigest()) != 0 {
		edit.Digest, err = checksum(r.GetDiffDigest())
		if err != nil {
			return nil, err
		}
	}
	return s.saveSub(ctx, c, edit)
}

// DeleteRuleSubscription 对已停用且无引用的订阅留下墓碑。
func (s *Service) DeleteRuleSubscription(ctx context.Context, r *v1.DeleteRuleSubscriptionRequest) (
	*emptypb.Empty, error,
) {
	c, err := change(ctx, "delete_subscription", r.GetName(), r.GetEtag(), false, r)
	if err != nil {
		return nil, err
	}
	return s.remove(ctx, c)
}

func (s *Service) remove(ctx context.Context, c biz.Command) (*emptypb.Empty, error) {
	if _, err := s.Domain.Manage(ctx, c, biz.Edit{}); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// EnableRuleSubscription 重新绑定当前授权并核实部署额度。
func (s *Service) EnableRuleSubscription(ctx context.Context, r *v1.EnableRuleSubscriptionRequest) (
	*v1.RuleSubscription, error,
) {
	c, err := change(ctx, "enable", r.GetName(), r.GetEtag(), false, r)
	if err != nil {
		return nil, err
	}
	return s.saveSub(ctx, c, biz.Edit{})
}

// DisableRuleSubscription 阻断新发布和新领取。
func (s *Service) DisableRuleSubscription(ctx context.Context, r *v1.DisableRuleSubscriptionRequest) (
	*v1.RuleSubscription, error,
) {
	c, err := change(ctx, "disable", r.GetName(), r.GetEtag(), false, r)
	if err != nil {
		return nil, err
	}
	return s.saveSub(ctx, c, biz.Edit{})
}

// PreviewRuleSubscriptionRetention 返回保留收缩对各消费组的实质影响。
func (s *Service) PreviewRuleSubscriptionRetention(ctx context.Context, r *v1.PreviewRuleSubscriptionRetentionRequest) (
	*v1.PreviewRuleSubscriptionRetentionResponse, error,
) {
	c, err := change(ctx, "preview_retention", r.GetName(), r.GetEtag(), false, r)
	if err != nil {
		return nil, err
	}
	c.Retention = biz.Retention{Count: r.GetMaxMessages(), Duration: r.GetRetentionDuration().AsDuration()}
	st, err := s.Domain.Read(ctx, c.Actor, c.Query)
	if err != nil {
		return nil, err
	}
	if c.Revision != st.Sub.Revision {
		return nil, biz.ErrConflict
	}
	result, err := st.PreviewRetention(c.Retention)
	if err != nil {
		return nil, err
	}
	out := &v1.PreviewRuleSubscriptionRetentionResponse{
		AsOfTime: stamp(result.AsOf), ThroughPosition: result.Through, DiffDigest: result.Digest[:],
	}
	for _, impact := range result.Impacts {
		out.Impacts = append(out.Impacts, &v1.SubscriptionRetentionImpact{
			Group: groupName(st.Sub.ID, impact.Group), Unacknowledged: impact.Count,
		})
	}
	return out, nil
}
