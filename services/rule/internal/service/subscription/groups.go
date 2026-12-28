package subscription

import (
	"context"

	"google.golang.org/protobuf/types/known/emptypb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// CreateSubscriptionGroup 在当前订阅头上建立独立的消费代次。
func (s *Service) CreateSubscriptionGroup(ctx context.Context, r *v1.CreateSubscriptionGroupRequest) (
	*v1.SubscriptionGroup, error,
) {
	c, err := change(ctx, "create_group", r.GetParent(), "", false, r)
	if err != nil {
		return nil, err
	}
	g, err := inputGroup(r.GetSubscriptionGroup())
	if err != nil {
		return nil, err
	}
	return s.saveGroup(ctx, c, biz.Edit{Group: g})
}

func (s *Service) saveGroup(ctx context.Context, c biz.Command, e biz.Edit) (*v1.SubscriptionGroup, error) {
	reply, err := s.Domain.Manage(ctx, c, e)
	if err != nil {
		return nil, err
	}
	return outputGroup(c.Key.Subscription, reply.View), nil
}

// GetSubscriptionGroup 查询成员、修订和进度。
func (s *Service) GetSubscriptionGroup(ctx context.Context, r *v1.GetSubscriptionGroupRequest) (
	*v1.SubscriptionGroup, error,
) {
	c, err := command(ctx, "get", r.GetName(), true)
	if err != nil {
		return nil, err
	}
	st, err := s.Domain.Read(ctx, c.Actor, c.Query)
	if err != nil {
		return nil, err
	}
	return outputGroup(st.Sub.ID, st.View()), nil
}

// UpdateSubscriptionGroup 以当前组修订为条件修改可写字段。
func (s *Service) UpdateSubscriptionGroup(ctx context.Context, r *v1.UpdateSubscriptionGroupRequest) (
	*v1.SubscriptionGroup, error,
) {
	in := r.GetSubscriptionGroup()
	c, err := change(ctx, "update_group", in.GetName(), in.GetEtag(), true, r)
	if err != nil {
		return nil, err
	}
	mask, err := aip.ResolveMask(r.GetUpdateMask(), in, "display_name", "apps", "lease_duration", "max_inflight")
	if err != nil {
		return nil, err
	}
	group, err := inputGroup(in)
	if err != nil {
		return nil, err
	}
	return s.saveGroup(ctx, c, biz.Edit{Mask: mask, Group: group})
}

// DeleteSubscriptionGroup 仅删除已处置全部进度的暂停组。
func (s *Service) DeleteSubscriptionGroup(ctx context.Context, r *v1.DeleteSubscriptionGroupRequest) (
	*emptypb.Empty, error,
) {
	c, err := change(ctx, "delete_group", r.GetName(), r.GetEtag(), true, r)
	if err != nil {
		return nil, err
	}
	return s.remove(ctx, c)
}

// PauseSubscriptionGroup 只阻止新领取、签票和续期。
func (s *Service) PauseSubscriptionGroup(ctx context.Context, r *v1.PauseSubscriptionGroupRequest) (
	*v1.SubscriptionGroup, error,
) {
	c, err := change(ctx, "pause", r.GetName(), r.GetEtag(), true, r)
	if err != nil {
		return nil, err
	}
	return s.saveGroup(ctx, c, biz.Edit{})
}

// ResumeSubscriptionGroup 恢复消费但保留尚未处置的缺口。
func (s *Service) ResumeSubscriptionGroup(ctx context.Context, r *v1.ResumeSubscriptionGroupRequest) (
	*v1.SubscriptionGroup, error,
) {
	c, err := change(ctx, "resume", r.GetName(), r.GetEtag(), true, r)
	if err != nil {
		return nil, err
	}
	return s.saveGroup(ctx, c, biz.Edit{})
}

// PreviewSubscriptionGroupSeek 列出重定位后将跳过和可能重见的位置。
func (s *Service) PreviewSubscriptionGroupSeek(ctx context.Context, r *v1.PreviewSubscriptionGroupSeekRequest) (
	*v1.PreviewSubscriptionGroupSeekResponse, error,
) {
	c, err := change(ctx, "preview_seek", r.GetName(), r.GetEtag(), true, r)
	if err != nil {
		return nil, err
	}
	c.Target = r.GetTargetPosition()
	st, err := s.Domain.Read(ctx, c.Actor, c.Query)
	if err != nil {
		return nil, err
	}
	if c.Revision != st.Group.Revision {
		return nil, biz.ErrConflict
	}
	p, err := st.PreviewSeek(r.GetTargetPosition())
	if err != nil {
		return nil, err
	}
	out := &v1.PreviewSubscriptionGroupSeekResponse{
		Generation: p.Generation, Committed: p.Committed, RepeatedPrefix: outputRange(p.DuplicatePrefix),
		RedeliveredPositions: p.Redelivered, DiffDigest: p.Digest[:], Tail: p.Tail,
	}
	for _, span := range p.Skipped {
		out.Skipped = append(out.Skipped, outputRange(span))
	}
	return out, nil
}

// SeekSubscriptionGroup 在同一事务消费明确的预览确认并重置消费代次。
func (s *Service) SeekSubscriptionGroup(ctx context.Context, r *v1.SeekSubscriptionGroupRequest) (
	*v1.SubscriptionGroup, error,
) {
	c, err := change(ctx, "seek", r.GetName(), r.GetEtag(), true, r)
	if err != nil {
		return nil, err
	}
	sum, err := checksum(r.GetDiffDigest())
	if err != nil {
		return nil, err
	}
	return s.saveGroup(ctx, c, biz.Edit{Seek: biz.Seek{
		Target: r.GetTargetPosition(), Generation: r.GetGeneration(), GapID: r.GetGapId(), Digest: sum,
		AcceptLoss: r.GetAcceptLoss(), AcceptDuplicates: r.GetAcceptDuplicates(), Reason: c.Reason,
	}})
}

// GetSubscriptionGroupStats 按同一快照区分在租、可重投、缺口与索引未核齐的数量。
func (s *Service) GetSubscriptionGroupStats(ctx context.Context, r *v1.GetSubscriptionGroupStatsRequest) (
	*v1.SubscriptionGroupStats, error,
) {
	c, err := command(ctx, "stats", r.GetName(), true)
	if err != nil {
		return nil, err
	}
	v, stats, asOf, err := s.Domain.Stats(ctx, c)
	if err != nil {
		return nil, err
	}
	g, h := v.Group, v.Head
	return &v1.SubscriptionGroupStats{
		Group: r.GetName(), AsOfTime: stamp(asOf), Generation: g.Generation, Committed: g.Committed, Issued: g.Issued,
		Tail: h.Tail, MaxInflight: g.Window, Inflight: stats.Inflight, Retryable: stats.Retryable,
		Outstanding: stats.Outstanding,
		Missing:     stats.Missing, Indexing: stats.Indexing, OldestUnacknowledgedTime: stamp(stats.Oldest),
		EarliestAvailable: h.Earliest, RetentionFloor: h.Floor, LastIndexTime: stamp(h.LastIndex),
		State: state(v), Etag: aip.Etag(g.Revision), Gap: outputGap(v.Gap),
	}, nil
}
