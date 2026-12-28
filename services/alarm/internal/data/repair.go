package data

import (
	"context"
	"math"
	"slices"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// Repairs 仅处理经部署批准的单个原始通知。核验、网络发布和持久化均有独立的超时和失败路径。
type Repairs struct {
	Repo      *Repository
	Engine    *biz.Engine
	Approvals []biz.Repair
	Missing   func(ctx context.Context, a biz.Repair) error
	Publish   func(ctx context.Context, msgs []*nats.Msg) []mq.PublishResult
}

// MissingMessage 比较原始流创建时间和已移除的序号，拒绝仅凭批准报告推断当前缺失。
func MissingMessage(ctx context.Context, js jetstream.JetStream, a biz.Repair) error {
	if a.Validate() != nil {
		return biz.ErrDenied
	}
	stream, err := js.Stream(ctx, mq.StreamNotify)
	if err != nil {
		return err
	}
	info, err := stream.Info(ctx, jetstream.WithDeletedDetails(true))
	if err != nil {
		return err
	}
	if info.Config.Name != mq.StreamNotify || info.Created.UnixNano() != a.StreamCreatedNS {
		return biz.ErrDenied
	}
	if a.PublishSeq <= 0 {
		return biz.ErrDenied
	}
	seq := uint64(a.PublishSeq)
	if info.State.LastSeq < seq || seq >= info.State.FirstSeq && !slices.Contains(info.State.Deleted, seq) {
		return biz.ErrDenied
	}
	return nil
}

func (r *Repairs) approval(id string) (biz.Repair, bool) {
	for idx := range r.Approvals {
		a := &r.Approvals[idx]
		if a.ApprovalID == id && a.Validate() == nil {
			return *a, true
		}
	}
	return biz.Repair{}, false
}

// Admit 依次核实原始通知、既有 PubAck、通知方接管事实、路由与原始授权，未确认的缺失不能分配编号。
func (r *Repairs) Admit(ctx context.Context, id string) error {
	a, ok := r.approval(id)
	if !ok || !a.Current(r.Repo.now()) {
		return biz.ErrDenied
	}
	var exists bool
	err := r.Repo.InTx(ctx, a.Tenant, func(ctx context.Context) error {
		var err error
		exists, err = r.Repo.hasRepair(ctx, a)
		return err
	})
	if err != nil || exists {
		return err
	}
	until, err := r.recheck(ctx, a)
	if err != nil || until.IsZero() {
		return err
	}
	return r.Repo.InTx(ctx, a.Tenant, func(ctx context.Context) error {
		return r.Repo.authorizeReplay(ctx, a, until)
	})
}

func (r *Repairs) recheck(ctx context.Context, a biz.Repair) (time.Time, error) {
	var intent biz.Notification
	err := r.Repo.InTx(ctx, a.Tenant, func(ctx context.Context) error {
		var err error
		intent, err = r.Repo.Notification(ctx, a.NotificationID, biz.Unlocked)
		return err
	})
	if err != nil {
		return time.Time{}, err
	}
	// 领取与实际补发间若已收到原始通知的有效回执，直接结束任务，不再访问外部或投递。
	if a.Matches(intent) && intent.Delivery.Revision > 0 && intent.Delivery.State != "" {
		return time.Time{}, nil
	}
	if !a.Allows(intent, r.Repo.now()) {
		return time.Time{}, biz.ErrDenied
	}
	if err := r.Missing(ctx, a); err != nil {
		return time.Time{}, err
	}
	accepted, err := r.Engine.Peers.Receipt(ctx, intent, "")
	if err == nil {
		return time.Time{}, r.Engine.Delivery(ctx, a.Tenant, accepted)
	}
	if !errorx.IsCode(err, errorx.CodeNotFound) {
		return time.Time{}, err
	}
	route, err := r.Engine.Peers.Route(ctx, a.Tenant, intent.Route)
	if err != nil {
		return time.Time{}, err
	}
	if route != intent.Route {
		return time.Time{}, biz.ErrDenied
	}
	return r.permit(ctx, a, intent)
}

func (r *Repairs) permit(ctx context.Context, a biz.Repair, n biz.Notification) (time.Time, error) {
	ok, until, err := r.Engine.CheckAuthorization(ctx, biz.Authorization{
		TenantID: a.Tenant, ID: n.ID, ActionID: a.ActionID, RouteID: a.RouteID,
		Revision: a.RouteRevision, Digest: n.Digest,
	})
	if err != nil {
		return time.Time{}, err
	}
	if !ok {
		return time.Time{}, biz.ErrDenied
	}
	if end := time.UnixMilli(a.ExpiresAtMS); end.Before(until) {
		until = end
	}
	return until, nil
}

// RepairNotification 只重发已经获准的原文。失败重试沿用原编号，确认和本地状态更新之间崩溃也不会换号。
func (r *Repairs) RepairNotification(ctx context.Context, w biz.Work) (time.Time, error) {
	var item replay
	err := r.Repo.InTx(ctx, w.TenantID, func(ctx context.Context) error {
		var err error
		item, err = r.Repo.replay(ctx, w)
		return err
	})
	if err != nil || item.state != "PENDING" {
		return time.Time{}, err
	}
	a, ok := r.approval(w.TargetID)
	now := r.Repo.now()
	if !item.approval.Current(now) {
		return time.Time{}, r.finish(ctx, w, item, "EXPIRED", 0)
	}
	if !ok || a != item.approval {
		return now.Add(30 * time.Second), nil
	}
	until, err := r.recheck(ctx, a)
	if err != nil {
		return time.Time{}, err
	}
	if until.IsZero() {
		return time.Time{}, r.finish(ctx, w, item, "RESOLVED", 0)
	}
	msg, err := r.prepare(ctx, w, item, until)
	if err != nil {
		return time.Time{}, err
	}
	limit := until.Sub(r.Repo.now())
	if limit <= 0 {
		return time.Time{}, biz.ErrDenied
	}
	call, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	results := r.Publish(call, []*nats.Msg{msg})
	seq, err := checkedAck(results, a.OriginalMid)
	if err != nil {
		return time.Time{}, err
	}
	return time.Time{}, r.finish(ctx, w, item, "DONE", seq)
}

func checkedAck(out []mq.PublishResult, mid string) (int64, error) {
	if len(out) != 1 {
		return 0, biz.ErrUnavailable
	}
	p := out[0]
	if p.Err != nil {
		return 0, p.Err
	}
	if p.ID.String() != mid || p.Ack.Stream != mq.StreamNotify || p.Ack.Sequence == 0 ||
		p.Ack.Sequence > math.MaxInt64 {
		return 0, biz.ErrHistory
	}
	return int64(p.Ack.Sequence), nil
}

func (r *Repairs) prepare(ctx context.Context, w biz.Work, item replay, until time.Time) (*nats.Msg, error) {
	var msg *nats.Msg
	err := r.Repo.InTx(ctx, w.TenantID, func(ctx context.Context) error {
		if err := r.Repo.checkLease(ctx, w); err != nil {
			return err
		}
		original, err := r.Repo.lockOriginal(ctx, item.approval)
		if err != nil {
			return err
		}
		if !item.matches(original) || !r.Repo.now().Before(until) {
			return biz.ErrDenied
		}
		msg, err = mq.ReplayMessage(&original.message, w.Version)
		return err
	})
	return msg, err
}

func (r *Repairs) finish(ctx context.Context, w biz.Work, item replay, state string, seq int64) error {
	return r.Repo.InTx(ctx, w.TenantID, func(ctx context.Context) error {
		if err := r.Repo.checkLease(ctx, w); err != nil {
			return err
		}
		return r.Repo.ackReplay(ctx, item, state, seq)
	})
}

func (r *Repository) checkLease(ctx context.Context, w biz.Work) error {
	ok, err := r.HoldsLease(ctx, w, r.now())
	if err != nil {
		return err
	}
	if !ok {
		return biz.ErrConflict
	}
	return nil
}
