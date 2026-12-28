package testutil

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// Enqueue 维护业务代的唯一任务和最早唤醒时刻。
func (m *Memory) Enqueue(_ context.Context, kind, target string, version int64, due time.Time) error {
	id := index(kind+":"+target, version)
	w, ok := m.Queue[id]
	if !ok {
		w = biz.Work{
			ID: id, TenantID: m.Tenant, Kind: kind, TargetID: target,
			Version: version, CreatedAt: due, Due: due,
		}
	}
	if due.Before(w.Due) {
		w.Due = due
	}
	w.Generation++
	w.LeaseUntil = time.Time{}
	m.Queue[id] = w
	return nil
}

// Claim 按任务标识确定性领取。
func (m *Memory) Claim(_ context.Context, now time.Time, lease time.Duration, limit int) ([]biz.Work, error) {
	var out []biz.Work
	for _, id := range order(m.Queue) {
		w := m.Queue[id]
		if w.Due.After(now) || w.LeaseUntil.After(now) {
			continue
		}
		w.LeaseUntil = now.Add(lease)
		w.Attempt++
		w.Generation++
		m.Queue[id] = w
		out = append(out, w)
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

// HoldsLease 丢弃过期领取的结果。
func (m *Memory) HoldsLease(_ context.Context, w biz.Work, now time.Time) (bool, error) {
	got := m.Queue[w.ID]
	return got.Generation == w.Generation && got.LeaseUntil.After(now), nil
}

// FinishWork 删除已完成任务或延期再次领取。
func (m *Memory) FinishWork(_ context.Context, w biz.Work, next time.Time, reason string) error {
	if m.Queue[w.ID].Generation != w.Generation {
		return biz.ErrConflict
	}
	if next.IsZero() {
		delete(m.Queue, w.ID)
		return nil
	}
	w.Due, w.LastReason, w.LeaseUntil = next, reason, time.Time{}
	if reason == "" {
		w.Attempt = 0
	}
	m.Queue[w.ID] = w
	return nil
}

// ReviewGap 标记长期不收敛的缺号。
func (m *Memory) ReviewGap(_ context.Context, id string, hold bool) error {
	m.Review[id] = hold
	c := m.Cursors[id]
	c.Review = hold
	m.Cursors[id] = c
	for action := range m.Signals {
		s := m.Signals[action]
		if s.CursorID == id && s.Result.Outcome == biz.Buffered {
			s.Result.Review = hold
			m.Signals[action] = s
		}
	}
	return nil
}

// ScheduleReview 仅重启本策略被人工搁置的游标。
func (m *Memory) ScheduleReview(ctx context.Context, policy, id string, at time.Time) error {
	for action := range m.Signals {
		s := m.Signals[action]
		if (action == id || s.ID == id) && s.Result.Outcome == biz.Buffered {
			id = s.CursorID
			break
		}
	}
	c := m.Cursors[id]
	if !m.Review[id] || m.Keys[c.KeyID].PolicyID != policy {
		return biz.ErrNotFound
	}
	if err := m.ReviewGap(ctx, id, false); err != nil {
		return err
	}
	return m.Enqueue(ctx, biz.Gap, id, c.Revision, at)
}

// Suppression 使用测试设置的即时条件。
func (m *Memory) Suppression(context.Context, string, biz.Definition, time.Time, []string) (biz.Controls, error) {
	return biz.Controls{Base: m.Block}, nil
}

// WakeCandidates 仅重查未分配通知且允许恢复的候选。
func (m *Memory) WakeCandidates(ctx context.Context, id, cursor string, at time.Time) (string, error) {
	for key := range m.Candidates {
		c := m.Candidates[key]
		if key <= cursor || c.PolicyID != id || c.NotificationID != "" || c.RecheckAt.IsZero() {
			continue
		}
		if err := m.Enqueue(ctx, biz.Dispatch, key, 1, at); err != nil {
			return "", err
		}
	}
	return "", nil
}

// SaveCandidate 保存首次处置版本与冻结路由。
func (m *Memory) SaveCandidate(_ context.Context, c biz.Candidate, _ bool) error {
	m.Candidates[c.ID] = c
	return nil
}

// OpenBucket 返回同策略、版本、级别、阶段、路由和窗口的唯一桶。
func (m *Memory) OpenBucket(_ context.Context, b biz.Bucket) (biz.Bucket, bool, error) {
	for id := range m.Buckets {
		v := m.Buckets[id]
		if v.PolicyID == b.PolicyID && v.OpeningRevision == b.OpeningRevision && v.Level == b.Level &&
			v.Stage == b.Stage && v.Route == b.Route && v.Start.Equal(b.Start) {
			return v, false, nil
		}
	}
	m.Buckets[b.ID] = b
	return b, true, nil
}

// Bucket 读取风暴桶。
func (m *Memory) Bucket(_ context.Context, id string, _ biz.Lock) (biz.Bucket, error) {
	return lookup(m.Buckets, id)
}

// SaveBucket 保存封桶或推进进度。
func (m *Memory) SaveBucket(_ context.Context, b biz.Bucket) error { m.Buckets[b.ID] = b; return nil }

func (m *Memory) member(c biz.Candidate) biz.Participant {
	i := m.Instances[c.AlarmID]
	s := m.Signals[i.OriginActionID].Signal
	return biz.Participant{Candidate: c, Incident: i, Member: biz.Member{
		DeviceID: i.Object.DeviceID, ActionID: i.OriginActionID, SegmentID: s.SegmentID, Revision: s.ScopeRevision,
	}}
}

// Participants 取事故原始作用域证据。
func (m *Memory) Participants(_ context.Context, kind, id string) ([]biz.Participant, error) {
	var out []biz.Participant
	for _, key := range order(m.Candidates) {
		c := m.Candidates[key]
		if kind == biz.Dispatch && c.ID == id && c.NotificationID == "" && c.BucketID == "" ||
			kind == biz.SealBucket && c.BucketID == id && c.NotificationID == "" ||
			kind == "notification" && c.NotificationID == id {
			out = append(out, m.member(c))
		}
	}
	return out, nil
}

// LockMembers 复查全部已选定的候选。
func (m *Memory) LockMembers(_ context.Context, ids []string) ([]biz.Participant, error) {
	out := make([]biz.Participant, len(ids))
	for i, id := range ids {
		out[i] = m.member(m.Candidates[id])
	}
	return out, nil
}

// Issue 固化通知与所有候选的对应关系。摘要在适配器测试以共享算法另验。
func (m *Memory) Issue(_ context.Context, n biz.Notification, group []biz.Candidate) error {
	hash, err := biz.Digest(n)
	if err != nil {
		return err
	}
	n.Digest = hash
	m.Notices[n.ID] = n
	for j := range group {
		c := group[j]
		i := m.Instances[c.AlarmID]
		c.NotificationID = n.ID
		m.Candidates[c.ID] = c
		i.Notified = true
		m.Instances[i.ID] = i
		m.History = append(m.History, biz.Record{
			ID: idgen.NewString(), AlarmID: i.ID, PolicyID: i.PolicyID, NotificationID: n.ID,
			CreatedAt: n.OccurredAt, Change: "NOTIFICATION",
		})
	}
	return nil
}

// Notification 读取原意图和回执水位。
func (m *Memory) Notification(_ context.Context, id string, _ biz.Lock) (biz.Notification, error) {
	return lookup(m.Notices, id)
}

// SaveReceipt 保存当前通知结果。
func (m *Memory) SaveReceipt(_ context.Context, n biz.Notification, record bool) error {
	if record {
		for id := range m.Candidates {
			c := m.Candidates[id]
			if c.NotificationID == n.ID {
				m.History = append(m.History, c.DeliveryRecord(idgen.NewString(), n, n.Delivery.UpdatedAt))
			}
		}
	}
	m.Notices[n.ID] = n
	return nil
}

// SaveTimer 保存当前登记意图。
func (m *Memory) SaveTimer(_ context.Context, t biz.Timer, _ bool) error {
	m.Timers[t.ID] = t
	return nil
}

// Timer 读取已知定时器。
func (m *Memory) Timer(_ context.Context, id string, _ biz.Lock) (biz.Timer, error) {
	return lookup(m.Timers, id)
}

// FindTimer 按稳定键及代次定位意图。
func (m *Memory) FindTimer(_ context.Context, kind, key string, version int64, _ biz.Lock) (biz.Timer, error) {
	for id := range m.Timers {
		v := m.Timers[id]
		if v.Kind == kind && v.Key == key && v.Version == version {
			return v, nil
		}
	}
	return biz.Timer{}, biz.ErrNotFound
}

// ActivePage 跳过待人工复核的实例。
func (m *Memory) ActivePage(_ context.Context, policy, after string) ([]biz.Participant, error) {
	var out []biz.Participant
	for _, id := range order(m.Instances) {
		v := m.Instances[id]
		if id > after && v.PolicyID == policy && v.IsActive() && !v.ReviewRequired {
			out = append(out, m.member(biz.Candidate{AlarmID: id}))
		}
	}
	return out, nil
}

// MarkReview 仅标记受影响的活动实例。
func (m *Memory) MarkReview(_ context.Context, ids []string, _ string) error {
	for _, id := range ids {
		i := m.Instances[id]
		if i.IsActive() {
			i.ReviewRequired = true
			m.Instances[id] = i
		}
	}
	return nil
}

// PendingOutbox 内存对端默认已接管通知发布。
func (m *Memory) PendingOutbox(context.Context, string) (bool, error) { return false, nil }

// TimerSnapshots 只返回已存在的定时意图。
func (m *Memory) TimerSnapshots(_ context.Context, ids []string) (map[string]biz.Timer, error) {
	rows := make(map[string]biz.Timer, len(ids))
	for _, id := range ids {
		if timer, ok := m.Timers[id]; ok {
			rows[id] = timer
		}
	}
	return rows, nil
}
