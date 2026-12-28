package data

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// Suppression 在策略共享锁下核实静默窗口、父对象与本地阻断。
func (r *Repository) Suppression(ctx context.Context, policy string, d biz.Definition, at time.Time, ids []string,
) (biz.Controls, error) {
	var out biz.Controls
	tid := tenantID(ctx)
	err := r.tx(ctx).Raw(`SELECT deleted OR status='DISABLED' OR active_revision=0
 FROM alarm_policy WHERE tenant_id=? AND id=? FOR SHARE`, tid, policy).Row().Scan(&out.Base.Blocked)
	if err != nil {
		return out, missing(err)
	}
	if parent := d.Inhibition; parent != nil {
		out.Children = parent.ChildDeviceIDs
		if err := r.parentStatus(ctx, parent, &out); err != nil {
			return out, err
		}
	}
	if len(ids) == 0 || len(ids) == 1 && ids[0] == "" {
		ids = nil
	}
	rows, err := collect(r.tx(ctx).Raw("SELECT "+definitionSQL+` FROM alarm_silence a
 WHERE a.tenant_id=? AND a.policy_id=? AND NOT a.deleted AND a.start_at<=? AND a.end_at>?
 AND (NOT EXISTS (SELECT 1 FROM alarm_silence_target s WHERE s.tenant_id=a.tenant_id AND s.silence_id=a.id)
 OR EXISTS (SELECT 1 FROM alarm_silence_target s WHERE s.tenant_id=a.tenant_id
 AND s.silence_id=a.id AND s.device_id IN ?)) ORDER BY a.id`, tid, policy, at, at, ids), snapshot[biz.Definition])
	if err != nil {
		return out, err
	}
	for idx := range rows {
		out.Quiet = append(out.Quiet, rows[idx].Quiet)
	}
	return out, nil
}

func (r *Repository) parentStatus(ctx context.Context, parent *biz.Inhibition, h *biz.Controls) error {
	p, err := r.Resource(ctx, biz.Policy, parent.ParentPolicyID, biz.Shared)
	if err != nil {
		return err
	}
	if p.Stopped() || p.Deleted || p.Active == 0 {
		return nil
	}
	v, err := r.Release(ctx, biz.Policy, p.ID, p.Active)
	if err != nil {
		return err
	}
	spec := v.Definition.Spec
	if spec.Kind != biz.Offline || len(spec.Dimensions) > 0 || spec.ProductID == "" {
		return biz.ErrHistory
	}
	// 空元组父键与开警写入共用唯一行。即使从未开警，也不能让另一个事务越过本次核对。
	k, err := r.controlKey(ctx, biz.KeyState{
		PolicyID: p.ID, Object: biz.Object{DeviceID: parent.ParentDeviceID, ProductID: spec.ProductID},
		Tuple: []byte{0},
	}, biz.Shared)
	if err != nil || k.ActiveAlarmID == "" {
		return err
	}
	active, err := r.Incident(ctx, k.ActiveAlarmID, biz.Shared)
	if err != nil {
		return err
	}
	if active.PolicyID != p.ID || active.KeyID != k.ID || !active.IsActive() {
		return biz.ErrHistory
	}
	h.Parent, h.Uncertain = !active.ReviewRequired, active.ReviewRequired
	h.ParentRevision = active.OpeningRevision
	h.ParentPolicyID = p.ID
	return nil
}

// SaveCandidate 写入不可重复的事故阶段，提交到通知服务后不允许更换成员。
func (r *Repository) SaveCandidate(ctx context.Context, c biz.Candidate, create bool) error {
	body, err := encode(c)
	if err != nil {
		return err
	}
	row := map[string]any{
		"disposition": c.Disposition, "bucket_id": optional(c.BucketID), "notification_id": optional(c.NotificationID),
		"recheck_at": stamp(c.RecheckAt), "snapshot": string(body),
	}
	if create {
		row["alarm_id"], row["policy_id"], row["opening_revision"] = c.AlarmID, c.PolicyID, c.OpeningRevision
		row["origin_action_id"], row["stage"] = c.OriginActionID, c.Stage
	}
	if label := decisionMetric(c.Disposition, c.Stage); label != "" {
		stage := stageName(c.Stage)
		afterCommit(ctx, func(ctx context.Context) { r.Metrics.Decision(ctx, stage, label) })
	}
	return r.store(ctx, "alarm_candidate", c.ID, system, row, create)
}

func stageName(stage int32) string {
	switch stage {
	case biz.FirstStage:
		return "raise"
	case biz.ClearStage:
		return "clear"
	default:
		return "escalate"
	}
}

// OpenBucket 使用全维度唯一键开桶，已有桶仅加共享锁。
func (r *Repository) OpenBucket(ctx context.Context, b biz.Bucket) (biz.Bucket, bool, error) {
	body, err := encode(b)
	if err != nil {
		return b, false, err
	}
	tid, at := tenantID(ctx), r.now()
	result := r.tx(ctx).Exec(`INSERT INTO alarm_bucket(id,tenant_id,policy_id,opening_revision,level,stage,
	route_id,route_revision,window_start,due_at,sealed,done,snapshot,created_at,updated_at,created_by,updated_by)
	VALUES (?,?,?,?,?,?,?,?,?,?,false,false,?,?,?,?,?) ON CONFLICT (tenant_id,policy_id,opening_revision,
	level,stage,route_id,route_revision,window_start) DO NOTHING`, b.ID, tid, b.PolicyID, b.OpeningRevision, b.Level,
		b.Stage, b.Route.ID, b.Route.Revision, b.Start, b.Due, string(body), at, at, system, system)
	if result.Error != nil {
		return b, false, result.Error
	}
	if result.RowsAffected == 1 {
		return b, true, nil
	}
	row := r.tx(ctx).Raw(`SELECT snapshot FROM alarm_bucket WHERE tenant_id=? AND policy_id=? AND
	opening_revision=? AND level=? AND stage=? AND route_id=? AND route_revision=? AND window_start=? FOR SHARE`,
		tid, b.PolicyID, b.OpeningRevision, b.Level, b.Stage, b.Route.ID, b.Route.Revision, b.Start).Row()
	actual, err := snapshot[biz.Bucket](row)
	return actual, false, err
}

// Bucket 读取已锁定的时间与窗口分组。
func (r *Repository) Bucket(ctx context.Context, id string, mode biz.Lock) (biz.Bucket, error) {
	q := "SELECT snapshot FROM alarm_bucket WHERE tenant_id=? AND id=?" + lock(mode)
	return snapshot[biz.Bucket](r.tx(ctx).Raw(q, tenantID(ctx), id).Row())
}

// SaveBucket 只在封桶与批次提交时变更进度。
func (r *Repository) SaveBucket(ctx context.Context, b biz.Bucket) error {
	body, err := encode(b)
	if err != nil {
		return err
	}
	return r.store(ctx, "alarm_bucket", b.ID, system, map[string]any{
		"snapshot": string(body), "sealed": b.Sealed, "done": b.Done,
	}, false)
}

const (
	memberCols     = `,s.signal->>'SegmentID',s.signal->>'ScopeRevision'`
	originJoin     = ` JOIN alarm_signal s ON s.tenant_id=a.tenant_id AND s.action_id=a.origin_action_id `
	participantSQL = "SELECT " + instanceCols + memberCols + `,c.snapshot,coalesce(c.notification_id::text,'')
FROM alarm_candidate c JOIN alarm_instance a ON a.tenant_id=c.tenant_id AND a.id=c.alarm_id` +
		occurrenceJoin + originJoin + " WHERE c.tenant_id=? AND "
)

func scanParticipant(active bool) func(scanner) (biz.Participant, error) {
	return func(s scanner) (biz.Participant, error) {
		var p biz.Participant
		var data instanceRow
		var raw []byte
		var notificationID string
		fields := append(data.fields(), &p.Member.SegmentID, &p.Member.Revision)
		if !active {
			fields = append(fields, &raw, &notificationID)
		}
		if err := s.Scan(fields...); err != nil {
			return p, err
		}
		i, err := data.incident()
		if err != nil {
			return p, err
		}
		p.Incident = i
		p.Member.ActionID, p.Member.DeviceID = i.OriginActionID, i.Object.DeviceID
		if !active {
			if err := decode(raw, &p.Candidate); err != nil {
				return p, err
			}
			p.Candidate.NotificationID = notificationID
		}
		return p, nil
	}
}

// Participants 在同一语句获取原始成员段、阶段、事故和候选，范围核验在事务外进行。
func (r *Repository) Participants(ctx context.Context, kind, id string) ([]biz.Participant, error) {
	var where string
	switch kind {
	case biz.Dispatch:
		where = "c.id=? AND c.notification_id IS NULL AND c.bucket_id IS NULL"
	case biz.SealBucket:
		where = "c.bucket_id=? AND c.notification_id IS NULL"
	case "notification":
		where = "c.notification_id=?"
	default:
		return nil, biz.ErrInvalid
	}
	q := participantSQL + where + " ORDER BY c.id LIMIT 1000"
	return collect(r.tx(ctx).Raw(q, tenantID(ctx), id), scanParticipant(false))
}

// LockMembers 升序锁定要提交的实例和候选，复核期间的失效不可被覆盖。
func (r *Repository) LockMembers(ctx context.Context, ids []string) ([]biz.Participant, error) {
	q := participantSQL + "c.id IN ? ORDER BY a.id,c.id FOR UPDATE OF a,o,c"
	return collect(r.tx(ctx).Raw(q, tenantID(ctx), ids), scanParticipant(false))
}

// ActivePage 按键集连续扫描仍需保持有效授权的实例。
func (r *Repository) ActivePage(ctx context.Context, id, after string) ([]biz.Participant, error) {
	q := "SELECT " + instanceCols + memberCols + " FROM alarm_instance a" + occurrenceJoin + originJoin +
		" WHERE a.tenant_id=? AND a.policy_id=? AND a.state BETWEEN 1 AND 3 AND NOT a.review_required"
	args := []any{tenantID(ctx), id}
	if after != "" {
		q += " AND a.id>?"
		args = append(args, after)
	}
	return collect(r.tx(ctx).Raw(q+" ORDER BY a.id LIMIT 500", args...), scanParticipant(true))
}
