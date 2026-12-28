package biz

import (
	"cmp"
	"context"
	"slices"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// Dispatches 把告警候选、定时意图和正式通知区别存储，成员引用只能整体固化。
type Dispatches interface {
	Suppression(ctx context.Context, id string, d Definition, now time.Time, ids []string) (Controls, error)
	WakeCandidates(ctx context.Context, id, cursor string, now time.Time) (string, error)
	SaveCandidate(ctx context.Context, c Candidate, create bool) error
	OpenBucket(ctx context.Context, b Bucket) (Bucket, bool, error)
	Bucket(ctx context.Context, id string, lock Lock) (Bucket, error)
	SaveBucket(ctx context.Context, b Bucket) error
	Participants(ctx context.Context, kind, id string) ([]Participant, error)
	LockMembers(ctx context.Context, ids []string) ([]Participant, error)
	Issue(ctx context.Context, n Notification, members []Candidate) error
	Notification(ctx context.Context, id string, lock Lock) (Notification, error)
	SaveReceipt(ctx context.Context, n Notification, record bool) error
	PendingOutbox(ctx context.Context, id string) (bool, error)
	SaveTimer(ctx context.Context, t Timer, create bool) error
	Timer(ctx context.Context, id string, lock Lock) (Timer, error)
	TimerSnapshots(ctx context.Context, ids []string) (map[string]Timer, error)
	FindTimer(ctx context.Context, kind, key string, version int64, lock Lock) (Timer, error)
	ActivePage(ctx context.Context, policyID, after string) ([]Participant, error)
	MarkReview(ctx context.Context, ids []string, reason string) error
}

// Participant 将候选与其原始成员段证明置于同一快照，不能拿当前设备成员代替原始动作。
type Participant struct {
	Candidate Candidate
	Incident  Incident
	Member    Member
}

// Controls 代表同一版本的一批处置条件。读取方持有策略共享锁，直至分配通知成员。
type Controls struct {
	ParentRevision    int64
	ParentPolicyID    string
	Base              Holds
	Parent, Uncertain bool
	Children          []string
	Quiet             []Quiet
}

type selection struct {
	controls  Controls
	current   func() bool
	v         Release
	bucket    Bucket
	refs      []Participant
	eligible  map[string]bool
	at, until time.Time
}

func (c Change) notificationStage() int32 {
	stage := FirstStage
	switch c.Record.Change {
	case Resolved:
		stage = ClearStage
	case Escalated:
		stage = c.Incident.Stage
	}
	return stage
}

func (e *Engine) planCandidate(ctx context.Context, c *Change) error {
	i := &c.Incident
	v, err := e.Store.Release(ctx, Policy, i.PolicyID, i.OpeningRevision)
	if err != nil {
		return err
	}
	stage := c.notificationStage()
	at := c.Record.CreatedAt
	d := v.Definition
	controls, err := e.Store.Suppression(ctx, i.PolicyID, d, at, []string{i.Object.DeviceID})
	if err != nil {
		return err
	}
	hold, err := controls.forIncident(*i, at)
	if err != nil {
		return err
	}
	reason, wait := hold.Decision(*i, stage)
	i.Disposition = reason
	c.Record.Stage, c.Record.Level, c.Record.Disposition = stage, i.Level, reason
	c.Record.Matches = hold.Matches
	if c.Record.Change == Escalated && reason != Allowed {
		c.Record.Change, c.Record.Reason = EscalationHeld, reason
	}
	if stage == FirstStage {
		i.OpeningDisposition = reason
	}
	if err := e.stageTimer(ctx, hold, *i, v); err != nil {
		return err
	}
	candidate, notify := i.Plan(v.TenantID, d, stage, at)
	if !notify && !wait {
		return nil
	}
	if !notify {
		candidate = Candidate{
			ID: newID(at), TenantID: v.TenantID, PolicyID: i.PolicyID, AlarmID: i.ID,
			OpeningRevision: i.OpeningRevision,
			Stage:           stage, Level: i.Level, OriginActionID: i.OriginActionID,
			Object: i.Object, Cause: i.Cause, EligibleAt: at,
		}
	}
	candidate.Disposition, candidate.Matches = reason, hold.Matches
	candidate.EscalationRecorded = c.Record.Change == Escalated
	candidate.updateUncertainty(&hold, at)
	switch {
	case wait:
		candidate.RecheckAt = hold.next(at, candidate.UncertainSince)
		c.Record.RecheckAt = candidate.RecheckAt
		if err := e.schedule(ctx, Dispatch, candidate.ID, 1, candidate.RecheckAt); err != nil {
			return err
		}
	case reason == Allowed:
		if err := e.place(ctx, &candidate, d, at); err != nil {
			return err
		}
	}
	return e.Store.SaveCandidate(ctx, candidate, true)
}

func (e *Engine) stageTimer(ctx context.Context, h Holds, i Incident, v Release) error {
	if h.Blocked || h.Denied {
		return nil
	}
	t := i.NextTimer(v.TenantID, v.Definition.Escalations)
	if t == nil {
		return nil
	}
	return e.newTimer(ctx, *t)
}

func (e *Engine) place(ctx context.Context, c *Candidate, d Definition, at time.Time) error {
	c.RecheckAt = time.Time{}
	c.EligibleAt = at
	if c.Route.ID == "" {
		return nil
	}
	if d.Storm == nil {
		return e.schedule(ctx, Dispatch, c.ID, 1, at)
	}
	b, created, err := e.Store.OpenBucket(ctx, c.BucketAt(*d.Storm, at))
	if err != nil {
		return err
	}
	if b.Sealed {
		// 在等待并发封桶提交期间若当前窗口已关闭，按本次新取得资格的时间加入仍开放的桶。
		now := e.now()
		if now.Before(b.Due) {
			return ErrConflict
		}
		b, created, err = e.Store.OpenBucket(ctx, c.BucketAt(*d.Storm, now))
		if err != nil {
			return err
		}
		if b.Sealed {
			return ErrConflict
		}
		c.EligibleAt = now
	}
	c.BucketID = b.ID
	if !created {
		return nil
	}
	return e.newTimer(ctx, Timer{
		TenantID: b.TenantID, Kind: StormTimer, Key: b.ID,
		Version: 1, FireAt: b.Due, State: Register,
	})
}

func (e *Engine) reconsider(ctx context.Context, w Work) error {
	return e.complete(ctx, w, func(ctx context.Context, claim *Work) (time.Time, error) {
		cursor, err := e.Store.WakeCandidates(ctx, w.TargetID, w.Cursor, e.now())
		if err != nil {
			return time.Time{}, err
		}
		if cursor == "" {
			return time.Time{}, nil
		}
		claim.Cursor = cursor
		return e.now(), nil
	})
}

func (e *Engine) selectMembers(ctx context.Context, w Work) (selection, error) {
	return e.read(ctx, w.TenantID, func(ctx context.Context) (selection, error) {
		var out selection
		var err error
		if w.Kind == SealBucket {
			out.bucket, err = e.Store.Bucket(ctx, w.TargetID, Unlocked)
			if err != nil {
				return out, err
			}
			if out.bucket.Done || !out.bucket.Sealed {
				return out, nil
			}
		}
		out.refs, err = e.Store.Participants(ctx, w.Kind, w.TargetID)
		if err != nil || len(out.refs) == 0 {
			return out, err
		}
		first := &out.refs[0].Candidate
		out.v, err = e.Store.Release(ctx, Policy, first.PolicyID, first.OpeningRevision)
		return out, err
	})
}

func (e *Engine) confirmMembers(ctx context.Context, s *selection) error {
	s.eligible = make(map[string]bool, len(s.refs))
	scope, err := e.authorize(ctx, s.v.TenantID, s.v.Grant)
	if err != nil {
		if errorx.IsCode(err, errorx.CodePermissionDenied) {
			s.until = e.now().Add(time.Second)
			return nil
		}
		return err
	}
	s.until = scope.DispatchUntil
	if s.until.IsZero() {
		s.until = scope.ValidUntil
	}
	s.current = scope.CanDispatch
	if s.v.Definition.Spec.Kind == Platform {
		for index := range s.refs {
			s.eligible[s.refs[index].Incident.ID] = true
		}
		return nil
	}
	return e.confirmBatches(ctx, s)
}

func (e *Engine) confirmBatches(ctx context.Context, s *selection) error {
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(4)
	authorized := make([]bool, len(s.refs))
	for _, indices := range memberBatches(s.refs) {
		group.Go(func() error {
			members := make([]Member, len(indices))
			for j, index := range indices {
				members[j] = s.refs[index].Member
			}
			result, err := e.Peers.Members(ctx, s.v.TenantID, s.v.ResourceID, s.v.Revision, members)
			if err != nil {
				return err
			}
			if len(result) != len(indices) {
				return ErrUnavailable
			}
			for j, index := range indices {
				authorized[index] = result[j]
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	if !e.now().Before(s.until) || !s.live() {
		return ErrUnavailable
	}
	for j, allowed := range authorized {
		s.eligible[s.refs[j].Incident.ID] = allowed
	}
	return nil
}

// 同台设备可能在同一桶内以不同去重键出现，外部核验批次要求设备唯一且保留原动作。
func memberBatches(refs []Participant) [][]int {
	var batches [][]int
	count := map[string]int{}
	first := 0
	for index := range refs {
		id := refs[index].Member.DeviceID
		group := max(first, count[id])
		if group >= len(batches) {
			batches = append(batches, nil)
		}
		batches[group] = append(batches[group], index)
		count[id] = group + 1
		if len(batches[first]) >= 500 {
			first++
		}
	}
	return batches
}

func (e *Engine) dispatch(ctx context.Context, w Work) error {
	s, err := e.selectMembers(ctx, w)
	if err != nil {
		return err
	}
	if len(s.refs) == 0 {
		return e.closeEmpty(ctx, w, s.bucket)
	}
	if !e.Config.Notify || !e.enabled(w.TenantID) {
		return e.deferTo(ctx, w, e.now().Add(30*time.Second))
	}
	if err := e.confirmMembers(ctx, &s); err != nil {
		return err
	}
	var pushes []Change
	err = e.complete(ctx, w, func(ctx context.Context, _ *Work) (time.Time, error) {
		return e.submit(ctx, s, &pushes)
	})
	for idx := range pushes {
		c := pushes[idx]
		e.committed(ctx, w.TenantID, c, err)
	}
	return err
}

func (e *Engine) closeEmpty(ctx context.Context, w Work, b Bucket) error {
	if b.ID == "" || b.Done || !b.Sealed {
		return e.deferTo(ctx, w, time.Time{})
	}
	return e.complete(ctx, w, func(ctx context.Context, _ *Work) (time.Time, error) {
		current, err := e.Store.Bucket(ctx, b.ID, Exclusive)
		if err != nil {
			return time.Time{}, err
		}
		if current.Group != b.Group {
			return time.Time{}, ErrConflict
		}
		current.Done = true
		return time.Time{}, e.Store.SaveBucket(ctx, current)
	})
}

func (e *Engine) lockSelection(ctx context.Context, s *selection, now time.Time) ([]Participant, error) {
	if !now.Before(s.until) || !s.live() {
		return nil, ErrUnavailable
	}
	if _, err := e.Store.Resource(ctx, Policy, s.v.ResourceID, Shared); err != nil {
		return nil, err
	}
	if s.bucket.ID != "" {
		b, err := e.Store.Bucket(ctx, s.bucket.ID, Exclusive)
		if err != nil {
			return nil, err
		}
		if !b.Sealed || b.Done || b.Group != s.bucket.Group {
			return nil, nil
		}
	}
	ids := make([]string, len(s.refs))
	devices := make([]string, 0, len(s.refs))
	for i := range s.refs {
		ids[i] = s.refs[i].Candidate.ID
		if device := s.refs[i].Incident.Object.DeviceID; device != "" {
			devices = append(devices, device)
		}
	}
	var err error
	s.controls, err = e.Store.Suppression(ctx, s.v.ResourceID, s.v.Definition, now, devices)
	if err != nil {
		return nil, err
	}
	rows, err := e.Store.LockMembers(ctx, ids)
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func (e *Engine) submit(ctx context.Context, s selection, pushes *[]Change) (time.Time, error) {
	s.at = e.now()
	rows, err := e.lockSelection(ctx, &s, s.at)
	if err != nil || len(rows) == 0 {
		return time.Time{}, err
	}
	selected := make([]Candidate, 0, len(rows))
	var again time.Time
	for i := range rows {
		p := &rows[i]
		if !p.openFor(s.bucket.ID) {
			continue
		}
		ok, err := e.selectCandidate(ctx, s, p, pushes)
		if err != nil {
			return time.Time{}, err
		}
		if ok {
			selected = append(selected, p.Candidate)
		}
		if !p.Candidate.RecheckAt.IsZero() {
			again = p.Candidate.RecheckAt
		}
	}
	if !e.now().Before(s.until) || !s.live() {
		return time.Time{}, ErrUnavailable
	}
	if err := e.formGroups(ctx, &s, selected); err != nil {
		return time.Time{}, err
	}
	if err := e.publishResumed(ctx, *pushes); err != nil {
		return time.Time{}, err
	}
	if s.bucket.ID != "" && !s.bucket.Done {
		return e.now(), nil
	}
	if s.bucket.ID != "" {
		return time.Time{}, nil
	}
	return again, nil
}

func (e *Engine) selectCandidate(ctx context.Context, s selection, p *Participant, pushes *[]Change) (bool, error) {
	now := s.at
	i, c := &p.Incident, &p.Candidate
	holds, err := s.controls.forIncident(*i, now)
	if err != nil {
		return false, err
	}
	holds.Denied = !s.eligible[i.ID]
	c.updateUncertainty(&holds, now)
	reason, wait := holds.Decision(*i, c.Stage)
	wasHeld := blocked(c.Disposition)
	if wasHeld && (i.State != Firing || i.Stage > c.Stage) {
		reason, wait = "COALESCED", false
	}
	// 真正被静默或抑制的阶段在解除时重新取得资格，其余候选的过期点不随服务重启或重试延后。
	if reason == Allowed && !wasHeld {
		_, expires := c.window(s.bucket)
		if !now.Before(expires) {
			reason, wait = Expired, false
		}
	}
	if reason != Allowed {
		return false, e.postpone(ctx, s, p, holds, reason, wait, now)
	}
	c.Disposition, c.Matches = reason, holds.Matches
	if wasHeld {
		return e.resumeCandidate(ctx, s, p, pushes, now)
	}
	return c.Route.ID != "", nil
}

func blocked(reason string) bool {
	return reason == Silenced || reason == Inhibited || reason == UnknownParent
}

func (e *Engine) formGroups(ctx context.Context, s *selection, rows []Candidate) error {
	b := &s.bucket
	now := s.at
	// 取满一页时，未成整组的合格成员留待下一批。此时前面被排除的成员已退出原桶。
	if b.ID != "" && len(s.refs) >= 1000 {
		size := int(b.groupSize())
		rows = rows[:len(rows)/size*size]
	}
	for _, group := range b.Groups(rows) {
		if err := e.issueGroup(ctx, b, group, now); err != nil {
			return err
		}
	}
	if b.ID == "" {
		return nil
	}
	b.Done = len(s.refs) < 1000
	if b.Group > 0 && len(rows) >= int(b.Threshold) {
		b.Threshold = 1
	}
	return e.Store.SaveBucket(ctx, *b)
}

func (e *Engine) issueGroup(ctx context.Context, b *Bucket, group []Candidate, now time.Time) error {
	b.Group++
	n, err := FormNotification(group, *b, now)
	if errorx.IsReason(err, ErrState.Reason()) {
		for idx := range group {
			row := group[idx]
			row.Disposition, row.BucketID = Expired, ""
			if err := e.Store.SaveCandidate(ctx, row, false); err != nil {
				return err
			}
		}
		return nil
	}
	if err != nil {
		return err
	}
	if err := e.Store.Issue(ctx, n, group); err != nil {
		return err
	}
	if err := e.schedule(ctx, TrackReceipt, n.ID, 1, n.NextCheck); err != nil {
		return err
	}
	if err := e.Store.RecordAudit(ctx, Audit{
		Command: auditCommand(n.TenantID, "notification", "create", n.ID), State: "QUEUED", Count: n.Count,
	}); err != nil {
		return err
	}
	return nil
}

func (e *Engine) checkActive(ctx context.Context, w Work) error {
	if !e.enabled(w.TenantID) {
		return e.deferTo(ctx, w, e.now().Add(time.Minute))
	}
	page, err := e.read(ctx, w.TenantID, func(ctx context.Context) ([]Participant, error) {
		return e.Store.ActivePage(ctx, w.TargetID, w.Cursor)
	})
	if err != nil {
		return err
	}
	invalid, err := e.checkOrigins(ctx, w, page)
	if err != nil {
		return err
	}
	return e.complete(ctx, w, func(ctx context.Context, claim *Work) (time.Time, error) {
		p, err := e.Store.Resource(ctx, Policy, w.TargetID, Shared)
		if err != nil {
			return time.Time{}, err
		}
		if p.Stopped() || p.Active != w.Version {
			return time.Time{}, nil
		}
		if len(invalid) > 0 {
			if err := e.Store.MarkReview(ctx, invalid, Revoked); err != nil {
				return time.Time{}, err
			}
		}
		if len(page) < 500 {
			claim.Cursor = ""
			return e.now().Add(time.Minute), nil
		}
		claim.Cursor = page[len(page)-1].Incident.ID
		return e.now(), nil
	})
}

func (e *Engine) checkOrigins(ctx context.Context, w Work, page []Participant) ([]string, error) {
	rows := slices.Clone(page)
	slices.SortFunc(rows, func(a, b Participant) int {
		return cmp.Compare(a.Incident.OpeningRevision,
			b.Incident.OpeningRevision)
	})
	var invalid []string
	for len(rows) > 0 {
		n := 1
		for n < len(rows) && rows[n].Incident.OpeningRevision == rows[0].Incident.OpeningRevision {
			n++
		}
		v, err := e.release(ctx, w.TenantID, Policy, w.TargetID, rows[0].Incident.OpeningRevision)
		if err != nil {
			return nil, err
		}
		s := selection{v: v, refs: rows[:n]}
		if err := e.confirmMembers(ctx, &s); err != nil {
			return nil, err
		}
		for i := range n {
			id := rows[i].Incident.ID
			if !s.eligible[id] {
				invalid = append(invalid, id)
			}
		}
		rows = rows[n:]
	}
	return invalid, nil
}

func (e *Engine) publishResumed(ctx context.Context, changes []Change) error {
	for idx := range changes {
		if err := e.Store.PublishChange(ctx, changes[idx]); err != nil {
			return err
		}
	}
	return nil
}

func (p *Participant) openFor(bucketID string) bool {
	return p.Candidate.BucketID == bucketID && p.Candidate.NotificationID == ""
}
