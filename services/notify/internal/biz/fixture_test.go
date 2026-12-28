package biz

import (
	"context"
	"crypto/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// 内存端口隔离数据库之外的业务状态机，额外检查跨服务授权不可在本地事务内等待。
type fixture struct {
	s                                                   *System
	clock                                               *clock.Fake
	editor, reviewer                                    Actor
	users                                               []uuid.UUID
	mail                                                string
	revision                                            int64
	revoke, stale, active, closed                       bool
	denial                                              string
	sourceErr, errorAtRead, errorAtSave, errorAtEnqueue error
	guard                                               []byte
	req                                                 map[uuid.UUID]*Change
	configs                                             map[Reference]*Resource
	proofs                                              map[uuid.UUID]*Challenge
	prefs                                               map[uuid.UUID]*Preference
	reads                                               map[uuid.UUID]time.Time
	activated                                           map[uuid.UUID][]uuid.UUID
	rejected                                            map[string]bool
	inbox                                               map[uuid.UUID]*InboxMessage
	intake                                              map[uuid.UUID]*Intent
	results                                             map[uuid.UUID]*Notification
	targets                                             map[uuid.UUID]*Target
	batches                                             map[string]uuid.UUID
	probes                                              map[uuid.UUID]*Probe
	duties                                              []uuid.UUID
	messages                                            []*InboxMessage
	jobs                                                []dispatch.Job
	attempts                                            []dispatch.Attempt
	records, retries, completions                       int
	delay                                               time.Time
	integrity, signalFailure                            int
	work                                                []Work
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	tenant := idgen.New()
	f := &fixture{
		clock:    clock.NewFake(time.Date(2026, 12, 31, 23, 55, 0, 0, time.UTC)),
		editor:   Actor{TenantID: tenant, UserID: idgen.New(), All: true},
		reviewer: Actor{TenantID: tenant, UserID: idgen.New(), All: true},
		guard:    []byte{1}, revision: 1, mail: "user@example.test",
		req: map[uuid.UUID]*Change{}, configs: map[Reference]*Resource{}, proofs: map[uuid.UUID]*Challenge{},
		prefs: map[uuid.UUID]*Preference{}, reads: map[uuid.UUID]time.Time{}, rejected: map[string]bool{},
		inbox: map[uuid.UUID]*InboxMessage{}, intake: map[uuid.UUID]*Intent{},
		results: map[uuid.UUID]*Notification{},
		targets: map[uuid.UUID]*Target{}, batches: map[string]uuid.UUID{}, probes: map[uuid.UUID]*Probe{},
	}
	f.users = []uuid.UUID{f.editor.UserID, f.reviewer.UserID}
	g, err := (rollout.Config{Internal: tenant.String(), External: tenant.String()}).Compile("prod")
	require.NoError(t, err)
	f.s = New(f, f, f.clock, idgen.V7{}, []byte(rand.Text()+rand.Text()), hintSink{f}, testMetrics{f}, 1, g)
	f.s.SetQueue(f)
	return f
}

func (f *fixture) Tx(ctx context.Context, tenant uuid.UUID, fn func(context.Context) error) error {
	if tenant != f.editor.TenantID || f.active {
		return ErrIntegrity
	}
	f.active = true
	defer func() { f.active = false }()
	return fn(ctx)
}

func (f *fixture) Previous(_ context.Context, c *Call, locked bool) (*Change, error) {
	if locked != f.active {
		return nil, ErrIntegrity
	}
	return f.req[c.RequestID], f.errorAtRead
}

func (f *fixture) Record(_ context.Context, c *Call, v *Change) error {
	if !f.active {
		return ErrIntegrity
	}
	f.records++
	if c.RequestID != uuid.Nil {
		f.req[c.RequestID] = v
	}
	return nil
}

func (f *fixture) Resource(_ context.Context, tenant uuid.UUID, k Kind, ref Reference) (*Resource, error) {
	if f.errorAtRead != nil {
		return nil, f.errorAtRead
	}
	var found *Resource
	for _, r := range f.configs {
		if tenant != f.editor.TenantID || k != r.Kind || r.ID != ref.ID || ref.Version != 0 &&
			ref.Version != r.Version {
			continue
		}
		if found == nil || found.Version < r.Version {
			found = r
		}
	}
	if found == nil {
		return nil, ErrNotFound
	}
	return new(*found), nil
}

func (f *fixture) Resources(_ context.Context, _ uuid.UUID, k Kind, _ Page) ([]*Resource, int32, error) {
	var all []*Resource
	var count int32
	for _, r := range f.configs {
		if r.Kind == k {
			all = append(all, new(*r))
			count++
		}
	}
	return all, count, nil
}

func (f *fixture) Save(_ context.Context, _ uuid.UUID, old, r *Resource, all bool) error {
	if !f.active {
		return ErrIntegrity
	}
	if f.errorAtSave != nil {
		return f.errorAtSave
	}
	if old != nil && f.configs[old.Reference].Sequence != old.Sequence {
		return ErrConflict
	}
	if all {
		for _, prev := range f.configs {
			if prev.ID == r.ID {
				prev.State = Disabled
			}
		}
	}
	f.configs[r.Reference] = new(*r)
	if r.Kind == Announcement && r.State == Published && r.StartTime().After(r.ApprovedAt) {
		f.addWork(f.editor.TenantID, r.RevisionID, "activate", r.StartTime())
	}
	return nil
}

func (f *fixture) Current(_ context.Context, _ uuid.UUID, deps []*Resource) error {
	for _, dep := range deps {
		r := f.configs[dep.Reference]
		if r == nil || r.Sequence != dep.Sequence {
			return ErrConflict
		}
	}
	return nil
}

func (f *fixture) ProbePassed(_ context.Context, _ uuid.UUID, r *Resource,
	after time.Time, policy int64,
) (bool, error) {
	for _, p := range f.probes {
		if p.Channel == r.Reference && p.Result == "CONNECTED" && p.CreatedAt.After(after) &&
			p.PolicyRevision == policy {
			return true, nil
		}
	}
	return false, nil
}

func (f *fixture) VerificationChannel(_ context.Context, _ uuid.UUID, field string) (*Resource, error) {
	for _, r := range f.configs {
		if r.State == Published && r.Definition.Verification &&
			addressType(r.Definition.ChannelType) == field {
			return new(*r), nil
		}
	}
	return nil, ErrUnverified
}

func (f *fixture) Preference(_ context.Context, a Actor) (*Preference, error) {
	if p := f.prefs[a.UserID]; p != nil {
		return new(*p), nil
	}
	return &Preference{UserID: a.UserID, Revision: 1}, nil
}

func (f *fixture) SavePreference(_ context.Context, a Actor, p *Preference, old int64) error {
	if p.Revision != old+1 {
		return ErrConflict
	}
	f.prefs[a.UserID] = new(*p)
	return nil
}

func (f *fixture) Challenge(_ context.Context, _, id uuid.UUID, _ bool) (*Challenge, error) {
	if c := f.proofs[id]; c != nil {
		return new(*c), nil
	}
	return nil, ErrNotFound
}

func (f *fixture) Proof(_ context.Context, a Actor, field string) (*Challenge, error) {
	for _, c := range f.proofs {
		if c.UserID == a.UserID && c.Field == field && !c.VerifiedAt.IsZero() && c.InvalidatedAt.IsZero() {
			return new(*c), nil
		}
	}
	return nil, ErrNotFound
}

func (f *fixture) SaveChallenge(_ context.Context, _ uuid.UUID, c *Challenge, _ bool) error {
	f.proofs[c.ID] = new(*c)
	return nil
}

func (f *fixture) InvalidateContact(_ context.Context, _, contact uuid.UUID) error {
	for _, c := range f.proofs {
		if c.ContactID == contact {
			c.InvalidatedAt = f.clock.Now()
		}
	}
	return nil
}

func (f *fixture) Deny(_ context.Context, _ uuid.UUID, d Denial) error {
	f.rejected[d.Kind+string(d.AddressHash)] = d.VerifiedAt.IsZero()
	return nil
}

func (f *fixture) Denied(_ context.Context, _ uuid.UUID, k string, dst []byte) (bool, error) {
	return f.rejected[k+string(dst)], nil
}

func (f *fixture) Inbox(_ context.Context, a Actor, id uuid.UUID, _ bool) (*InboxMessage, error) {
	if m := f.inbox[id]; m != nil && m.UserID == a.UserID {
		return new(*m), nil
	}
	return nil, ErrNotFound
}

func (f *fixture) Inboxes(_ context.Context, a Actor, _ Page) ([]*InboxMessage, error) {
	var out []*InboxMessage
	for _, m := range f.inbox {
		if m.UserID == a.UserID && m.DeletedAt.IsZero() {
			out = append(out, new(*m))
		}
	}
	return out, nil
}

func (f *fixture) InboxSlot(context.Context, uuid.UUID, uuid.UUID, time.Time) (time.Time, error) {
	return f.delay, nil
}

func (f *fixture) InsertInbox(_ context.Context, _ uuid.UUID, m *InboxMessage) error {
	f.inbox[m.ID] = new(*m)
	return nil
}

func (f *fixture) SaveInbox(_ context.Context, _ Actor, m *InboxMessage) error {
	f.inbox[m.ID] = new(*m)
	return nil
}

func (f *fixture) Unread(_ context.Context, a Actor, _ time.Time) (int32, error) {
	var count int32
	for _, m := range f.inbox {
		if m.UserID == a.UserID && m.DeletedAt.IsZero() && m.ReadAt.IsZero() {
			count++
		}
	}
	return count, nil
}

func (f *fixture) Announcements(ctx context.Context, a Actor, _ time.Time) ([]*Resource, error) {
	all, _, err := f.Resources(ctx, a.TenantID, Announcement, Page{})
	return all, err
}

func (f *fixture) ReadAt(_ context.Context, a Actor, r *Resource) (time.Time, error) {
	users := r.Approval.Targets
	if r.StartTime().After(r.ApprovedAt) {
		var ok bool
		users, ok = f.activated[r.RevisionID]
		if !ok {
			return time.Time{}, ErrNotFound
		}
	}
	if !r.Definition.AllUsers && !slices.Contains(users, a.UserID) {
		return time.Time{}, ErrNotFound
	}
	return f.reads[r.ID], nil
}

func (f *fixture) MarkAnnouncement(_ context.Context, _ Actor, id uuid.UUID, at time.Time) (time.Time, error) {
	if f.reads[id].IsZero() {
		f.reads[id] = at
	}
	return f.reads[id], nil
}

func (f *fixture) Guard(_ context.Context, _ uuid.UUID, _ bool) ([]byte, error) {
	return slices.Clone(f.guard), nil
}

func (f *fixture) Stage(_ context.Context, t uuid.UUID, in *Intent) (string, error) {
	if old := f.intake[in.MID]; old != nil {
		if !slices.Equal(old.Digest, in.Digest) {
			return "quarantined", nil
		}
		return "duplicate", nil
	}
	f.intake[in.MID] = new(*in)
	f.addWork(t, in.MID, "resolve", f.clock.Now())
	return "accepted", nil
}

func (f *fixture) Staged(_ context.Context, _, mid uuid.UUID) (*Intent, error) {
	in := f.intake[mid]
	if in == nil {
		return nil, ErrNotFound
	}
	return new(*in), nil
}

func (f *fixture) CompleteStage(context.Context, uuid.UUID, uuid.UUID, []byte, string) error {
	f.completions++
	return nil
}

func (f *fixture) Bind(_ context.Context, _ uuid.UUID, n *Notification) (bool, error) {
	if f.results[n.ID] != nil {
		return false, nil
	}
	f.results[n.ID] = new(*n)
	return true, nil
}

func (f *fixture) reserve(_ context.Context, t uuid.UUID, k BatchKey, _ int) (uuid.UUID, error) {
	idx := string(k.Digest)
	if f.batches[idx] == uuid.Nil {
		f.batches[idx] = idgen.New()
		f.addWork(t, f.batches[idx], "deliver", k.Due)
	}
	return f.batches[idx], nil
}
func (f *fixture) Seal(context.Context, uuid.UUID, uuid.UUID) error     { return nil }
func (f *fixture) Capacity(context.Context, uuid.UUID, []*Target) error { return nil }
func (f *fixture) InsertTarget(_ context.Context, _ uuid.UUID, v *Target) error {
	f.targets[v.ID] = new(*v)
	return nil
}

func (f *fixture) UpdateTarget(ctx context.Context, t uuid.UUID, v *Target) error {
	return f.InsertTarget(ctx, t, v)
}

func (f *fixture) Members(_ context.Context, _, group uuid.UUID, _ bool) ([]Member, error) {
	var out []Member
	for _, v := range f.targets {
		if v.DispatchID == group {
			out = append(out, Member{Request: new(*f.results[v.NotificationID]), Target: new(*v)})
		}
	}
	slices.SortFunc(out, func(a, b Member) int {
		return strings.Compare(a.Target.ID.
			String(), b.Target.ID.String())
	})
	return out, nil
}

func (f *fixture) Notification(_ context.Context, _, id uuid.UUID, _ bool) (*Notification, error) {
	if n := f.results[id]; n != nil {
		return new(*n), nil
	}
	return nil, ErrNotFound
}

func (f *fixture) NotificationPage(_ context.Context, _ Actor, sources []string,
	_ bool, _ Page,
) ([]*Notification, error) {
	var rows []*Notification
	for _, n := range f.results {
		if slices.Contains(sources, n.Source) {
			rows = append(rows, new(*n))
		}
	}
	return rows, nil
}

func (f *fixture) Targets(_ context.Context, _, id uuid.UUID, _ Page) ([]*Target, error) {
	var rows []*Target
	for _, v := range f.targets {
		if v.NotificationID == id {
			rows = append(rows, new(*v))
		}
	}
	return rows, nil
}

func (f *fixture) CountTargets(ctx context.Context, t uuid.UUID, n *Notification) (Outcome, error) {
	targets, err := f.Targets(ctx, t, n.ID, Page{})
	if err != nil {
		return Outcome{}, err
	}
	return Reduce(targets)
}

func (f *fixture) Publish(_ context.Context, _ uuid.UUID, n *Notification) error {
	f.results[n.ID] = new(*n)
	return nil
}
func (f *fixture) ProbeInbox(context.Context, Actor) error { return nil }
func (f *fixture) SaveProbe(_ context.Context, _ uuid.UUID, p *Probe) error {
	f.probes[p.ID] = new(*p)
	return nil
}

func (f *fixture) Probe(_ context.Context, _, id uuid.UUID) (*Probe, error) {
	if p := f.probes[id]; p != nil {
		return new(*p), nil
	}
	return nil, ErrNotFound
}

func (f *fixture) addWork(t, id uuid.UUID, kind string, due time.Time) {
	f.work = append(f.work, Work{TenantID: t, ID: idgen.New(), ObjectID: id, Kind: kind, Generation: 1, DueAt: due})
}

func (f *fixture) Claim(_ context.Context, limit int) ([]Work, error) {
	n := min(limit, len(f.work))
	out := slices.Clone(f.work[:n])
	f.work = f.work[n:]
	return out, nil
}
func (f *fixture) Lease(context.Context, Work) error { return nil }
func (f *fixture) Finish(_ context.Context, w Work, next time.Time) error {
	if !next.IsZero() {
		w.Generation++
		w.DueAt = next
		f.work = append(f.work, w)
	}
	return nil
}
func (f *fixture) OrphanCheck(context.Context, uuid.UUID, time.Time) error { return nil }
func (f *fixture) Reconcile(context.Context) error                         { return nil }

func (f *fixture) Check(ctx context.Context, t uuid.UUID, grants []Grant) ([]Grant, error) {
	if t != f.editor.TenantID || f.active || len(grants) == 0 {
		return nil, ErrIntegrity
	}
	TrackGrant(ctx, f)
	out := slices.Clone(grants)
	for i, g := range out {
		if g.UserID == uuid.Nil || slices.Contains(g.Permissions, f.denial) {
			return nil, ErrDenied
		}
		out[i].TenantEpoch, out[i].GrantEpoch, out[i].PrincipalEpoch = 1, 2, 3
		out[i].Scope = principal.ScopeAll
		if g.Purpose == "SELF_ADDRESS_VERIFY" {
			out[i].Scope = principal.ScopeSelf
		}
	}
	return out, nil
}

func (f *fixture) Recipients(_ context.Context, _ uuid.UUID, sel []Selector,
	field string, only []uuid.UUID,
) ([]Recipient, error) {
	if f.active {
		return nil, ErrIntegrity
	}
	var rows []Recipient
	for _, user := range f.users {
		if len(only) > 0 && !slices.Contains(only, user) {
			continue
		}
		r := Recipient{UserID: user, Revision: f.revision, Available: true}
		var idx int32
		for _, s := range sel {
			if s.Kind != User || s.ID == user {
				r.Selectors = append(r.Selectors, idx)
			}
			idx++
		}
		if field == "EMAIL" {
			r.Address = f.mail
		}
		if field == "PHONE" {
			r.Address = "+8613812345678"
		}
		if len(r.Selectors) > 0 {
			rows = append(rows, r)
		}
	}
	return rows, nil
}

func (f *fixture) OnCall(context.Context, uuid.UUID, uuid.UUID, time.Time) ([]uuid.UUID, int64, error) {
	return f.duties, 9, nil
}

func (f *fixture) Source(_ context.Context, _ uuid.UUID, in *Intent) (Evidence, error) {
	if f.active {
		return Evidence{}, ErrIntegrity
	}
	event := "TRIGGER"
	if in.Source == SourceRule {
		event = "RULE"
	}
	return Evidence{
		Authorized: !f.revoke, Until: f.clock.Now().Add(time.Second), OriginalMID: in.MID.String(),
		Origin: Origin{EventType: event, MergeScope: in.Route.ID.String()},
	}, f.sourceErr
}
func (f *fixture) Valid() bool       { return !f.stale }
func (f *fixture) CanDispatch() bool { return !f.stale && !f.closed }
func (f *fixture) Enqueue(ctx context.Context, j dispatch.Job) error {
	if f.errorAtEnqueue != nil {
		return f.errorAtEnqueue
	}
	f.jobs = append(f.jobs, j)
	if j.Operation == dispatch.Probe {
		return f.s.Settle(ctx, dispatch.Update{Ref: j.Ref, State: "CONNECTED"})
	}
	return nil
}
func (f *fixture) Retry(context.Context, string, string, string) error { f.retries++; return nil }
func (f *fixture) Lookup(context.Context, string, string) (dispatch.Update, error) {
	return dispatch.Update{}, nil
}

func (f *fixture) Attempts(context.Context, string, string) ([]dispatch.Attempt, error) {
	return f.attempts, nil
}

type hintSink struct{ f *fixture }

func (h hintSink) Inbox(_ context.Context, _ uuid.UUID, m *InboxMessage) error {
	h.f.messages = append(h.f.messages, new(*m))
	if h.f.closed {
		return ErrUnavailable
	}
	return nil
}

type testMetrics struct{ f *fixture }

func (testMetrics) Request(context.Context, string, string)        {}
func (testMetrics) Target(context.Context, string, string, string) {}
func (m testMetrics) Inbox(_ context.Context, result string, _ time.Duration) {
	if result == "hint_error" {
		m.f.signalFailure++
	}
}
func (testMetrics) Merged(context.Context, string, int) {}
func (m testMetrics) Integrity(context.Context, string) { m.f.integrity++ }
func (testMetrics) SLI(context.Context, string, bool)   {}
