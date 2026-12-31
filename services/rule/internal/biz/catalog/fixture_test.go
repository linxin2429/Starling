package catalog

import (
	"context"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// memory 用显式的目录代与固定的虚拟时钟控制发布、成员和回退测试。
// 其余依赖故意不实现，以便试跑中任何意外的派发都会使测试失败。
type memory struct {
	Store
	actor      Actor
	clk        *clock.Fake
	rule       Rule
	bindings   []Binding
	view       Snapshot
	tasks      []Task
	requests   map[string][]byte
	seeds      []Seed
	fences     []Fence
	ready      bool
	audit      int
	executions []workflow.ExecutionView
	accepted   workflow.RunRequest
}

type rig struct {
	*Catalog
	store *memory
	scope *scopeAccess
	lines *flow
}

func setup(t *testing.T) *rig {
	t.Helper()
	a := Actor{TenantID: idgen.NewString(), ID: idgen.NewString(), Type: "USER", Direct: true, All: true, Scope: 1}
	clk := clock.NewFake(time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC))
	db := &memory{actor: a, clk: clk, requests: map[string][]byte{}, ready: true}
	db.view = Snapshot{
		Mark: Mark{TenantID: a.TenantID, Generation: 1, CoveredBefore: clk.Now(), LastCutover: clk.Now()},
	}
	acc := fridgeAccess()
	c := New(db, acc, clk, "leader", nil)
	rt := &flow{db: db}
	c.Attach(rt)
	c.SetRollout(func(id string) bool { return id == a.TenantID }, nil)
	return &rig{Catalog: c, store: db, scope: acc, lines: rt}
}

func (f *rig) change() Change {
	return Change{Actor: f.store.actor, Method: "Edit", Reason: "测试", RequestID: uuid.NewV4().String()}
}

func stop(source ruleengine.Source) ruleengine.Definition {
	return ruleengine.Definition{
		FormatVersion: 1, EntryID: "done", Trigger: ruleengine.Trigger{Kind: source},
		Nodes: []ruleengine.Node{{ID: "done", Version: 1, Stop: &ruleengine.Stop{Reason: "ok"}}},
	}
}

func (f *rig) save(t *testing.T, def ruleengine.Definition, s Selector) (Rule, Binding) {
	t.Helper()
	r, err := f.SaveRule(
		t.Context(),
		f.change(),
		Rule{DisplayName: "值班", Kind: "SCENE", Draft: Draft{Definition: def}},
		nil,
	)
	require.NoError(t, err)
	b, err := f.SaveBinding(t.Context(), f.change(), Binding{DisplayName: "默认", RuleID: r.ID, Selector: s})
	require.NoError(t, err)
	return r, b
}

func (f *rig) plan(t *testing.T, r Rule, bind Binding) Publish {
	t.Helper()
	p := Publish{
		Change:           f.change(),
		RuleID:           r.ID,
		Operation:        "PUBLISH",
		BindingRevisions: map[string]int64{bind.ID: bind.Revision},
	}
	p.Expected = r.Revision
	prev, err := f.Preview(t.Context(), p)
	require.NoError(t, err)
	require.True(t, prev.Complete, prev.Diagnostics)
	p.Preview = prev.Digest
	return p
}

func (f *rig) advance(t *testing.T, id string) Release {
	t.Helper()
	ctx := t.Context()
	var cursor Checkpoint
	for range 4 {
		p, err := f.Prepare(ctx, f.store.actor.TenantID, id)
		require.NoError(t, err)
		result, err := f.Apply(ctx, p, cursor)
		require.NoError(t, err)
		if result.Done {
			f.store.clk.Set(result.Task.EffectiveAt)
			require.NoError(t, f.Refresh(ctx, f.store.actor.TenantID))
			return f.store.view.Releases[0]
		}
		cursor = result.Checkpoint
	}
	t.Fatal("发布在足够检查点内未结算")
	return Release{}
}

func (m *memory) InTx(ctx context.Context, tenant string, fn func(context.Context) error) error {
	if tenant != m.actor.TenantID {
		return ErrDenied
	}
	return fn(ctx)
}
func (m *memory) Reserve(ctx context.Context, c Change) ([]byte, error) { return m.Replay(ctx, c) }
func (m *memory) Replay(_ context.Context, c Change) ([]byte, error) {
	return m.requests[c.RequestID], nil
}

func (m *memory) Finish(ctx context.Context, c Change, id string, raw []byte) error {
	m.requests[c.RequestID] = raw
	return m.Audit(ctx, c, id)
}
func (m *memory) Audit(context.Context, Change, string) error { m.audit++; return nil }
func (m *memory) Ensure(context.Context, string) error        { return nil }
func (m *memory) Tenants(context.Context, string, int) ([]string, error) {
	return []string{m.actor.TenantID}, nil
}
func (m *memory) Mark(context.Context, string, bool) (Mark, error)   { return m.view.Mark, nil }
func (m *memory) Snapshot(context.Context, string) (Snapshot, error) { return m.view, nil }
func (m *memory) Cover(_ context.Context, v Mark, _ string, _ [32]byte) (Mark, error) {
	if v.Generation != m.view.Generation {
		return Mark{}, ErrConflict
	}
	m.view.CoveredBefore = m.clk.Now().Add(3 * time.Second)
	return m.view.Mark, nil
}

func (m *memory) Guard(_ context.Context, tenant string, rows []workflow.Binding) error {
	for i := range rows {
		if rows[i].CatalogGeneration != m.view.Generation || rows[i].TenantID != tenant {
			return ErrConflict
		}
	}
	return nil
}

func (m *memory) Acquire(_ context.Context, _, replica string, generation int64) (Mark, error) {
	if m.view.Generation != generation {
		return Mark{}, ErrConflict
	}
	m.view.Owner = replica
	return m.view.Mark, nil
}

func (m *memory) UpdateScope(_ context.Context, _ Mark, d Delta) error {
	if !m.view.Ready || m.view.ScopeSeq != d.Through {
		m.view.Generation++
	}
	m.view.Ready = true
	m.view.ScopeSeq = d.Through
	m.view.CheckedAt = m.clk.Now()
	return nil
}

func (m *memory) Rules(_ context.Context, q Query) ([]Rule, error) {
	if m.rule.ID == "" || q.ID != "" && m.rule.ID != q.ID {
		return nil, nil
	}
	return []Rule{m.rule}, nil
}

func (m *memory) Bindings(_ context.Context, q Query) ([]Binding, error) {
	if q.RuleID != m.rule.ID {
		return nil, nil
	}
	return slices.DeleteFunc(slices.Clone(m.bindings), func(b Binding) bool { return q.ID != "" && b.ID != q.ID }), nil
}

func (m *memory) SaveRule(_ context.Context, v Rule, remove bool, _ int64) error {
	if remove {
		m.rule = Rule{}
	} else {
		m.rule = v
	}
	return nil
}

func (m *memory) SaveBinding(_ context.Context, b Binding, remove bool) error {
	m.bindings = slices.DeleteFunc(m.bindings, func(v Binding) bool { return v.ID == b.ID })
	if !remove {
		m.bindings = append(m.bindings, b)
	}
	return nil
}

func (m *memory) Protect(context.Context, string, string, []Script) ([]Protected, error) {
	return nil, nil
}
func (m *memory) SaveScripts(context.Context, Rule, []Protected) error { return nil }
func (m *memory) Script(context.Context, string, string, string, string) (string, error) {
	return "return {}", nil
}

func (m *memory) References(context.Context, string, string, string, int64) (int64, error) {
	return 0, nil
}

func (m *memory) Versions(_ context.Context, q Query) ([]Version, error) {
	var rows []Version
	for i := range m.view.Releases {
		v := m.view.Releases[i].Version
		if v.RuleID == q.RuleID && (q.ID == "" || v.ID == q.ID) {
			rows = append(rows, v)
		}
	}
	return rows, nil
}

func (m *memory) History(_ context.Context, q Query) ([]Release, error) {
	return slices.DeleteFunc(slices.Clone(m.view.Releases), func(r Release) bool {
		return q.RuleID != r.Version.RuleID || q.ID != "" && q.ID != r.ID ||
			q.VersionID != "" && q.VersionID != r.Version.ID
	}), nil
}

func (m *memory) Submit(_ context.Context, r Release, related ...Release) (Task, error) {
	batch := append([]Release{r}, related...)
	m.view.Releases = append(batch, m.view.Releases...)
	m.view.Generation++
	task := Task{
		ID:        r.TaskID,
		RuleID:    r.Version.RuleID,
		ReleaseID: r.ID,
		VersionID: r.Version.ID,
		Creator:   r.Creator,
		Kind:      "publish",
		State:     "QUEUED",
		CreatedAt: m.clk.Now(),
	}
	m.tasks = append(m.tasks, task)
	return task, nil
}

func (m *memory) Stage(_ context.Context, _ Release, b []Seed) error {
	m.seeds = append(m.seeds, b...)
	return nil
}
func (m *memory) Ready(context.Context, Release, [32]byte) (bool, error) { return m.ready, nil }
func (m *memory) Activate(_ context.Context, r Release, related []Release) error {
	batch := append([]Release{r}, related...)
	copy(m.view.Releases, batch)
	var items []Item
	for j := range batch {
		items = append(items, batch[j].Items...)
	}
	m.view.Generation, m.view.LastCutover = r.Generation, r.EffectiveAt
	for i := len(batch); i < len(m.view.Releases); i++ {
		old := &m.view.Releases[i]
		old.Items = slices.Clone(old.Items)
		for j := range old.Items {
			if old.Items[j].Until.IsZero() && hasBinding(items, old.Items[j].Binding.ID) {
				old.Items[j].Until = r.EffectiveAt
			}
		}
	}
	t := &m.tasks[len(m.tasks)-1]
	t.State, t.EffectiveAt = "SUCCEEDED", r.EffectiveAt
	for i := range m.seeds {
		if m.seeds[i].At.IsZero() {
			m.seeds[i].At = r.EffectiveAt
		}
	}
	return nil
}

func hasBinding(items []Item, id string) bool {
	for i := range items {
		if items[i].Binding.ID == id {
			return true
		}
	}
	return false
}

func (m *memory) Tasks(_ context.Context, q Query, kind string) ([]Task, error) {
	return slices.DeleteFunc(slices.Clone(m.tasks), func(t Task) bool {
		return q.Actor.ID != t.Creator || q.ID != "" && q.ID != t.ID || t.Kind != kind
	}), nil
}

func (m *memory) Cancel(_ context.Context, _ Change, id, kind string) (Task, error) {
	return Task{Kind: kind, ID: id, Canceled: true}, nil
}

func (m *memory) PendingSeeds(context.Context, string, int) ([]Seed, error) {
	return slices.Clone(m.seeds), nil
}

func (m *memory) CloseSeed(_ context.Context, _ string, s Seed) (bool, error) {
	n := len(m.seeds)
	m.seeds = slices.DeleteFunc(m.seeds, func(v Seed) bool { return v.ID == s.ID })
	return len(m.seeds) < n, nil
}

func (m *memory) Head(_ context.Context, _, policy string, revision int64) (Release, error) {
	var head, active int64
	var result Release
	for i := range m.view.Releases {
		r := &m.view.Releases[i]
		v := r.Version.Spec.Draft.Managed
		if v.PolicyID != policy {
			continue
		}
		head = max(head, v.Revision)
		if r.Sealed && r.Operation != "DISABLE" {
			active = max(active, v.Revision)
		}
		if revision == v.Revision || revision == 0 && head == v.Revision {
			result = *r
		}
	}
	if result.ID == "" {
		return Release{}, ErrMissing
	}
	result.ExpectedRevision, result.ActiveRevision = head, active
	return result, nil
}

func (m *memory) Seal(_ context.Context, r Release, f SealCheck) error {
	next := &m.view.Releases[0]
	if next.ID != r.ID {
		return ErrConflict
	}
	next.Sealed = true
	if len(m.view.Releases) > 1 {
		prior := m.view.Releases[1]
		next.PreviousRevision = prior.Version.Spec.Draft.Managed.Revision
		for i := range m.fences {
			m.fences[i].Compatible = f(prior, m.fences[i])
		}
	}
	return nil
}

func (m *memory) Fences(context.Context, Query, int64) ([]Fence, error) {
	return slices.Clone(m.fences), nil
}

func (m *memory) CreateDiagnostic(_ context.Context, d Diagnostic) error {
	m.view.Diagnostics = []Diagnostic{d}
	m.view.Generation++
	return nil
}

func (m *memory) Diagnostics(context.Context, Query) ([]Diagnostic, error) {
	return m.view.Diagnostics, nil
}

func (m *memory) DeleteDiagnostic(context.Context, Diagnostic) error {
	m.view.Diagnostics = nil
	m.view.Generation++
	return nil
}
func (m *memory) Record(context.Context, workflow.ExecutionView) error { return nil }
func (m *memory) ResumeInput(_ context.Context, t Trigger) (workflow.RunRequest, string, error) {
	r := m.accepted
	if r.MID == "" || r.TenantID != t.TenantID || r.ActorID != t.ID || r.RuleID != t.RuleID ||
		t.SourceEventID != r.SourceEventID ||
		t.SourceEventID == "" && t.RequestID != r.RequestID {
		return workflow.RunRequest{}, "", nil
	}
	if !slices.Equal(r.InputJSON, t.Body) {
		return workflow.RunRequest{}, "", ErrConflict
	}
	return r, m.executions[0].ID, nil
}

func (m *memory) Accept(_ context.Context, _ Trigger, r workflow.RunRequest) (workflow.RunRequest, string, error) {
	if m.accepted.MID != "" && r.RequestID == m.accepted.RequestID {
		return m.accepted, m.executions[0].ID, nil
	}
	m.accepted = r
	return r, "", nil
}
func (m *memory) Completed(context.Context, workflow.RunRequest, string) error { return nil }

type flow struct {
	workflow.Views
	db          *memory
	schedules   []bool
	scheduled   workflow.Binding
	actions     map[string]workflow.Dispatch
	originCalls int
	capacity    error
	unstarted   bool
}

func (r *flow) Run(_ context.Context, q workflow.RunRequest) (workflow.ExecutionView, error) {
	v := workflow.ExecutionView{
		ID: idgen.NewString(), TenantID: q.TenantID, RuleID: q.RuleID, InputMID: q.MID, BindingID: q.BindingID,
		BindingRevision: q.BindingRevision, VersionID: q.VersionID, ObjectID: q.DeviceID, Status: "SUCCEEDED",
	}
	r.db.executions = append(r.db.executions, v)
	return v, nil
}

func (r *flow) Schedule(_ context.Context, b workflow.Binding, _ time.Time, enabled bool) error {
	r.scheduled = b
	r.schedules = append(r.schedules, enabled)
	return nil
}

func (r *flow) GetExecution(_ context.Context, _ workflow.Query) (workflow.ExecutionView, error) {
	return r.db.executions[0], nil
}

func (r *flow) ListExecutions(_ context.Context, q workflow.Query) ([]workflow.ExecutionView, error) {
	return slices.DeleteFunc(slices.Clone(r.db.executions), func(v workflow.ExecutionView) bool {
		return q.ExecutionID != "" && q.ExecutionID != v.ID || !q.All && !slices.Contains(q.DeviceIDs, v.ObjectID)
	}), nil
}

func (r *flow) ListActions(_ context.Context, q workflow.Query) ([]workflow.ActionView, error) {
	return []workflow.ActionView{{ExecutionID: q.ExecutionID, ID: "send"}}, nil
}

func (r *flow) GetAction(context.Context, workflow.Query) (workflow.ActionView, error) {
	return workflow.ActionView{ID: "send", Kind: string(ruleengine.Notify)}, nil
}

func (r *flow) RetryAction(_ context.Context, q workflow.RetryRequest) (workflow.ActionView, error) {
	return workflow.ActionView{ID: q.ActionID, ExecutionID: q.ExecutionID, Status: "READY"}, nil
}

func (r *flow) ListWaits(_ context.Context, q workflow.Query) ([]workflow.WaitView, error) {
	return []workflow.WaitView{{BindingID: q.BindingID}}, nil
}

func (r *flow) Recompute(_ context.Context, q workflow.RecomputeRequest) (string, error) {
	id := idgen.NewString()
	r.db.tasks = append(r.db.tasks, Task{ID: id, Creator: q.ActorID, Kind: "recompute"})
	return id, nil
}

func (r *flow) ListDifferences(context.Context, string, string, string, string, int) ([]workflow.Difference, error) {
	return []workflow.Difference{{Revision: 2}}, nil
}

func (r *flow) ManagedActions(_ context.Context, _ string, _ []string) (map[string]workflow.Dispatch, error) {
	r.originCalls++
	return r.actions, nil
}

func (r *flow) CheckExpansion(context.Context, string) error { return r.capacity }

func (r *flow) AlarmStarted(context.Context, string) (bool, error) { return !r.unstarted, nil }

func (r *flow) CheckManagedAction(context.Context, string, string, int64, string, string) (bool, error) {
	return true, nil
}

func (a *scopeAccess) Visible(_ context.Context, _ Actor, ids []string) ([]string, error) {
	return slices.DeleteFunc(slices.Clone(ids), func(v string) bool { _, ok := a.proof.Active[v]; return !ok }), nil
}

func (a *scopeAccess) Changes(_ context.Context, m Mark) (Changes, error) {
	return Changes{Through: m.ScopeSeq}, nil
}
func (a *scopeAccess) ValidateScript(context.Context, string, string, Script) error { return nil }
func (a *scopeAccess) TestScript(_ context.Context, _, _ string, _ Script, in []byte) ([]byte, string, error) {
	return in, "OK", nil
}
