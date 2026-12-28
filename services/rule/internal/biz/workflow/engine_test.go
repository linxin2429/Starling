package workflow

import (
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

// 只实现当前用例期望的端口。越过事务边界的非预期调用会使测试失败。
type testStore struct {
	Store
	conflicts, commits int
	last               Batch
	previous           CommitResult
	found              bool
	checkpoint         Checkpoint
	action             Action
	receipt            *Result
	execution          Execution
	transition         Transition
	feedback           Feedback
	armed              bool
	deferred           string
	observed           bool
}

func (s *testStore) Committed(context.Context, Input) (CommitResult, bool, error) {
	return s.previous, s.found, nil
}

func (s *testStore) Commit(_ context.Context, b Batch, _ Catalog, _ Destinations) (CommitResult, error) {
	s.commits++
	if s.commits <= s.conflicts {
		return CommitResult{}, Conflict()
	}
	s.last = b
	var result CommitResult
	for i := range b.Items {
		if v := b.Items[i].Execution; v != nil {
			result.Executions = append(result.Executions, v.View)
			s.execution = *v
			if len(v.Actions) > 0 {
				s.action = v.Actions[0]
			}
		}
	}
	return result, nil
}

func (s *testStore) LoadState(context.Context, re.StateKey, time.Time, [32]byte) (Checkpoint, error) {
	return s.checkpoint, nil
}
func (s *testStore) Action(context.Context, string, string) (Action, error) { return s.action, nil }
func (s *testStore) Receive(_ context.Context, f Feedback) error            { s.feedback = f; return nil }

func (s *testStore) Arm(context.Context, Action) error { s.armed = true; return nil }

func (s *testStore) NumberSignal(_ context.Context, a Action, _ Binding, _ Catalog) (Action, error) {
	a.Evidence.Sequence = 1
	return a, nil
}

func (s *testStore) Progress(context.Context, Action) (Execution, *Result, error) {
	return s.execution, s.receipt, nil
}

func (s *testStore) DeferAction(_ context.Context, _ Action, _ time.Time, why string) error {
	s.deferred = why
	return nil
}

func (s *testStore) Apply(_ context.Context, tr Transition, _ Destinations) error {
	s.transition = tr
	return nil
}

type harness struct {
	Catalog
	e          *Engine
	s          *testStore
	clk        *clock.Fake
	b          Binding
	denied     error
	selectErr  error
	count      int
	last       Selection
	checked    Dispatch
	checkedAll []Dispatch
	rejectRule string
}

func id() string        { return idgen.New().String() }
func allow(string) bool { return true }
func (h *harness) Select(_ context.Context, q Selection) ([]Binding, error) {
	h.last = q
	out := make([]Binding, h.count)
	for i := range out {
		out[i] = h.b
	}
	return out, h.selectErr
}

func (h *harness) Authorize(_ context.Context, d Dispatch) (time.Time, error) {
	h.checked = d
	h.checkedAll = append(h.checkedAll, d)
	if h.rejectRule != "" && h.rejectRule == d.RuleID {
		return time.Time{}, forbidden()
	}
	return h.clk.Now().Add(time.Hour), h.denied
}

func (h *harness) Toggle(context.Context, Dispatch, bool) (Result, error) {
	return Result{Revision: 1, Status: Succeeded, CompletedAt: h.clk.Now()}, h.denied
}

func fresh(t *testing.T) *harness {
	t.Helper()
	now := time.Date(2026, time.July, 12, 13, 14, 15, 0, time.UTC)
	h := &harness{clk: clock.NewFake(now), s: &testStore{}, count: 1}
	h.b = Binding{
		TenantID: id(), RuleID: id(), ReleaseID: id(), BindingID: id(), VersionID: id(), StateEpoch: id(),
		BindingRevision: 1, CatalogGeneration: 1, ScopeRevision: 1, ValidFrom: now.Add(-time.Hour),
		Grant: Grant{
			ID: id(), AuthorizerID: id(), PrincipalType: "USER", TenantEpoch: 1,
			PrincipalEpoch: 1, GrantEpoch: 1, OrgTreeVersion: 1,
		},
	}
	h.e = New(Dependencies{Internal: allow, External: allow, Store: h.s, Catalog: h, Clock: h.clk})
	h.plan(t, re.Manual, re.Node{ID: "done", Version: 1, Stop: &re.Stop{}})
	return h
}

func (h *harness) plan(t *testing.T, src re.Source, nodes ...re.Node) {
	t.Helper()
	d := re.Definition{FormatVersion: 1, Trigger: re.Trigger{Kind: src}, EntryID: nodes[0].ID, Nodes: nodes}
	p, ds := re.Compile(t.Context(), d, re.Schema{}, re.Capabilities{Managed: true})
	require.Empty(t, ds)
	params, ds := p.Bind(nil, nil)
	require.Empty(t, ds)
	h.b.Plan, h.b.Definition, h.b.Parameters = p, d, params
}

func (h *harness) request() RunRequest {
	return RunRequest{
		TenantID: h.b.TenantID, RuleID: h.b.RuleID, BindingID: h.b.BindingID, MID: id(),
		RequestID: uuid.NewV4().String(), VersionID: h.b.VersionID, BindingRevision: 1, ActorID: h.b.Grant.AuthorizerID,
		AcceptedAt: h.clk.Now(), InputJSON: []byte("{}"), Grant: h.b.Grant,
	}
}

func TestRunCommitAndRollback(t *testing.T) {
	ctx := t.Context()
	h := fresh(t)
	r := h.request()
	h.s.conflicts = 2
	v, err := h.e.Run(ctx, r)
	require.NoError(t, err)
	require.Equal(t, 3, h.s.commits)
	require.Equal(t, Succeeded, v.Status)
	require.Equal(t, r.MID, v.InputMID)
	require.Equal(t, r.BindingID, h.last.BindingID)
	require.Equal(t, r.AcceptedAt, h.last.At)
	h.e.Internal = nil
	_, err = h.e.Run(ctx, r)
	require.Error(t, err)
	h.s.previous, h.s.found = CommitResult{Duplicate: true, Executions: []ExecutionView{v}}, true
	old, err := h.e.Run(ctx, r)
	require.NoError(t, err)
	require.Equal(t, v.ID, old.ID)
	h.e.Internal = allow
	h.selectErr = unknown("目录不可用")
	input := h.s.last.Input
	input.Redelivered = true
	out, err := h.e.Process(ctx, input)
	require.NoError(t, err)
	require.True(t, out.Duplicate)
	h.s.found = false
	_, err = h.e.Run(ctx, r)
	require.Error(t, err)
	h.selectErr = nil
	h.s.conflicts = 10
	_, err = h.e.Run(ctx, r)
	require.True(t, errorx.IsReason(err, errorx.ReasonConflict))
	h.s.conflicts = 0
	h.count = 65
	_, err = h.e.Run(ctx, r)
	require.Error(t, err)
	h.count = 0
	_, err = h.e.Run(ctx, r)
	require.Error(t, err)
	h.count = 1
	h.b.BindingRevision++
	_, err = h.e.Run(ctx, r)
	require.Error(t, err)
}

func TestRunInvalid(t *testing.T) {
	h := fresh(t)
	for name, change := range map[string]func(*RunRequest){
		"missing_actor":      func(r *RunRequest) { r.ActorID = "" },
		"invalid_access_key": func(r *RunRequest) { r.SourceEventID = id() },
		"malformed":          func(r *RunRequest) { r.InputJSON = []byte("[") },
		"oversize":           func(r *RunRequest) { r.InputJSON = make([]byte, 64<<10+1) },
	} {
		t.Run(name, func(t *testing.T) {
			r := h.request()
			change(&r)
			_, err := h.e.Run(t.Context(), r)
			require.Error(t, err)
		})
	}
	require.Zero(t, h.s.commits)
}
