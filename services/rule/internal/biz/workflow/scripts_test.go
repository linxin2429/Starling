package workflow

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

type scriptPort struct {
	Store
	Remote
	Catalog
	mu        sync.Mutex
	at        time.Time
	groups    map[scriptKey][]string
	results   map[string]string
	malformed bool
}

func (s *scriptPort) Progress(context.Context, Action) (Execution, *Result, error) {
	return Execution{}, nil, nil
}
func (s *scriptPort) Arm(context.Context, Action) error { return nil }
func (s *scriptPort) Authorize(_ context.Context, d Dispatch) (time.Time, error) {
	if d.ActionID == "blocked" {
		return time.Time{}, forbidden()
	}
	return s.at.Add(time.Second), nil
}

func (s *scriptPort) Apply(_ context.Context, tr Transition, _ Destinations) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.results[tr.Original.View.ID] = tr.Observation.Status
	return nil
}

func (s *scriptPort) DeferAction(_ context.Context, a Action, _ time.Time, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.results[a.View.ID] = "deferred"
	return nil
}

func (s *scriptPort) IssueScripts(_ context.Context, a []Action) ([]ScriptReply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.malformed {
		return nil, nil
	}
	out := make([]ScriptReply, len(a))
	key := a[0].scriptKey()
	for i := range a {
		id := a[i].View.ID
		s.groups[key] = append(s.groups[key], id)
		if id == "error" {
			out[i].Err = unknown("脚本池不可用")
		} else {
			out[i].Result = Result{Status: Succeeded, Revision: 1}
		}
	}
	return out, nil
}

func TestScriptGroupsAndFailedItem(t *testing.T) {
	h := fresh(t)
	p := &scriptPort{at: h.clk.Now(), results: map[string]string{}, groups: map[scriptKey][]string{}}
	h.e.Store, h.e.Catalog, h.e.Remote = p, p, p
	ctx := t.Context()
	actions := make([]Action, 0, 9)
	for _, id := range []string{"one", "two", "other", "version", "blocked", "error", "preflight", "digest", "tenant"} {
		a := h.pending(re.Script)
		a.Dispatch.ActionID, a.View.ID = id, id
		a.Dispatch.NodeID = "code"
		a.Intent.Method = "v1"
		switch id {
		case "other":
			a.Dispatch.NodeID = "other"
		case "version":
			a.Dispatch.VersionID = "other"
		case "preflight":
			a.PreparationFailure = "ACTION_EXPIRED"
		case "digest":
			a.Intent.Method = "v2"
		case "tenant":
			a.Dispatch.TenantID = "other"
		}
		actions = append(actions, a)
	}
	require.Error(t, h.e.DeliverScripts(ctx, actions))
	require.Len(t, p.groups, 5)
	require.Equal(t, []string{"one", "two", "error"}, p.groups[actions[0].scriptKey()])
	require.Equal(t, map[string]string{
		"one": Succeeded, "two": Succeeded, "other": Succeeded, "version": Succeeded,
		"blocked": Canceled, "error": "deferred", "preflight": Expired, "digest": Succeeded, "tenant": Succeeded,
	}, p.results)
	p.malformed = true
	require.Error(t, h.e.DeliverScripts(ctx, actions[:1]))
	require.Equal(t, "deferred", p.results["one"])
	require.NoError(t, h.e.DeliverScripts(ctx, nil))
	require.Error(t, h.e.DeliverScripts(ctx, make([]Action, 17)))
	require.Error(t, h.e.DeliverScripts(ctx, []Action{h.pending(re.Notify)}))
	require.Error(t, h.e.issueScriptBatch(ctx, p, actions, []scriptWork{{until: p.at}}, []int{0}))
}
