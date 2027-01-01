package workflow

import (
	"bytes"
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

type endpoint struct {
	Destination
	lookups, issues, retries int
	observation              Result
	reply                    Result
	lost, missing            error
}

func (d *endpoint) Lookup(context.Context, Action) (Result, error) {
	d.lookups++
	return d.observation, d.missing
}

func (d *endpoint) Issue(context.Context, Action) (Result, error)             { d.issues++; return d.reply, d.lost }
func (d *endpoint) RecheckOffline(context.Context, OfflineSpan) (bool, error) { return false, nil }
func (d *endpoint) Retry(context.Context, string, string, string) error       { d.retries++; return d.lost }

func (d *endpoint) Result(context.Context, string, string) (Result, error) {
	return d.observation, d.missing
}

func actionNode(kind re.ActionKind) re.Node {
	return re.Node{ID: "notify", Version: 1, Action: &re.Action{Kind: kind, Target: id(), Revision: 1}}
}

func (h *harness) runAction(t *testing.T, n ...re.Node) Action {
	t.Helper()
	h.plan(t, re.Manual, n...)
	_, err := h.e.Run(t.Context(), h.request())
	require.NoError(t, err)
	require.NotEmpty(t, h.s.action.View.ID)
	return h.s.action
}

func TestDelayedContinuation(t *testing.T) {
	h := fresh(t)
	ctx := t.Context()
	n := re.Node{ID: "wait", Version: 1, Action: &re.Action{Kind: re.Delay, Delay: time.Second, Next: "notify"}}
	a := h.runAction(t, n, actionNode(re.Notify))
	require.NotNil(t, h.s.execution.Cursor)
	h.clk.Advance(time.Second)
	require.NoError(t, h.e.Deliver(ctx, a))
	require.False(t, h.s.transition.Advance)
	h.s.receipt = &Result{Revision: 1, Status: Succeeded, CompletedAt: h.clk.Now()}
	require.NoError(t, h.e.Deliver(ctx, a))
	after := &h.s.transition.Execution
	require.True(t, h.s.transition.Advance)
	require.Len(t, after.Actions, 2)
	out := after.Actions[1]
	require.Equal(t, a.Dispatch.ActorID, out.Dispatch.ActorID)
	require.Equal(t, a.Dispatch.RootMID, out.Dispatch.RootMID)
	require.NotEmpty(t, out.NotificationID)
	require.LessOrEqual(t, out.Dispatch.Deadline.Sub(h.clk.Now()), time.Hour)
	h.e.Internal = nil
	require.NoError(t, h.e.Deliver(ctx, a))
	require.True(t, h.s.transition.Blocked)
	require.Len(t, h.s.transition.Execution.Actions, 1)
}

func (h *harness) pending(kind re.ActionKind) Action {
	now := h.clk.Now()
	a := Action{
		Intent: re.Intent{NodeID: "send", Kind: kind, Path: "a"},
		Dispatch: Dispatch{
			TenantID: h.b.TenantID, ActionID: id(), VersionID: h.b.VersionID, DestinationID: id(),
			DeviceID: id(), Deadline: now.Add(time.Minute), Kind: string(kind), TargetRevision: 1,
		},
		RequestHash: bytes.Repeat([]byte{1}, 32),
		View:        ActionView{Status: Ready, Revision: 1, CreatedAt: now, Kind: string(kind)},
	}
	a.View.ID = a.Dispatch.ActionID
	h.s.action = a
	return a
}

func TestDispatchAfterLostReply(t *testing.T) {
	h := fresh(t)
	ctx := t.Context()
	a := h.pending(re.SetProperty)
	d := &endpoint{lost: unknown("回执丢失")}
	h.e.Remote = d
	require.Error(t, h.e.Deliver(ctx, a))
	require.Equal(t, 1, d.issues)
	require.True(t, h.s.armed)
	require.NotEmpty(t, h.s.deferred)
	a.Armed = true
	d.observation = Result{Status: Succeeded, Revision: 2, DownstreamID: id()}
	require.NoError(t, h.e.Deliver(ctx, a))
	require.Equal(t, 1, d.issues)
	require.Equal(t, 1, d.lookups)
	require.True(t, h.s.transition.Advance)
	require.Equal(t, Succeeded, h.s.transition.Observation.Status)
	d.missing = errorx.NotFound("COMMAND_NOT_FOUND", "未找到命令")
	d.reply, d.lost = d.observation, nil
	require.NoError(t, h.e.Deliver(ctx, a))
	require.Equal(t, 2, d.issues)
	require.Equal(t, 2, d.lookups)
	a.View.DownstreamRevision = 1
	require.Error(t, h.e.Deliver(ctx, a))
	require.Equal(t, 2, d.issues)
	h.clk.Advance(2 * time.Minute)
	require.NoError(t, h.e.Deliver(ctx, a))
	require.Equal(t, Unknown, h.s.transition.Observation.Status)
	require.Equal(t, 2, d.issues)
	a.Armed = false
	require.NoError(t, h.e.Deliver(ctx, a))
	require.Equal(t, Expired, h.s.transition.Observation.Status)
	require.Equal(t, 2, d.issues)
}

func TestAuthorizationAndRollback(t *testing.T) {
	h := fresh(t)
	ctx := t.Context()
	a := h.pending(re.InvokeService)
	h.s.action.Armed = true
	tenant, version, device := h.b.TenantID, h.b.VersionID, a.Dispatch.DestinationID
	permit, err := h.e.AuthorizeCommandDispatch(ctx, tenant, a.View.ID, device, version, a.RequestHash)
	require.NoError(t, err)
	require.Equal(t, h.clk.Now().Add(time.Second), permit.ValidUntil)
	_, err = h.e.AuthorizeCommandDispatch(ctx, tenant, a.View.ID, device, version, bytes.Repeat([]byte{2}, 32))
	require.Error(t, err)
	h.e.External = nil
	_, err = h.e.AuthorizeCommandDispatch(ctx, tenant, a.View.ID, device, version, a.RequestHash)
	require.Error(t, err)
	require.NoError(t, h.e.Deliver(ctx, a))
	require.Equal(t, Canceled, h.s.transition.Observation.Status)
	a = h.pending(re.Subscription)
	a.View.Status = Succeeded
	h.s.action = a
	h.s.action.Dispatch.Ancestors = []Dispatch{a.Dispatch}
	h.clk.Advance(2 * time.Hour)
	_, err = h.e.AuthorizeAction(ctx, tenant, a.View.ID)
	require.Error(t, err)
	_, err = h.e.AuthorizeRead(ctx, tenant, a.View.ID)
	require.NoError(t, err)
	require.True(t, h.checked.ReadOnly)
	h.clk.Advance(72 * time.Hour)
	_, err = h.e.AuthorizeRead(ctx, tenant, a.View.ID)
	require.Error(t, err)
}

func TestNotificationAuthorization(t *testing.T) {
	h := fresh(t)
	ctx := t.Context()
	a := h.runAction(t, actionNode(re.Notify))
	h.s.action.RequestHash = bytes.Repeat([]byte{3}, 32)
	check := func(route string) error {
		_, _, err := h.e.CheckNotificationAuthorization(ctx, h.b.TenantID, a.NotificationID, a.View.ID, route,
			a.Dispatch.TargetRevision, h.s.action.RequestHash)
		return err
	}
	require.NoError(t, check(a.Dispatch.DestinationID))
	require.True(t, errorx.IsCode(check(id()), errorx.CodeNotFound))
	d := &endpoint{observation: Result{Revision: 1, Status: Accepted}}
	h.e.Remote = d
	require.NoError(t, h.e.Deliver(ctx, a))
	require.Equal(t, 1, d.lookups)
	require.Zero(t, d.issues)
	a.RetryID = uuid.NewV4().String()
	d.reply = Result{Revision: 2, Status: Succeeded}
	require.NoError(t, h.e.Deliver(ctx, a))
	require.Equal(t, 1, d.issues)
	require.True(t, h.s.transition.Advance)
}

func TestDeliveryChecks(t *testing.T) {
	h := fresh(t)
	ctx := t.Context()
	d := &endpoint{observation: Result{Revision: 2, Status: Succeeded}}
	h.e.SetSink(d)
	h.e.SetSubscription(d)
	a := h.runAction(t, actionNode(re.Sink))
	a.RetryID = uuid.NewV4().String()
	require.NoError(t, h.e.Deliver(ctx, a))
	require.Equal(t, 1, d.retries)
	h.clk.Advance(48 * time.Hour)
	_, err := h.e.AuthorizeSinkQuery(ctx, h.b.TenantID, a.View.ID)
	require.NoError(t, err)
	require.True(t, h.checked.ReadOnly)
	a = h.pending(re.Subscription)
	a.Dispatch.SourceKind = string(re.Raw)
	require.NoError(t, h.e.fillIntent(&a, Input{Raw: []byte{0xff, 0x14}}, &Decision{}))
	require.Equal(t, "application/octet-stream", a.Dispatch.ContentType)
	require.Equal(t, []byte{0xff, 0x14}, a.Dispatch.Payload)
	require.NoError(t, h.e.Deliver(ctx, a))
	require.Equal(t, 1, d.retries)
}

func TestSignalEvidenceAndSuppression(t *testing.T) {
	h := fresh(t)
	ctx := t.Context()
	a := h.pending(re.ManagedSignal)
	a.Intent.Signal = "RAISE"
	a.Intent.Inputs = map[string]re.Value{"temp": {Type: re.Int, Int: 10}, "ok": {Type: re.Bool, Bool: true}}
	h.b.Dimensions = []Dimension{{Constant: "sample"}, {Identifier: "temp"}, {Identifier: "ok"}, {Identifier: "cause"}}
	h.b.PolicyID = id()
	h.b.PolicyRevision = 3
	h.b.Definition.Nodes[0].Window = &re.Window{Kind: re.Offline, MaxGap: time.Minute}
	dec := Decision{Binding: h.b}
	in := h.input(re.Status)
	require.Error(t, h.e.fillIntent(&a, in, &dec))
	in.Envelope.Fields = map[string]re.Reading{"cause": {Value: re.Value{Type: re.Text, Text: "lost"}}}
	require.NoError(t, h.e.fillIntent(&a, in, &dec))
	require.Equal(t, "OFFLINE_DURATION", a.Evidence.Kind)
	require.Equal(t, []string{"sample", "10", "true", "lost"}, a.Evidence.DedupValues)
	h.e.Remote = &endpoint{}
	require.NoError(t, h.e.Deliver(ctx, a))
	require.Equal(t, Skipped, h.s.transition.Observation.Status)
	require.False(t, h.s.armed)
}

func TestNotificationDeadlines(t *testing.T) {
	for _, ttl := range []time.Duration{0, time.Minute, 3 * time.Hour} {
		t.Run(ttl.String(), func(t *testing.T) {
			h := fresh(t)
			n := actionNode(re.Notify)
			n.Action.Timeout = ttl
			n.Action.Completion = Succeeded
			a := h.runAction(t, n)
			start := h.clk.Now()
			send := ttl
			if send == 0 {
				send = time.Hour
			}
			require.Equal(t, start.Add(send), a.Dispatch.Deadline)
			require.Equal(t, start.Add(24*time.Hour), a.View.Deadline)
			a.View.Status = Accepted
			a.ReconcileUntil = start.Add(72 * time.Hour)
			require.Equal(t, a.View.Deadline, receiptDeadline(a))
			a.View.Status = Unknown
			for _, tt := range []struct{ now, want int }{{1, 24}, {24, 48}, {48, 71}, {71, 72}} {
				now := start.Add(time.Duration(tt.now) * time.Hour)
				require.Equal(t, start.Add(time.Duration(tt.want)*time.Hour), nextCheck(a, now))
			}
			a.Dispatch.Deadline = start.Add(59 * time.Second)
			h.e.admitAction(&a, &Decision{Binding: h.b}, start)
			require.Equal(t, "ACTION_EXPIRED", a.PreparationFailure)
		})
	}
}

func TestResolvedActionMayCloseWithoutCurrentGrant(t *testing.T) {
	h := fresh(t)
	n := re.Node{ID: "send", Version: 1, Action: &re.Action{
		Kind: re.SetProperty, Target: "current",
		Method: "speed", OnFailure: "notify",
	}}
	a := h.runAction(t, n, actionNode(re.Notify))
	h.selectErr = forbidden()
	h.denied = forbidden()
	h.e.Remote = &endpoint{}
	require.NoError(t, h.e.Deliver(t.Context(), a))
	require.True(t, h.s.transition.Blocked)
	require.Equal(t, "GRANT_REVOKED", h.s.transition.BlockReason)
	require.Equal(t, Canceled, h.s.transition.Observation.Status)
	require.Nil(t, h.s.transition.Execution.Cursor)
	h.s.receipt = &Result{Status: Succeeded, Revision: 3}
	require.NoError(t, h.e.Deliver(t.Context(), a))
	require.True(t, h.last.Restore)
	require.Equal(t, Succeeded, h.s.transition.Observation.Status)
	require.Nil(t, h.s.transition.Execution.Cursor)
}

func TestSceneAncestry(t *testing.T) {
	for _, depth := range []int{3, 4} {
		h := fresh(t)
		now := h.clk.Now()
		root := Dispatch{
			TenantID: h.b.TenantID, RuleID: id(), RootMID: id(), ActionID: id(), AccessKeyRef: id(), AppRevision: 2,
			ActorID: id(), Initiator: h.b.Grant, Kind: string(re.CallScene), Deadline: now.Add(time.Minute),
			Payload: []byte("private"),
		}
		leaf := root
		for j := 1; j < depth; j++ {
			next := Dispatch{
				TenantID: h.b.TenantID, RuleID: id(), InputMID: leaf.ActionID, RootMID: root.RootMID,
				ActionID: id(), Kind: string(re.CallScene), Deadline: now.Add(time.Hour),
			}
			require.NoError(t, inherit(&next, leaf))
			leaf = next
		}
		require.Equal(t, root.Deadline, leaf.Deadline)
		require.Equal(t, root.ActorID, leaf.ActorID)
		require.Equal(t, root.AccessKeyRef, leaf.AccessKeyRef)
		require.Equal(t, root.AppRevision, leaf.AppRevision)
		require.Equal(t, root.Initiator, leaf.Initiator)
		require.Len(t, leaf.Ancestors, depth-1)
		if depth == 4 {
			next := leaf
			next.InputMID = leaf.ActionID
			require.Error(t, inherit(&next, leaf))
		}
		leaf.Kind = string(re.InvokeService)
		a := h.pending(re.InvokeService)
		a.Dispatch = leaf
		remote := &endpoint{reply: Result{Status: Accepted, Revision: 1}}
		h.e.Remote = remote
		for i := range leaf.Ancestors {
			require.Empty(t, leaf.Ancestors[i].Payload)
			require.Empty(t, leaf.Ancestors[i].Ancestors)
			h.checkedAll = nil
			h.rejectRule = leaf.Ancestors[i].RuleID
			require.NoError(t, h.e.Deliver(t.Context(), a))
			require.Len(t, h.checkedAll, i+1)
			require.Zero(t, remote.issues)
			require.Equal(t, Canceled, h.s.transition.Observation.Status)
		}
		h.rejectRule = ""
		h.checkedAll = nil
		require.NoError(t, h.e.Deliver(t.Context(), a))
		require.Len(t, h.checkedAll, depth)
		require.Equal(t, 1, remote.issues)
	}
}

type expiringGrant struct {
	Catalog
	check func(Dispatch) (time.Time, error)
}

func (g expiringGrant) Authorize(_ context.Context, d Dispatch) (time.Time, error) { return g.check(d) }

func TestShortPermitDoesNotRevokeSubscription(t *testing.T) {
	for _, mode := range []string{"leaf", "parent", "missing", "denied"} {
		t.Run(mode, func(t *testing.T) {
			h := fresh(t)
			a := h.pending(re.Subscription)
			if mode == "parent" {
				up := a.Dispatch
				up.Kind = string(re.CallScene)
				up.ActionID = id()
				h.s.action.Dispatch.Ancestors = []Dispatch{up}
			}
			h.e.Catalog = expiringGrant{check: func(Dispatch) (time.Time, error) {
				switch mode {
				case "denied":
					return time.Time{}, forbidden()
				case "missing":
					return time.Time{}, nil
				default:
					until := h.clk.Now().Add(30 * time.Millisecond)
					h.clk.Advance(31 * time.Millisecond)
					return until, nil
				}
			}}
			_, err := h.e.AuthorizeRead(t.Context(), h.b.TenantID, a.View.ID)
			if mode == "denied" {
				require.True(t, errorx.IsCode(err, errorx.CodePermissionDenied))
				return
			}
			require.True(t, errorx.IsCode(err, errorx.CodeUnavailable))
		})
	}
}
