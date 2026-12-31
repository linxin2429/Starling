package dlq

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

const (
	testConsumer Consumer = "device.device-status"
	testTenant   string   = "platform"
)

type fixture struct {
	rows                                             map[uint64]*Message
	calls                                            []string
	published                                        []Replay
	audits                                           []Audit
	auditFailure                                     int
	counts                                           map[string]int
	duplicate                                        bool
	statsErr, getErr, nextErr, publishErr, deleteErr error
	owner, by                                        string
	params                                           Params
}

func setup(n int) (*Usecase, *fixture) {
	f := &fixture{rows: map[uint64]*Message{}, counts: map[string]int{}}
	for i := 1; i <= n; i++ {
		seq := uint64(i)
		f.rows[seq] = &Message{Metadata: Metadata{
			Sequence: seq, Consumer: testConsumer, MID: idgen.New().String(), Subject: "iot.evt.3.status.t.p",
			CreateTime: time.Unix(int64(i), 0), Replayable: true,
		}}
	}
	return New(testTenant, f, f, f, f, 2), f
}

func caller(t *testing.T) context.Context {
	t.Helper()
	return principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, ID: "op", TenantID: testTenant, DataScope: principal.ScopeAll, OrgIDs: []string{"org"},
	})
}

func (f *fixture) Stats(context.Context, Consumer) (Stats, error) {
	stats := Stats{Counts: map[Consumer]int64{}}
	for seq, v := range f.rows {
		stats.Counts[v.Consumer]++
		stats.LastSequence = max(seq, stats.LastSequence)
	}
	return stats, f.statsErr
}

func (f *fixture) Next(_ context.Context, c Consumer, from uint64) (*Message, error) {
	if f.nextErr != nil {
		return nil, f.nextErr
	}
	for _, seq := range slices.Sorted(maps.Keys(f.rows)) {
		if m := f.rows[seq]; seq >= from && (m.Consumer == c || c == "") {
			return m, nil
		}
	}
	return nil, biz.ErrDLQMessageNotFound
}

func (f *fixture) Get(_ context.Context, seq uint64) (*Message, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	m, ok := f.rows[seq]
	if !ok {
		return nil, biz.ErrDLQMessageNotFound
	}
	return m, nil
}

func (f *fixture) Publish(_ context.Context, m *Message, n int32) (bool, error) {
	f.calls = append(f.calls, "publish")
	f.published = append(f.published, Replay{m.Sequence, n})
	return f.duplicate, f.publishErr
}

func (f *fixture) Delete(_ context.Context, seq uint64) error {
	f.calls = append(f.calls, "delete")
	if f.deleteErr != nil {
		return f.deleteErr
	}
	if _, ok := f.rows[seq]; !ok {
		return biz.ErrDLQMessageNotFound
	}
	delete(f.rows, seq)
	return nil
}

func (f *fixture) Record(ctx context.Context, a Audit) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.audits = append(f.audits, a)
	f.calls = append(f.calls, a.Action)
	if len(f.audits) == f.auditFailure {
		return errors.New("pg")
	}
	return nil
}

func (f *fixture) Operation(_ context.Context, op, result string) { f.counts[op+"/"+result]++ }
func (f *fixture) Published(_ context.Context, consumer string) {
	f.calls = append(f.calls, consumer)
	f.counts[consumer]++
}

func (f *fixture) Create(_ context.Context, params Params, by string) (*Task, error) {
	f.params, f.by = params, by
	return &Task{Params: params, CreatedBy: by}, nil
}

func (f *fixture) GetTask(_ context.Context, id uuid.UUID, owner string) (*Task, error) {
	f.owner = owner
	return &Task{ID: id}, nil
}

func (f *fixture) List(_ context.Context, _ listing.Query, owner string) ([]*Task, int64, error) {
	f.owner = owner
	return nil, 0, nil
}

func (f *fixture) Cancel(_ context.Context, id uuid.UUID, owner, by string) (*Task, error) {
	f.owner, f.by = owner, by
	return &Task{ID: id}, nil
}

func TestPlatformOnly(t *testing.T) {
	uc, _ := setup(0)
	for _, p := range []*principal.Principal{
		nil,
		{Type: principal.TypeApp, TenantID: testTenant, ID: "app"},
		{Type: principal.TypeUser, TenantID: "ordinary", ID: "user"},
		{Type: principal.TypeUser, TenantID: testTenant, HomeTenantID: "origin", ID: "admin", PlatformAdmin: true},
		{Type: principal.TypeService, TenantID: testTenant, ID: "data"},
		{Type: principal.TypeUser, TenantID: testTenant},
	} {
		ctx := principal.WithPrincipal(t.Context(), p)
		_, err := uc.Consumers(ctx)
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
		_, _, err = uc.Messages(ctx, "", 0, 1)
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
		_, err = uc.View(ctx, 1)
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
		_, _, err = uc.Replay(ctx, 1)
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
		require.ErrorIs(t, uc.Discard(ctx, 1, "测试"), biz.ErrPermissionDenied)
		_, err = uc.CreateTask(ctx, testConsumer, nil)
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
		_, err = uc.GetTask(ctx, uuid.Nil)
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
		_, _, err = uc.ListTasks(ctx, listing.Query{})
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
		_, err = uc.CancelTask(ctx, uuid.Nil)
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
	}
}

func TestListViewAndDiscard(t *testing.T) {
	uc, f := setup(5)
	ctx := caller(t)
	f.rows[3].Consumer = "apigw.apigw-dom-token"
	delete(f.rows, 2)
	stats, err := uc.Consumers(ctx)
	require.NoError(t, err)
	require.Equal(t, []Summary{{"apigw.apigw-dom-token", 1}, {testConsumer, 3}}, stats)
	rows, more, err := uc.Messages(ctx, testConsumer, 0, 2)
	require.NoError(t, err)
	require.True(t, more)
	require.Equal(t, []Metadata{f.rows[1].Metadata, f.rows[4].Metadata}, rows)
	_, _, err = uc.Messages(ctx, testConsumer, 0, -1)
	require.ErrorIs(t, err, errorx.InvalidField("page_size", ""))
	rows, more, err = uc.Messages(ctx, testConsumer, 4, 2)
	require.NoError(t, err)
	require.False(t, more)
	require.Len(t, rows, 1)
	m, err := uc.View(ctx, 5)
	require.NoError(t, err)
	require.Same(t, f.rows[5], m)
	require.Error(t, uc.Discard(ctx, 5, "  "))
	require.NoError(t, uc.Discard(ctx, 5, "排除已确认重复消息"))
	require.Equal(t, []string{"viewed", "discard_requested", "delete"}, f.calls)
	require.Equal(t, "排除已确认重复消息", f.audits[1].DiscardReason)
	_, err = uc.View(ctx, 5)
	require.ErrorIs(t, err, biz.ErrDLQMessageNotFound)
	require.Equal(t, "dlqMessages/5", errorx.From(err).Metadata()["dlq_message"])
	f.statsErr, f.getErr, f.nextErr = context.Canceled, context.Canceled, context.Canceled
	_, err = uc.Consumers(ctx)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, _, err = uc.Messages(ctx, "", 0, 1)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.ErrorIs(t, uc.Discard(ctx, 1, "测试"), biz.ErrUnavailable)
}

func TestSingleReplay(t *testing.T) {
	for _, dup := range []bool{false, true} {
		uc, f := setup(1)
		f.duplicate = dup
		f.rows[1].ReplayCount = 4
		if dup {
			f.deleteErr = context.DeadlineExceeded
		}
		n, duplicate, err := uc.Replay(caller(t), 1)
		require.NoError(t, err)
		require.Equal(t, dup, duplicate)
		require.Equal(t, int32(5), n)
		require.Equal(t, n, f.audits[0].ReplayCount)
		require.Equal(t, []string{
			"replay_requested", "data-writer-tdengine", "device-status", "command-status", "rule-eval", "publish", "delete",
		}, f.calls)
		if dup {
			require.Equal(t, 1, f.counts["replay/duplicate"])
			require.Equal(t, 1, f.counts["delete/failed"])
			require.Len(t, f.rows, 1)
		} else {
			require.Equal(t, 1, f.counts["replay/succeeded"])
			require.Empty(t, f.rows)
		}
	}
}

// 只写回原消费者的重放不计入同一 subject 上的其他消费者。
func TestDirectReplayCountsOwner(t *testing.T) {
	uc, f := setup(1)
	f.rows[1].Direct = true
	f.rows[1].Consumer = "data.data-writer-tdengine"
	_, _, err := uc.Replay(caller(t), 1)
	require.NoError(t, err)
	require.Equal(t, []string{"replay_requested", "data-writer-tdengine", "publish", "delete"}, f.calls)
}

func TestRequiredAudit(t *testing.T) {
	ctx := caller(t)
	for _, action := range []string{"view", "discard", "replay"} {
		uc, f := setup(1)
		f.auditFailure = 1
		var err error
		switch action {
		case "view":
			_, err = uc.View(ctx, 1)
		case "discard":
			err = uc.Discard(ctx, 1, "不可恢复")
		case "replay":
			_, _, err = uc.Replay(ctx, 1)
		}
		require.ErrorIs(t, err, biz.ErrUnavailable)
		require.Len(t, f.calls, 1)
		require.Len(t, f.rows, 1)
		require.Equal(t, 1, f.counts[action+"/failed"])
	}
	uc, f := setup(1)
	f.rows[1].Subject = "audit.iam.user.created"
	_, _, err := uc.Replay(ctx, 1)
	require.ErrorIs(t, err, biz.ErrDLQMessageNotReplayable)
	require.Equal(t, []string{"replay_failed"}, f.calls)
	require.Equal(t, biz.ErrDLQMessageNotReplayable.Reason(), f.audits[0].ErrorReason)
}

func TestFailureAudit(t *testing.T) {
	for _, tt := range []struct {
		action, reason string
		cause, want    error
	}{
		{"replay", "TIMEOUT", context.DeadlineExceeded, biz.ErrUnavailable},
		{"replay", "TIMEOUT", biz.ErrTimeout, biz.ErrUnavailable},
		{"replay", "UNAVAILABLE", errors.New("stream full"), biz.ErrUnavailable},
		{"discard", "UNAVAILABLE", errors.New("nats"), biz.ErrUnavailable},
		{"discard", "DLQ_MESSAGE_NOT_FOUND", biz.ErrDLQMessageNotFound, biz.ErrDLQMessageNotFound},
	} {
		uc, f := setup(1)
		var err error
		if tt.action == "discard" {
			f.deleteErr = tt.cause
			err = uc.Discard(caller(t), 1, "测试")
		} else {
			f.publishErr = tt.cause
			_, _, err = uc.Replay(caller(t), 1)
		}
		require.ErrorIs(t, err, tt.want)
		require.Len(t, f.audits, 2)
		require.Equal(t, tt.action+"_failed", f.audits[1].Action)
		require.Equal(t, tt.reason, f.audits[1].ErrorReason)
		require.Len(t, f.rows, 1)
	}
	uc, f := setup(1)
	f.publishErr, f.auditFailure = context.Canceled, 2
	_, _, err := uc.Replay(caller(t), 1)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.ErrorIs(t, err, context.Canceled)
}
