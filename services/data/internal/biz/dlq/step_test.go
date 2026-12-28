package dlq

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

func TestTaskCreator(t *testing.T) {
	uc, f := setup(2)
	ctx := caller(t)
	_, err := uc.CreateTask(ctx, "unknown.durable", nil)
	require.ErrorIs(t, err, biz.ErrDLQMessageNotReplayable)
	_, err = uc.CreateTask(ctx, "iam.iam-audit", nil)
	require.ErrorIs(t, err, biz.ErrDLQMessageNotFound)
	f.statsErr = context.Canceled
	_, err = uc.CreateTask(ctx, testConsumer, nil)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	f.statsErr = nil
	start := time.Unix(2, 0)
	got, err := uc.CreateTask(ctx, testConsumer, &start)
	require.NoError(t, err)
	require.Equal(t, "user:op", got.CreatedBy)
	require.Equal(t, &start, got.Params.Start)
	require.Equal(t, int64(2), got.Params.Total)
	require.Equal(t, uint64(2), got.Params.LastSequence)
	require.Empty(t, got.Params.Creator.OrgIDs)
	require.Equal(t, "op", got.Params.Creator.ID)
	id := idgen.New()
	require.Equal(t, "dlqReplayTasks/"+id.String(), TaskName(id))
	for _, scope := range []principal.DataScope{
		principal.ScopeAll, principal.ScopeSelf, principal.ScopeOrg, principal.ScopeOrgAndBelow, principal.ScopeCustom,
	} {
		p := &principal.Principal{ID: "owner", TenantID: testTenant, Type: principal.TypeUser, DataScope: scope}
		scopeCtx := principal.WithPrincipal(ctx, p)
		want := "user:owner"
		if scope == principal.ScopeAll {
			want = ""
		}
		_, err := uc.GetTask(scopeCtx, id)
		require.NoError(t, err)
		require.Equal(t, want, f.owner)
		_, _, err = uc.ListTasks(scopeCtx, listing.Query{})
		require.NoError(t, err)
		require.Equal(t, want, f.owner)
		_, err = uc.CancelTask(scopeCtx, id)
		require.NoError(t, err)
		require.Equal(t, want, f.owner)
		require.Equal(t, "user:owner", f.by)
	}
}

func TestBatchRetryAndCancel(t *testing.T) {
	uc, f := setup(5)
	ctx := caller(t)
	start := time.Unix(2, 0)
	task, err := uc.CreateTask(ctx, testConsumer, &start)
	require.NoError(t, err)
	f.rows[2].ReplayCount = 7
	f.rows[2].Tenant = "origin"
	f.rows[6] = &Message{Metadata: Metadata{Sequence: 6, Consumer: testConsumer}}
	first, err := uc.Prepare(ctx, task)
	require.NoError(t, err)
	require.Equal(t, int64(1), first.Result.Skipped)
	require.Equal(t, 20, first.Progress)
	require.Len(t, first.Audits["origin"], 1)
	require.Equal(t, []Replay{{2, 8}}, first.Checkpoint.Planned)
	require.Empty(t, f.published)

	task.Checkpoint, task.Result = first.Checkpoint, first.Result
	delete(f.rows, 4)
	second, err := uc.Prepare(ctx, task)
	require.NoError(t, err)
	require.Equal(t, []Replay{{2, 8}}, f.published)
	require.Contains(t, f.rows, uint64(2))
	require.Equal(t, []uint64{2}, second.Checkpoint.Published)
	require.Equal(t, int64(1), second.Result.Replayed)
	require.Equal(t, int64(2), second.Result.Skipped)
	require.Equal(t, []Replay{{3, 1}, {5, 1}}, second.Checkpoint.Planned)
	require.Len(t, second.Audits[testTenant], 2)
	// 发布后未提交，重试同一步，次数、检查点与累计值相同。
	retry, err := uc.Prepare(ctx, task)
	require.NoError(t, err)
	require.Equal(t, second, retry)
	require.Equal(t, []Replay{{2, 8}, {2, 8}}, f.published)
	require.NoError(t, uc.Finalize(ctx, second.Checkpoint))
	require.NotContains(t, f.rows, uint64(2))
	require.Contains(t, f.rows, uint64(3))
	require.Contains(t, f.rows, uint64(5))

	task.Checkpoint, task.Result = second.Checkpoint, second.Result
	delete(f.rows, 3)
	third, err := uc.Prepare(ctx, task)
	require.NoError(t, err)
	require.Equal(t, 99, third.Progress)
	require.Equal(t, Result{Replayed: 2, Skipped: 3}, third.Result)
	require.Contains(t, f.rows, uint64(5))
	task.Checkpoint, task.Result = third.Checkpoint, third.Result
	done, err := uc.Prepare(ctx, task)
	require.NoError(t, err)
	require.True(t, done.Done)
	require.NotContains(t, f.rows, uint64(5))
	require.Contains(t, f.rows, uint64(6))
}

func TestBatchRejectedAndRecovery(t *testing.T) {
	uc, f := setup(24)
	ctx := caller(t)
	task, err := uc.CreateTask(ctx, testConsumer, nil)
	require.NoError(t, err)
	uc.stepSize = 100
	for _, m := range f.rows {
		m.Subject = "dom.iam.app.changed"
	}
	delete(f.rows, 24)
	p, err := uc.Prepare(ctx, task)
	require.NoError(t, err)
	require.Len(t, p.Result.RejectedMessages, 20)
	require.Equal(t, "dlqMessages/20", p.Result.RejectedMessages[19])
	require.Equal(t, int64(23), p.Result.Rejected)
	require.Equal(t, int64(1), p.Result.Skipped)
	require.Len(t, f.rows, 23)
	require.Len(t, f.audits, 23)
	require.Equal(t, &task.Params.Creator, f.audits[0].Creator)
	require.Equal(t, biz.ErrDLQMessageNotReplayable.Reason(), f.audits[0].ErrorReason)
	f.auditFailure = 24
	_, err = uc.Prepare(ctx, task)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Empty(t, p.Audits)
}

func TestBatchUnavailable(t *testing.T) {
	uc, f := setup(2)
	ctx := caller(t)
	task, err := uc.CreateTask(ctx, testConsumer, nil)
	require.NoError(t, err)
	f.nextErr = context.Canceled
	_, err = uc.Prepare(ctx, task)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	f.nextErr = nil
	p, err := uc.Prepare(ctx, task)
	require.NoError(t, err)
	task.Checkpoint = p.Checkpoint
	f.getErr = context.Canceled
	_, err = uc.Prepare(ctx, task)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	f.getErr = nil
	f.publishErr = context.DeadlineExceeded
	_, err = uc.Prepare(ctx, task)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Len(t, f.audits, 1)
	require.Equal(t, "replay_failed", f.audits[0].Action)
	require.Equal(t, &task.Params.Creator, f.audits[0].Creator)
	f.publishErr = nil
	f.rows[1].ReplayCount = 4
	p, err = uc.Prepare(ctx, task)
	require.NoError(t, err)
	require.Equal(t, int64(1), p.Result.Rejected)
	task.Checkpoint = p.Checkpoint
	f.deleteErr = context.Canceled
	_, err = uc.Prepare(ctx, task)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Len(t, f.rows, 2)
}

func TestBatchVerificationFailure(t *testing.T) {
	uc, f := setup(1)
	ctx := caller(t)
	task, err := uc.CreateTask(ctx, testConsumer, nil)
	require.NoError(t, err)
	f.rows[1].VerificationErr = biz.ErrUnavailable
	_, err = uc.Prepare(ctx, task)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Empty(t, f.published)
	require.Empty(t, f.audits)
	f.rows[1].VerificationErr = nil
	p, err := uc.Prepare(ctx, task)
	require.NoError(t, err)
	task.Checkpoint = p.Checkpoint
	f.rows[1].VerificationErr = biz.ErrUnavailable
	_, err = uc.Prepare(ctx, task)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Empty(t, f.published)
	require.Len(t, f.audits, 1)
	require.Equal(t, "replay_failed", f.audits[0].Action)
	require.Equal(t, biz.ErrUnavailable.Reason(), f.audits[0].ErrorReason)
	require.Equal(t, []Replay{{Sequence: 1, N: 1}}, task.Checkpoint.Planned)
	f.rows[1].VerificationErr = nil
	p, err = uc.Prepare(ctx, task)
	require.NoError(t, err)
	require.Equal(t, int64(1), p.Result.Replayed)
	require.Empty(t, p.Result.RejectedMessages)
}
