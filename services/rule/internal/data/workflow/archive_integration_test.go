//go:build integration

package workflow

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/mq/outbox"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type testArchive struct {
	state string
	sent  wf.Replay
}

func (a *testArchive) Check(_ context.Context, rows []wf.ArchiveRecord) ([]wf.CheckResult, error) {
	if len(rows) != 1 {
		return nil, corrupt()
	}
	return []wf.CheckResult{{ID: 1, Status: a.state}}, nil
}

func (a *testArchive) Ready(context.Context) (bool, error)             { return true, nil }
func (a *testArchive) Absent(context.Context, wf.Replay) (bool, error) { return true, nil }
func (a *testArchive) Send(_ context.Context, r *wf.Replay) error {
	r.ReplaySequence = 2
	a.sent = *r
	return nil
}

func archiveFlow(t *testing.T, x *rig) {
	x.compile(t, definition(re.Node{ID: "done", Version: 1, Stop: &re.Stop{}}))
	ctx := t.Context()
	v, err := x.engine.Run(ctx, x.request())
	require.NoError(t, err)
	ar := &testArchive{state: wf.Missing}
	x.engine.Archive = ar
	first := x.db.now()
	var item outbox.ArchiveItem
	require.NoError(t, x.db.transaction(ctx, x.tenant, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw(`UPDATE mq_outbox SET published_at=?,rule_stream_epoch=123,rule_stream_sequence=1
 WHERE tenant_id=? AND id IN
   (SELECT id FROM rule_archive_pending WHERE tenant_id=? AND execution_id=?)
   RETURNING id,tenant_id,published_at,subject,payload AS data`, first, x.tenant, x.tenant, v.ID).Scan(&item))
	}))
	x.clk.Advance(70 * time.Second)
	n, err := x.engine.TickArchive(ctx, x.tenant, true)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.NoError(t, x.db.transaction(ctx, x.tenant, func(inner context.Context, tx *gorm.DB) error {
		wrong := item
		wrong.Data = bytes.Repeat([]byte("x"), len(item.Data))
		require.Error(t, ArchiveGuard(inner, tx, wrong))
		return ArchiveGuard(inner, tx, item)
	}))
	x.clk.Advance(9*time.Minute - 10*time.Second)
	n, err = x.engine.TickArchive(ctx, x.tenant, false)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	ok, err := x.engine.TickReplay(ctx, x.tenant)
	require.NoError(t, err)
	require.False(t, ok)
	x.clk.Advance(time.Minute)
	n, err = x.engine.TickArchive(ctx, x.tenant, false)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	ok, err = x.engine.TickReplay(ctx, x.tenant)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(1), ar.sent.Number)
	require.Equal(t, item.Data, ar.sent.Data)
	require.Equal(t, item.ID.String(), ar.sent.ID)
	require.Error(t, x.db.Sent(ctx, ar.sent, x.db.now()))

	ar.state = wf.Match
	x.clk.Advance(time.Minute)
	n, err = x.engine.TickArchive(ctx, x.tenant, false)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, wf.Match, x.execution(t, v.ID).ArchiveStatus)
	require.NoError(t, x.db.transaction(ctx, x.tenant, func(inner context.Context, tx *gorm.DB) error {
		return ArchiveGuard(inner, tx, item)
	}))
	n, err = x.engine.TickArchive(ctx, x.tenant, false)
	require.NoError(t, err)
	require.Zero(t, n)
}

func archiveConflict(t *testing.T, x *rig) {
	ctx := t.Context()
	item := publishedRevision(t, x)
	var executionID string
	require.NoError(t, x.db.transaction(ctx, x.tenant, func(inner context.Context, tx *gorm.DB) error {
		if err := one(tx.Raw("SELECT execution_id FROM rule_archive_pending WHERE tenant_id=? AND id=?",
			x.tenant, item.ID).Scan(&executionID)); err != nil {
			return err
		}
		return ArchiveGuard(inner, tx, item)
	}))
	x.engine.Archive = &testArchive{state: wf.DigestConflict}
	x.clk.Advance(70 * time.Second)
	n, err := x.engine.TickArchive(ctx, x.tenant, true)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	ok, err := x.engine.TickReplay(ctx, x.tenant)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, wf.DigestConflict, x.execution(t, executionID).ArchiveStatus)
}
