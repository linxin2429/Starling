//go:build integration

package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func testArchiveScrubTerminalMaterials(t *testing.T, s *Store, clk *clock.Fake) {
	t.Helper()
	ctx := t.Context()

	x := newRig(t, s, clk)
	x.compile(t, definition(notify("notice")))
	v, err := x.engine.Run(ctx, x.request())
	require.NoError(t, err)
	clk.Advance(time.Second)
	a := x.claim(t, "RECEIPT")
	require.NotEmpty(t, a.Wire)
	require.NoError(t, x.engine.Receive(ctx, feedback(x, a, 1, wf.Succeeded)))
	require.NoError(t, x.engine.Deliver(ctx, a))
	require.Equal(t, wf.Succeeded, x.execution(t, v.ID).Status)
	require.NoError(t, s.transaction(ctx, x.tenant, func(_ context.Context, tx *gorm.DB) error {
		if err := one(tx.Exec(`UPDATE rule_action SET reconcile_until=? WHERE tenant_id=? AND id=?`,
			s.now().Add(72*time.Hour), x.tenant, a.View.ID)); err != nil {
			return err
		}
		if err := one(tx.Exec(`UPDATE rule_execution SET cursor_cipher=decode('0000','hex'),key_version=1,
            deadline_at=? WHERE tenant_id=? AND id=?`, s.now(), x.tenant, v.ID)); err != nil {
			return err
		}
		return one(tx.Exec(`UPDATE rule_input SET frame_cipher=decode('0000','hex'),key_version=1
            WHERE tenant_id=? AND input_mid=?`, x.tenant, v.InputMID))
	}))
	clk.Advance(71 * time.Hour)
	require.NoError(t, s.CleanArchive(ctx, x.tenant))
	checkScrub(t, x, a, false)
	clk.Advance(time.Hour)
	keys, err := s.Pending(ctx, x.tenant)
	require.NoError(t, err)
	require.Contains(t, keys, "CLEAN_ARCHIVE")
	require.NoError(t, s.CleanArchive(ctx, x.tenant))
	checkScrub(t, x, a, true)
	keys, err = s.Pending(ctx, x.tenant)
	require.NoError(t, err)
	require.NotContains(t, keys, "CLEAN_ARCHIVE")
	require.NoError(t, s.CleanArchive(ctx, x.tenant))
	require.NoError(t, x.engine.Receive(ctx, feedback(x, a, 2, wf.Succeeded)))
	require.NoError(t, x.engine.Deliver(ctx, x.claim(t, "RECEIPT")))
	require.Equal(t, wf.Succeeded, x.execution(t, v.ID).Status)
}

func checkScrub(t *testing.T, x *rig, a wf.Action, want bool) {
	t.Helper()
	ctx := t.Context()
	saved, err := x.db.Action(ctx, x.tenant, a.View.ID)
	require.NoError(t, err)
	require.Equal(t, a.NotificationID, saved.NotificationID)
	require.Equal(t, want, len(saved.Wire) == 0)
	require.Equal(t, a.View.ID, saved.View.ID)
	require.Equal(t, a.Dispatch.DestinationID, saved.Dispatch.DestinationID)
	require.Equal(t, a.Intent.Kind, saved.Intent.Kind)
	require.Equal(t, wf.Succeeded, saved.View.Status)
	var row struct{ Scrubbed, NoCursor, NoFrame bool }
	require.NoError(t, x.db.transaction(ctx, x.tenant, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw(`SELECT (a.material_cleared_at IS NOT NULL AND a.original_material_digest IS NOT NULL)
            AS scrubbed, e.cursor_cipher IS NULL AS no_cursor, i.frame_cipher IS NULL AS no_frame
            FROM rule_action a JOIN rule_execution e ON e.tenant_id=a.tenant_id AND e.id=a.execution_id
            JOIN rule_input i ON i.tenant_id=e.tenant_id AND i.id=e.input_id WHERE a.tenant_id=? AND a.id=?`,
			x.tenant, a.View.ID).Scan(&row))
	}))
	require.Equal(t, want, row.Scrubbed)
	require.Equal(t, want, row.NoCursor)
	require.Equal(t, want, row.NoFrame)
}
