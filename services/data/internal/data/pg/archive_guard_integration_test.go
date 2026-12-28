//go:build integration

package pg_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func testArchiveGuard(t *testing.T, d *testutil.DB) {
	_, api, _ := newControl(t, d, idgen.New())
	admin := *api
	admin.DB = d.Migrator
	ctx := t.Context()
	first, err := api.ArchiveStatus(ctx)
	require.NoError(t, err)
	require.True(t, first.TimelineOK)
	require.False(t, first.Recovering)
	require.EqualValues(t, 1, first.Revision)
	req := pg.ArchiveChange{Begin: true, RequestID: uuid.New(), ExpectedRevision: 1}
	_, err = api.ChangeArchive(ctx, req)
	require.Error(t, err)
	for _, db := range []*db.DB{d.Writer, d.Platform} {
		require.Error(t, db.Conn(ctx).Exec("SELECT revision FROM data_archive_guard").Error)
	}
	// 模拟主库切换，API 必须立即冻结，即使数据表仍可正常查询。
	require.NoError(t, d.Migrator.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(ctx context.Context) error {
		return d.Migrator.Conn(ctx).Exec("UPDATE data_archive_guard SET db_timeline='FFFFFFFF' WHERE tenant_id=?", audit.PlatformTenantID).Error
	}))
	frozen, err := api.ArchiveProof(ctx)
	require.NoError(t, err)
	require.True(t, frozen.Recovering)
	start, err := admin.ChangeArchive(ctx, req)
	require.NoError(t, err)
	require.True(t, start.Recovering)
	require.True(t, start.TimelineOK)
	require.Equal(t, first.Revision+1, start.Revision)
	repeat, err := admin.ChangeArchive(ctx, req)
	require.NoError(t, err)
	require.Equal(t, start, repeat)
	req.RequestID = uuid.New()
	_, err = admin.ChangeArchive(ctx, req)
	require.Error(t, err)
	frozen, err = api.ArchiveProof(ctx)
	require.NoError(t, err)
	require.True(t, frozen.Recovering)
	finish := pg.ArchiveChange{RequestID: uuid.New(), ExpectedRevision: start.Revision, TrustedFrom: first.TrustedFrom.Add(-time.Millisecond)}
	_, err = admin.ChangeArchive(ctx, finish)
	require.Error(t, err)
	finish.TrustedFrom = admin.Clock.Now().UTC().Truncate(time.Millisecond)
	done, err := admin.ChangeArchive(ctx, finish)
	require.NoError(t, err)
	require.False(t, done.Recovering)
	require.Equal(t, first.Revision+2, done.Revision)
	current, err := api.ArchiveProof(ctx)
	require.NoError(t, err)
	require.False(t, current.Recovering)
	require.Equal(t, done.Revision, current.Revision)
	require.Equal(t, finish.TrustedFrom, current.TrustedFrom)
	_, err = admin.ChangeArchive(ctx, pg.ArchiveChange{})
	require.Error(t, err)
	require.NoError(t, d.App.InTx(db.WithTenant(ctx, idgen.NewString()), func(ctx context.Context) error {
		var n int64
		err := d.App.Conn(ctx).Table("data_archive_guard").Count(&n).Error
		require.Zero(t, n)
		return err
	}))
}
