//go:build integration

package journal

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/testutil"
)

const name = "test-reader"

func open(t *testing.T) *Journal {
	t.Helper()
	server, err := testutil.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, server.Terminate()) })
	base := server.NewDatabase(t)
	connect := func(dsn string) *db.DB {
		cfg := db.DefaultConfig("journal")
		cfg.DSN, cfg.Password = dsn, base.Password
		conn, err := db.Open(t.Context(), cfg)
		require.NoError(t, err)
		t.Cleanup(conn.Close)
		return conn
	}
	owner := connect(base.MigratorDSN)
	for range 2 {
		require.NoError(t, owner.Gorm().Exec(ReaderUp).Error, "可重复执行")
		require.NoError(t, owner.Gorm().Exec(OpenUp).Error, "可重复执行")
	}
	j := &Journal{DB: connect(base.AppDSN), Epoch: idgen.New()}
	require.NoError(t, j.tx(t.Context(), func(tx *gorm.DB) error {
		return Register(tx, j.Epoch, name, 0, time.Unix(100, 0), 0)
	}))
	return j
}

func TestIntegrationJournal(t *testing.T) {
	j := open(t)
	ctx := t.Context()
	key := func(frame uint64) telemetry.Record { return telemetry.Record{Reader: name, Frame: frame} }
	settled := func() uint64 {
		n, err := j.Settled(ctx, name, 0)
		require.NoError(t, err)
		return n
	}
	a, b := idgen.New(), idgen.New()

	_, err := j.Claim(ctx, name, 1, a)
	require.ErrorIs(t, err, telemetry.ErrUnregistered, "缺少位置记录时不能默认起点")
	live, err := j.Beat(ctx, name, a)
	require.NoError(t, err)
	require.Equal(t, 1, live)
	live, err = j.Beat(ctx, name, b)
	require.NoError(t, err)
	require.Equal(t, 2, live)

	first, err := j.Claim(ctx, name, 0, a)
	require.NoError(t, err)
	require.True(t, time.Unix(100, 0).Equal(first.StreamSince))
	none, err := j.Claim(ctx, name, 0, b)
	require.NoError(t, err)
	require.Nil(t, none, "租约有效时不能抢占")

	tenant := idgen.New()
	record := func(frame uint64) telemetry.Open {
		return telemetry.Open{Frame: frame, RetrySeq: 7, Tenants: []uuid.UUID{tenant}}
	}
	require.NoError(t, j.Commit(ctx, first, 3, nil))
	require.EqualValues(t, 3, settled())
	position, err := j.Position(ctx, name, 0)
	require.NoError(t, err)
	require.EqualValues(t, 3, position)
	_, err = j.Position(ctx, name, 1)
	require.ErrorIs(t, err, telemetry.ErrUnregistered)
	require.Error(t, j.Commit(ctx, first, 4, []telemetry.Open{record(5)}), "未决不能超出位置")
	require.EqualValues(t, 3, settled(), "登记失败时位置一起回滚")
	require.NoError(t, j.Commit(ctx, first, 6, []telemetry.Open{record(5)}))
	require.EqualValues(t, 4, settled(), "未决之前的部分才算完成")

	unresolved, err := j.Unresolved(ctx, name, 0)
	require.NoError(t, err)
	require.Equal(t, 1, unresolved)
	unresolved, err = j.Unresolved(ctx, name, 1)
	require.NoError(t, err)
	require.Zero(t, unresolved)
	strays, err := j.Strays(ctx, name, 0, 10)
	require.NoError(t, err)
	require.Len(t, strays, 1)
	require.Equal(t, record(5), strays[0].Open)
	count, oldest, err := j.Opened(ctx, name)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	require.False(t, oldest.IsZero())

	// 租约到期后接管。旧持有者不能再推进或退回位置。
	require.NoError(t, j.tx(ctx, func(tx *gorm.DB) error {
		return tx.Exec("UPDATE telemetry_reader SET renewed_at=clock_timestamp()-interval '11 seconds'").Error
	}))
	second, err := j.Claim(ctx, name, 0, b)
	require.NoError(t, err)
	require.EqualValues(t, 6, second.Position)
	require.Greater(t, second.Revision, first.Revision)
	require.ErrorIs(t, j.Commit(ctx, first, 8, nil), telemetry.ErrFenced)
	require.ErrorIs(t, j.Commit(ctx, second, 5, nil), telemetry.ErrFenced, "位置不能倒退")
	require.NoError(t, j.Release(ctx, first))
	require.NoError(t, j.Commit(ctx, second, 8, nil), "旧持有者的释放不影响接管者")

	attempt, err := j.Begin(ctx, key(5))
	require.NoError(t, err)
	require.Equal(t, telemetry.Attempt{Count: 1}, attempt)
	require.NoError(t, j.Refund(ctx, key(5)))
	attempt, err = j.Begin(ctx, key(5))
	require.NoError(t, err)
	require.Equal(t, 1, attempt.Count)
	require.NoError(t, j.Close(ctx, key(5)))
	require.EqualValues(t, 8, settled())

	// 重试早于登记：先开始的不算未决，登记后才算，完成后再登记不会重新打开。
	_, err = j.Begin(ctx, key(9))
	require.NoError(t, err)
	require.NoError(t, j.Commit(ctx, second, 9, []telemetry.Open{record(9)}))
	require.EqualValues(t, 8, settled())
	require.NoError(t, j.Close(ctx, key(9)))
	_, err = j.Begin(ctx, key(10))
	require.NoError(t, err)
	require.NoError(t, j.Close(ctx, key(10)))
	require.NoError(t, j.Commit(ctx, second, 10, []telemetry.Open{record(10)}))
	require.EqualValues(t, 10, settled())
	attempt, err = j.Begin(ctx, key(10))
	require.NoError(t, err)
	require.True(t, attempt.Closed)

	require.NoError(t, j.Release(ctx, second))
	third, err := j.Claim(ctx, name, 0, a)
	require.NoError(t, err)
	require.EqualValues(t, 10, third.Position)
	require.NoError(t, j.Sweep(ctx, name, 0))
	require.NoError(t, j.tx(ctx, func(tx *gorm.DB) error {
		return tx.Exec("UPDATE telemetry_member SET seen_at=clock_timestamp()-interval '2 hours' WHERE id=?", b).Error
	}))
	require.NoError(t, j.Forget(ctx, name))
	var members []uuid.UUID
	require.NoError(t, j.tx(ctx, func(tx *gorm.DB) error {
		return tx.Raw("SELECT id FROM telemetry_member").Scan(&members).Error
	}))
	require.Equal(t, []uuid.UUID{a}, members, "只清理长期离线的副本")
	count, _, err = j.Opened(ctx, name)
	require.NoError(t, err)
	require.Zero(t, count)

	err = j.tx(ctx, func(tx *gorm.DB) error { return Register(tx, j.Epoch, name, 0, time.Unix(200, 0), 0) })
	require.ErrorIs(t, err, telemetry.ErrLost, "同名重建的日志不能沿用旧位置")
}
