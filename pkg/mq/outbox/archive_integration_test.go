//go:build integration

package outbox

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func TestIntegrationRuleArchive(t *testing.T) {
	ctx := t.Context()
	e := newITEnv(t, mqtest.StartPostgres(t), mqtest.StartNATS(t))
	for range 2 {
		_, err := e.pool.Exec(ctx, RuleArchiveSchemaUp)
		require.NoError(t, err)
	}
	_, err := e.pool.Exec(ctx, `ALTER TABLE mq_outbox ADD COLUMN rule_stream_epoch bigint,
        ADD COLUMN rule_stream_sequence bigint; CREATE TABLE witnesses (id uuid PRIMARY KEY)`)
	require.NoError(t, err)
	js := e.conn.JetStream()
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.RuleExecStream(mq.StreamOptions{})))
	w := NewWriter(WriterOptions{Service: "rule", Clock: clock.NewFake(now)})
	other := idgen.New()
	for _, tid := range []uuid.UUID{tenant, other, tenant} {
		err := w.Add(ctx, e.gdb, mq.Event{
			ID: idgen.New(), Tenant: tid, Type: mq.CETypeRuleExecutionRecorded,
			Subject: mq.RuleExecSubject(tid), Data: []byte("immutable"),
		})
		require.NoError(t, err)
	}
	require.NoError(t, w.Add(ctx, e.gdb, deletedEvent()))
	require.NoError(t, w.AddAt(ctx, e.gdb, deletedEvent(), clock.Real().Now().Add(time.Hour)))
	rejected := errors.New("未完成核销凭证")
	guard := func(ctx context.Context, tx *gorm.DB, item ArchiveItem) error {
		var scope string
		if err := tx.Raw("SELECT current_setting('app.tenant_id')").Row().Scan(&scope); err != nil {
			return err
		}
		id, ok := db.TenantFrom(ctx)
		if !ok || id != scope || id != item.TenantID.String() || string(item.Data) != "immutable" {
			return errors.New("归档清理越界")
		}
		if err := tx.Exec("INSERT INTO witnesses (id) VALUES (?)", item.ID).Error; err != nil {
			return err
		}
		if id == other.String() {
			return rejected
		}
		return nil
	}
	assertArchiveEpochRequired(t, e)
	r := archiveRelay(t, e, guard)
	s := pgStore{db: e.gdb, class: executionRecords, guard: guard}
	regular, err := r.store.stats(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(2), regular.pending)
	archive, err := s.stats(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(3), archive.pending)
	require.Equal(t, stepPartial, r.step(ctx))
	require.Equal(t, 4, unpublished(t, e))
	require.Equal(t, uint64(1), domainCount(t, e))
	cancel, wait := runRelay(t, r)
	require.Eventually(t, func() bool { return unpublished(t, e) == 1 }, 10*time.Second, 10*time.Millisecond)
	cancel()
	require.NoError(t, wait())
	stream, err := js.Stream(ctx, mq.StreamRuleExec)
	require.NoError(t, err)
	require.Equal(t, uint64(3), stream.CachedInfo().State.Msgs)
	var positions int
	err = e.pool.QueryRow(ctx, `SELECT count(DISTINCT rule_stream_sequence) FROM mq_outbox
        WHERE rule_stream_epoch=$1 AND rule_stream_sequence BETWEEN 1 AND 3 AND published_at IS NOT NULL`,
		stream.CachedInfo().Created.UnixNano()).Scan(&positions)
	require.NoError(t, err)
	require.Equal(t, 3, positions)
	verifyArchivePurge(t, e, r, s, rejected)
	verifyArchiveFairness(t, e, s, other, rejected)
	_, err = e.pool.Exec(ctx, RuleArchiveSchemaDown)
	require.NoError(t, err)
}

func archiveRelay(t *testing.T, e *itEnv, guard ArchiveGuard) *Relay {
	t.Helper()
	cfg := RelayConfig{PollInterval: 10 * time.Millisecond, MaxIdleInterval: 50 * time.Millisecond}
	r, err := NewRelay(e.gdb, mq.NewPublisher(e.conn, mq.PublisherOptions{Service: "rule"}), &fakeElector{}, "rule",
		cfg, WithLogger(quiet()), WithRuleArchivePositions(cfg, guard, func(ctx context.Context) (int64, error) {
			stream, err := e.conn.JetStream().Stream(ctx, mq.StreamRuleExec)
			if err != nil {
				return 0, err
			}
			return stream.CachedInfo().Created.UnixNano(), nil
		}))
	require.NoError(t, err)
	return r
}

func verifyArchivePurge(t *testing.T, e *itEnv, r *Relay, s pgStore, rejected error) {
	t.Helper()
	ctx := t.Context()
	before := clock.Real().Now().Add(time.Minute)
	n, err := r.store.purgeOutbox(ctx, before, 10)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
	n, err = s.purgeOutbox(ctx, before, 10)
	require.ErrorIs(t, err, rejected)
	require.Equal(t, int64(2), n)
	var count int
	require.NoError(t, e.pool.QueryRow(ctx, "SELECT count(*) FROM witnesses").Scan(&count))
	require.Equal(t, 2, count, "失败租户的核销写入随删除一起回滚")
	require.NoError(t, e.pool.QueryRow(ctx, "SELECT count(*) FROM mq_outbox WHERE published_at IS NOT NULL").Scan(&count))
	require.Equal(t, 1, count)
	s.guard = func(_ context.Context, _ *gorm.DB, _ ArchiveItem) error { return nil }
	n, err = s.purgeOutbox(ctx, before, 10)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
	n, err = s.purgeOutbox(ctx, before, 10)
	require.NoError(t, err)
	require.Zero(t, n)
	require.Equal(t, 1, unpublished(t, e))
}

func verifyArchiveFairness(t *testing.T, e *itEnv, s pgStore, blocked uuid.UUID, rejected error) {
	t.Helper()
	ctx := t.Context()
	s.cursor = &archiveCursor{}
	w := NewWriter(WriterOptions{Service: "rule", Clock: clock.NewFake(now)})
	for i, tid := range []uuid.UUID{blocked, tenant} {
		id := idgen.New()
		require.NoError(t, w.Add(ctx, e.gdb, mq.Event{
			ID: id, Tenant: tid, Type: mq.CETypeRuleExecutionRecorded,
			Subject: mq.RuleExecSubject(tid), Data: []byte("immutable"),
		}))
		_, err := e.pool.Exec(ctx, "UPDATE mq_outbox SET published_at=$1 WHERE id=$2",
			now.Add(time.Duration(i-2)*time.Second), id)
		require.NoError(t, err)
	}
	n, err := s.purgeOutbox(ctx, now, 1)
	require.ErrorIs(t, err, rejected)
	require.Zero(t, n)
	n, err = s.purgeOutbox(ctx, now.Add(time.Minute), 1)
	require.NoError(t, err)
	require.Equal(t, int64(1), n, "失败租户占满一整页仍能推进到后续租户")
	require.Equal(t, now, s.cursor.before)
	n, err = s.purgeOutbox(ctx, now.Add(2*time.Minute), 1)
	require.NoError(t, err)
	require.Zero(t, n)
	require.Zero(t, *s.cursor)
	_, err = s.purgeOutbox(ctx, now.Add(3*time.Minute), 1)
	require.ErrorIs(t, err, rejected, "回绕后重新核验失败记录")
}

func assertArchiveEpochRequired(t *testing.T, e *itEnv) {
	t.Helper()
	for _, probe := range []ArchiveEpoch{
		func(context.Context) (int64, error) { return 0, errors.New("流不可用") },
		func(context.Context) (int64, error) { return 0, nil },
	} {
		s := pgStore{db: e.gdb, class: executionRecords, epoch: probe}
		sent := false
		n, err := s.claim(t.Context(), 1, clock.Real().Now, func([]record) []outcome { sent = true; return nil })
		require.Error(t, err)
		require.Zero(t, n)
		require.False(t, sent)
	}
}
