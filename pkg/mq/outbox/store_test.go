package outbox

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
)

// 以下用假驱动覆盖 SQL 之外的流程与错误分支；真实 SQL 由集成测试（outbox_integration_test.go）在 PostgreSQL 上验证。

// lockColumns 是 lockBatch 读取的列。
var lockColumns = []string{"id", "subject", "headers", "payload", "attempts", "tenant_id"}

// newFakeStore 返回使用假驱动的 pgStore。
func newFakeStore(t *testing.T, setup func(f *dbtest.Driver)) (pgStore, *dbtest.Driver) {
	t.Helper()
	fake := dbtest.New()
	if setup != nil {
		setup(fake)
	}
	return pgStore{db: fakeGorm(t, fake)}, fake
}

// fakeGorm 返回基于假驱动的根 *gorm.DB。
func fakeGorm(t *testing.T, fake *dbtest.Driver) *gorm.DB {
	t.Helper()
	d, err := db.FromSQLDB(fake.Open(), db.Config{})
	require.NoError(t, err)
	t.Cleanup(d.Close)
	return d.Gorm()
}

func TestPGStoreClaim(t *testing.T) {
	t.Parallel()
	id1, id2, id3, id4 := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	batch := func(f *dbtest.Driver) *dbtest.Rule {
		return f.On(`FOR UPDATE SKIP LOCKED`).Return(lockColumns,
			[]driver.Value{id1.String(), "dom.a.b.c", []byte(`{"ce-id":["1"]}`), []byte("p1"), int64(2), nil},
			[]driver.Value{id2.String(), "dom.a.b.c", []byte(`{}`), []byte("p2"), int64(0), nil},
			[]driver.Value{id3.String(), "dom.a.b.c", []byte(`{}`), []byte("p3"), int64(0), nil},
			[]driver.Value{id4.String(), "dom.a.b.c", []byte(`{`), []byte("p4"), int64(0), nil},
		)
	}
	publishMixed := func(recs []record) []outcome {
		return []outcome{
			{id: recs[0].id},
			{id: recs[1].id, err: errors.New(strings.Repeat("错", maxErrorLen)), retryAt: now.Add(time.Second)},
			{id: recs[2].id, err: errors.New("超过大小上限"), dead: true},
			{id: recs[3].id, err: recs[3].bad, dead: true},
		}
	}
	nowFn := func() time.Time { return now }

	var got []record
	st, fake := newFakeStore(t, func(f *dbtest.Driver) { batch(f) })
	afterAck := now.Add(1500 * time.Millisecond)
	at := now
	n, err := st.claim(t.Context(), 10, func() time.Time { return at }, func(recs []record) []outcome {
		at = afterAck
		got = recs
		return publishMixed(recs)
	})
	require.NoError(t, err)
	assert.Equal(t, 4, n)
	require.Len(t, fake.Txs(), 1)
	assert.True(t, fake.Txs()[0].Committed)
	require.Len(t, got, 4)
	assert.Equal(t, id1, got[0].id)
	assert.Equal(t, 2, got[0].attempts, "读取累计失败次数")
	assert.Equal(t, []string{"1"}, got[0].header.Values("ce-id"))
	require.ErrorIs(t, got[3].bad, errBadRecord, "消息头损坏不中断整批")
	calls := fake.Calls()
	require.Len(t, calls, 4)
	assert.Equal(t, []any{now, 10}, calls[0].Args, "到期时间与批量大小")
	assert.Contains(t, calls[1].SQL, "SET published_at")
	assert.Equal(t, []any{afterAck, db.Array([]uuid.UUID{id1})}, calls[1].Args)
	assert.Contains(t, calls[2].SQL, "next_attempt_at = f.next")
	retryErrs, ok := calls[2].Args[1].(pgtype.Array[string])
	require.True(t, ok)
	assert.LessOrEqual(t, len(retryErrs.Elements[0]), maxErrorLen, "错误信息被截断")
	assert.Contains(t, calls[3].SQL, "dead_at = $1")
	assert.Equal(t, db.Array([]uuid.UUID{id3, id4}), calls[3].Args[1])
	for _, c := range calls {
		assert.Equal(t, 1, c.Tx, "全部在同一事务中")
	}

	// 没有待发布记录：直接提交，不调用发布。
	st, fake = newFakeStore(t, nil)
	n, err = st.claim(t.Context(), 10, nowFn, func([]record) []outcome {
		t.Fatal("不应发布")
		return nil
	})
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.True(t, fake.Txs()[0].Committed)

	errBoom := errors.New("boom")
	tests := []struct {
		name  string
		setup func(f *dbtest.Driver)
	}{
		{"开启事务失败", func(f *dbtest.Driver) { f.FailBegin(errBoom) }},
		{"查询失败", func(f *dbtest.Driver) { f.On(`FOR UPDATE`).Fail(errBoom) }},
		{"扫描失败", func(f *dbtest.Driver) {
			f.On(`FOR UPDATE`).Return(lockColumns, []driver.Value{"not-a-uuid", "s", []byte(`{}`), []byte("p"), int64(0), nil})
		}},
		{"遍历失败", func(f *dbtest.Driver) { f.On(`FOR UPDATE`).Return(lockColumns).RowsErr(errBoom) }},
		{"标记已发布失败", func(f *dbtest.Driver) { batch(f); f.On(`SET published_at`).Fail(errBoom) }},
		{"记录失败原因失败", func(f *dbtest.Driver) { batch(f); f.On(`f\.next`).Fail(errBoom) }},
		{"隔离失败", func(f *dbtest.Driver) { batch(f); f.On(`dead_at = \$1`).Fail(errBoom) }},
		{"提交失败", func(f *dbtest.Driver) { batch(f); f.FailCommit(errBoom) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			st, fake := newFakeStore(t, tt.setup)
			_, err := st.claim(t.Context(), 10, nowFn, publishMixed)
			require.Error(t, err)
			for _, tx := range fake.Txs() {
				assert.True(t, tx.Committed || tx.RolledBack, "出错时回滚")
			}
		})
	}
}

func TestLockBatchPriority(t *testing.T) {
	t.Parallel()
	const (
		revoked = "dom.device.device.access_revoked"
		reset   = "dom.device.device.secret_reset"
		normal  = "dom.a.b.c"
	)
	prio := []string{revoked, reset}
	// ids 按写入顺序递增（UUIDv7）。
	ids := make([]uuid.UUID, 4)
	for i := range ids {
		ids[i] = uuid.Must(uuid.NewV7())
	}
	row := func(i int, subject string) []driver.Value {
		return []driver.Value{ids[i].String(), subject, []byte(`{}`), []byte("p"), int64(0), nil}
	}
	// perSubject 匹配逐个优先 subject 的锁定语句，normalRest 匹配补满本批的语句。
	const perSubject, normalRest = `subject >= \$2 AND subject <= \$3 ORDER BY subject, id`, `subject <> ALL`
	errBoom := errors.New("boom")
	tests := []struct {
		name     string
		priority []string
		setup    func(f *dbtest.Driver)
		want     []uuid.UUID // 期望锁定的记录（按顺序）
		args     [][]any     // 每条语句的参数
		wantErr  bool
	}{
		{
			name: "未配置时只有一条按 ID 排序的语句",
			setup: func(f *dbtest.Driver) {
				f.On(`FOR UPDATE SKIP LOCKED`).Return(lockColumns, row(0, normal), row(1, normal))
			},
			want: ids[:2], args: [][]any{{now, 3}},
		},
		{
			name: "第一个优先 subject 占满一批时不再读取", priority: prio,
			setup: func(f *dbtest.Driver) {
				f.On(perSubject).Return(lockColumns, row(0, revoked), row(1, revoked), row(2, revoked))
			},
			want: ids[:3], args: [][]any{{now, revoked, revoked, 3}},
		},
		{
			name: "逐个 subject 读取剩余名额，合并后按 ID 排序，普通记录补满", priority: prio,
			setup: func(f *dbtest.Driver) {
				f.On(perSubject).Times(1).Return(lockColumns, row(2, revoked))
				f.On(perSubject).Times(1).Return(lockColumns, row(0, reset))
				f.On(normalRest).Return(lockColumns, row(1, normal))
			},
			want: []uuid.UUID{ids[0], ids[2], ids[1]},
			args: [][]any{{now, revoked, revoked, 3}, {now, reset, reset, 2}, {now, db.Array(prio), 1}},
		},
		{
			name: "读取优先记录失败", priority: prio,
			setup: func(f *dbtest.Driver) { f.On(perSubject).Fail(errBoom) },
			args:  [][]any{{now, revoked, revoked, 3}}, wantErr: true,
		},
		{
			name: "读取普通记录失败", priority: prio,
			setup: func(f *dbtest.Driver) { f.On(normalRest).Fail(errBoom) },
			args: [][]any{
				{now, revoked, revoked, 3}, {now, reset, reset, 3}, {now, db.Array(prio), 3},
			}, wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			fake := dbtest.New()
			tt.setup(fake)
			recs, err := lockBatch(fakeGorm(t, fake), 3, now, tt.priority)
			calls := fake.Calls()
			require.Len(t, calls, len(tt.args))
			for i, c := range calls {
				assert.Equal(t, tt.args[i], c.Args, "第 %d 条语句", i)
			}
			if tt.wantErr {
				require.ErrorIs(t, err, errBoom)
				return
			}
			require.NoError(t, err)
			got := make([]uuid.UUID, 0, len(recs))
			for _, r := range recs {
				got = append(got, r.id)
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestTruncate(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "短", truncate("短"))
	long := truncate(strings.Repeat("错", maxErrorLen))
	assert.LessOrEqual(t, len(long), maxErrorLen)
	assert.True(t, utf8.ValidString(long), "不截断多字节字符")
}

func TestRequeue(t *testing.T) {
	t.Parallel()
	fake := dbtest.New()
	fake.On(`^UPDATE mq_outbox`).Affect(3)
	conn := fakeGorm(t, fake)
	n, err := Requeue(t.Context(), conn)
	require.NoError(t, err)
	assert.Equal(t, int64(3), n)
	assert.Equal(t, []any{db.Array[uuid.UUID](nil), db.Array[uuid.UUID](nil)}, fake.Calls()[0].Args, "空列表为空数组")
	id := uuid.Must(uuid.NewV7())
	_, err = Requeue(t.Context(), conn, id)
	require.NoError(t, err)
	assert.Equal(t, []any{db.Array([]uuid.UUID{id}), db.Array([]uuid.UUID{id})}, fake.Calls()[1].Args)

	bad := dbtest.New()
	bad.On(`^UPDATE`).Fail(errors.New("x"))
	_, err = Requeue(t.Context(), fakeGorm(t, bad))
	require.Error(t, err)
}

func TestPGStoreStatsAndPurge(t *testing.T) {
	t.Parallel()
	statsCols := []string{"pending", "oldest", "dead"}
	prioCols := []string{"priority_oldest"}
	oldest, prio := now.Add(-time.Minute), now.Add(-time.Second)
	st, fake := newFakeStore(t, func(f *dbtest.Driver) {
		f.On(`count\(id\)`).Return(statsCols, []driver.Value{int64(3), oldest, int64(2)})
		f.On(`LATERAL`).Return(prioCols, []driver.Value{prio})
	})
	st.priority = []string{"dom.device.device.access_revoked"}
	got, err := st.stats(t.Context())
	require.NoError(t, err)
	assert.Equal(t, stats{pending: 3, oldest: oldest, dead: 2, priorityOldest: prio}, got)
	require.Len(t, fake.Calls(), 2)
	assert.Equal(t, []any{db.Array(st.priority)}, fake.Calls()[1].Args, "逐个优先 subject 取最老的一条")

	// 未配置优先 subject 时只有一条统计语句。
	st, fake = newFakeStore(t, func(f *dbtest.Driver) {
		f.On(`count\(id\)`).Return(statsCols, []driver.Value{int64(0), nil, int64(0)})
	})
	got, err = st.stats(t.Context())
	require.NoError(t, err)
	assert.Len(t, fake.Calls(), 1)
	assert.Zero(t, got.pending)
	assert.True(t, got.oldest.IsZero())
	assert.True(t, got.priorityOldest.IsZero())

	// 没有优先记录时为零值。
	st, _ = newFakeStore(t, func(f *dbtest.Driver) {
		f.On(`count\(id\)`).Return(statsCols, []driver.Value{int64(1), oldest, int64(0)})
		f.On(`LATERAL`).Return(prioCols, []driver.Value{nil})
	})
	st.priority = []string{"dom.device.device.access_revoked"}
	got, err = st.stats(t.Context())
	require.NoError(t, err)
	assert.True(t, got.priorityOldest.IsZero())

	st, _ = newFakeStore(t, func(f *dbtest.Driver) { f.On(`count`).Fail(errors.New("x")) })
	_, err = st.stats(t.Context())
	require.Error(t, err)
	st, _ = newFakeStore(t, func(f *dbtest.Driver) {
		f.On(`count\(id\)`).Return(statsCols, []driver.Value{int64(1), oldest, int64(0)})
		f.On(`LATERAL`).Fail(errors.New("x"))
	})
	st.priority = []string{"dom.device.device.access_revoked"}
	_, err = st.stats(t.Context())
	require.ErrorContains(t, err, "统计优先积压")

	st, _ = newFakeStore(t, func(f *dbtest.Driver) { f.On(`DELETE FROM mq_outbox`).Affect(7) })
	deleted, err := st.purgeOutbox(t.Context(), now, 10)
	require.NoError(t, err)
	assert.Equal(t, int64(7), deleted)
	st, _ = newFakeStore(t, func(f *dbtest.Driver) { f.On(`DELETE`).Fail(errors.New("x")) })
	_, err = st.purgeOutbox(t.Context(), now, 10)
	require.Error(t, err)

	st, _ = newFakeStore(t, func(f *dbtest.Driver) { f.On(`DELETE FROM mq_inbox`).Affect(2) })
	deleted, err = st.purgeInbox(t.Context(), now, 10)
	require.NoError(t, err)
	assert.Equal(t, int64(2), deleted)
	st, _ = newFakeStore(t, func(f *dbtest.Driver) { f.On(`DELETE`).Fail(&pgconn.PgError{Code: "42P01"}) })
	deleted, err = st.purgeInbox(t.Context(), now, 10)
	require.NoError(t, err, "未使用 inbox 的服务没有该表")
	assert.Zero(t, deleted)
	st, _ = newFakeStore(t, func(f *dbtest.Driver) { f.On(`DELETE`).Fail(errors.New("x")) })
	_, err = st.purgeInbox(t.Context(), now, 10)
	require.Error(t, err)
}
