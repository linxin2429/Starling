package outbox

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 以下 fake 只实现 pgStore 用到的方法，用于覆盖 SQL 之外的流程与错误分支；
// 真实 SQL 由集成测试（outbox_integration_test.go）在 PostgreSQL 上验证。

type fakeRows struct {
	pgx.Rows
	data    [][]any
	i       int
	scanErr error
	err     error
}

func (r *fakeRows) Next() bool { r.i++; return r.i <= len(r.data) }
func (r *fakeRows) Close()     {}
func (r *fakeRows) Err() error { return r.err }

func (r *fakeRows) Scan(dest ...any) error {
	if r.scanErr != nil {
		return r.scanErr
	}
	row := r.data[r.i-1]
	*dest[0].(*uuid.UUID) = row[0].(uuid.UUID)
	*dest[1].(*string) = row[1].(string)
	*dest[2].(*[]byte) = []byte(row[2].(string))
	*dest[3].(*[]byte) = row[3].([]byte)
	*dest[4].(*int) = 2
	return nil
}

type scriptTx struct {
	pgx.Tx
	rows      *fakeRows
	queryErr  error
	execErrAt map[string]error
	execs     []string
	commitErr error
	committed bool
	rolled    bool
}

func (tx *scriptTx) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return tx.rows, tx.queryErr
}

func (tx *scriptTx) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	tx.execs = append(tx.execs, sql)
	for k, err := range tx.execErrAt {
		if strings.Contains(sql, k) {
			return pgconn.CommandTag{}, err
		}
	}
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func (tx *scriptTx) Commit(context.Context) error   { tx.committed = true; return tx.commitErr }
func (tx *scriptTx) Rollback(context.Context) error { tx.rolled = true; return nil }

type fakeRow struct {
	n      int64
	oldest *time.Time
	dead   int64
	err    error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*dest[0].(*int64) = r.n
	*dest[1].(**time.Time) = r.oldest
	*dest[2].(*int64) = r.dead
	return nil
}

type scriptDB struct {
	tx       *scriptTx
	beginErr error
	row      fakeRow
	execTag  string
	execErr  error
	execArgs []any
}

func (d *scriptDB) Begin(context.Context) (pgx.Tx, error) { return d.tx, d.beginErr }
func (d *scriptDB) Exec(_ context.Context, _ string, args ...any) (pgconn.CommandTag, error) {
	d.execArgs = args
	return pgconn.NewCommandTag(d.execTag), d.execErr
}
func (d *scriptDB) QueryRow(context.Context, string, ...any) pgx.Row { return d.row }

func TestPGStoreClaim(t *testing.T) {
	t.Parallel()
	id1, id2, id3, id4 := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	rows := func() *fakeRows {
		return &fakeRows{data: [][]any{
			{id1, "dom.a.b.c", `{"ce-id":["1"]}`, []byte("p1")},
			{id2, "dom.a.b.c", `{}`, []byte("p2")},
			{id3, "dom.a.b.c", `{}`, []byte("p3")},
			{id4, "dom.a.b.c", `{`, []byte("p4")},
		}}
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
	tx := &scriptTx{rows: rows()}
	n, err := pgStore{db: &scriptDB{tx: tx}}.claim(t.Context(), 10, nowFn, func(recs []record) []outcome {
		got = recs
		return publishMixed(recs)
	})
	require.NoError(t, err)
	assert.Equal(t, 4, n)
	assert.True(t, tx.committed)
	require.Len(t, got, 4)
	assert.Equal(t, 2, got[0].attempts, "读取累计失败次数")
	require.ErrorIs(t, got[3].bad, errBadRecord, "消息头损坏不中断整批")
	require.Len(t, tx.execs, 3)
	assert.Contains(t, tx.execs[0], "SET published_at")
	assert.Contains(t, tx.execs[1], "next_attempt_at = f.next")
	assert.Contains(t, tx.execs[2], "dead_at = $3")

	// 没有待发布记录：直接提交，不调用发布。
	empty := &scriptTx{rows: &fakeRows{}}
	n, err = pgStore{db: &scriptDB{tx: empty}}.claim(t.Context(), 10, nowFn, func([]record) []outcome {
		t.Fatal("不应发布")
		return nil
	})
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.True(t, empty.committed)

	errBoom := errors.New("boom")
	tests := []struct {
		name string
		db   *scriptDB
	}{
		{"开启事务失败", &scriptDB{beginErr: errBoom}},
		{"查询失败", &scriptDB{tx: &scriptTx{queryErr: errBoom}}},
		{"扫描失败", &scriptDB{tx: &scriptTx{rows: &fakeRows{data: [][]any{{}}, scanErr: errBoom}}}},
		{"遍历失败", &scriptDB{tx: &scriptTx{rows: &fakeRows{err: errBoom}}}},
		{"标记已发布失败", &scriptDB{tx: &scriptTx{rows: rows(), execErrAt: map[string]error{"published_at": errBoom}}}},
		{"记录失败原因失败", &scriptDB{tx: &scriptTx{rows: rows(), execErrAt: map[string]error{"f.next": errBoom}}}},
		{"隔离失败", &scriptDB{tx: &scriptTx{rows: rows(), execErrAt: map[string]error{"dead_at = $3": errBoom}}}},
		{"提交失败", &scriptDB{tx: &scriptTx{rows: rows(), commitErr: errBoom}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := pgStore{db: tt.db}.claim(t.Context(), 10, nowFn, publishMixed)
			require.Error(t, err)
			if tt.db.tx != nil && !tt.db.tx.committed {
				assert.True(t, tt.db.tx.rolled, "出错时回滚")
			}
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
	db := &scriptDB{execTag: "UPDATE 3"}
	n, err := Requeue(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, int64(3), n)
	id := uuid.Must(uuid.NewV7())
	_, err = Requeue(t.Context(), db, id)
	require.NoError(t, err)
	assert.Equal(t, []any{[]uuid.UUID{id}}, db.execArgs)
	_, err = Requeue(t.Context(), &scriptDB{execErr: errors.New("x")})
	require.Error(t, err)
}

func TestPGStoreStatsAndPurge(t *testing.T) {
	t.Parallel()
	oldest := now.Add(-time.Minute)
	st, err := pgStore{db: &scriptDB{row: fakeRow{n: 3, oldest: &oldest, dead: 2}}}.stats(t.Context())
	require.NoError(t, err)
	assert.Equal(t, stats{pending: 3, oldest: oldest, dead: 2}, st)
	st, err = pgStore{db: &scriptDB{row: fakeRow{}}}.stats(t.Context())
	require.NoError(t, err)
	assert.Zero(t, st.pending)
	assert.True(t, st.oldest.IsZero())
	_, err = pgStore{db: &scriptDB{row: fakeRow{err: errors.New("x")}}}.stats(t.Context())
	require.Error(t, err)

	deleted, err := pgStore{db: &scriptDB{execTag: "DELETE 7"}}.purgeOutbox(t.Context(), now, 10)
	require.NoError(t, err)
	assert.Equal(t, int64(7), deleted)
	_, err = pgStore{db: &scriptDB{execErr: errors.New("x")}}.purgeOutbox(t.Context(), now, 10)
	require.Error(t, err)

	deleted, err = pgStore{db: &scriptDB{execTag: "DELETE 2"}}.purgeInbox(t.Context(), now, 10)
	require.NoError(t, err)
	assert.Equal(t, int64(2), deleted)
	deleted, err = pgStore{db: &scriptDB{execErr: &pgconn.PgError{Code: "42P01"}}}.purgeInbox(t.Context(), now, 10)
	require.NoError(t, err, "未使用 inbox 的服务没有该表")
	assert.Zero(t, deleted)
	_, err = pgStore{db: &scriptDB{execErr: errors.New("x")}}.purgeInbox(t.Context(), now, 10)
	require.Error(t, err)
}
