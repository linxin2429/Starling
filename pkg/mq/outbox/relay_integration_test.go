//go:build integration

package outbox

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

// revokedSubject 是测试用的优先 subject。
var revokedSubject = mq.DomainSubject("device", "device", "access_revoked")

// TestIntegrationRelayPriority 验证 RelayConfig.PrioritySubjects：普通记录积压时优先 subject 的记录在第一批发布；
// 未配置时按记录 ID 顺序发布。
func TestIntegrationRelayPriority(t *testing.T) {
	dsn := mqtest.StartPostgres(t)
	natsURL := mqtest.StartNATS(t)
	const (
		backlog   = 50
		batchSize = 10
	)
	tests := []struct {
		name     string
		priority []string
		// wantFirstBatch 为 true 时优先记录应在第一批内发布，否则应排在全部普通记录之后。
		wantFirstBatch bool
	}{
		{"配置优先 subject", []string{revokedSubject}, true},
		{"未配置时顺序不变", nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newITEnv(t, dsn, natsURL)
			w := NewWriter(WriterOptions{Service: "device"})
			for range backlog {
				_, err := env.addDevice(t.Context(), w, "normal", true)
				require.NoError(t, err)
			}
			revoked := addEvent(t, env, w, revokedSubject, "iot.device.device.access_revoked.v1")

			reg := prometheus.NewRegistry()
			r := newPriorityRelay(t, env, reg, tt.priority, batchSize)
			if len(tt.priority) > 0 {
				r.refreshStats(t.Context())
				m := mq.NewMetrics(reg)
				assert.Positive(t, testutil.ToFloat64(m.OutboxPriorityLag("device")), "优先记录积压时延迟大于 0")
			}
			rctx, rcancel := context.WithCancel(context.Background())
			rdone := make(chan error, 1)
			go func() { rdone <- r.Run(rctx) }()
			defer func() { rcancel(); <-rdone }()
			require.Eventually(t, func() bool { return unpublished(t, env) == 0 }, 15*time.Second, 20*time.Millisecond)

			seq := streamSeqOf(t, env, revoked)
			if tt.wantFirstBatch {
				assert.LessOrEqual(t, seq, uint64(batchSize), "优先记录在第一批内发布")
			} else {
				assert.Equal(t, uint64(backlog+1), seq, "未配置时按记录 ID 顺序发布")
			}
		})
	}
}

// TestIntegrationRelayPriorityBacklog 在普通记录积压 50 万条时验证优先探测与优先积压统计走部分索引
// idx_mq_outbox_subject_id，并记录探测耗时、优先记录的发布延迟与 relay 吞吐（-v 输出，记入改动记录 0062）。
func TestIntegrationRelayPriorityBacklog(t *testing.T) {
	if testing.Short() {
		t.Skip("积压 50 万条的实测，-short 时跳过")
	}
	const (
		backlog   = 500_000
		batchSize = 500
		measured  = 50_000 // 用于计算吞吐的已发布记录数
	)
	ctx := t.Context()
	env := newITEnv(t, mqtest.StartPostgres(t), mqtest.StartNATS(t))
	var def string
	require.NoError(t, env.pool.QueryRow(ctx,
		`SELECT indexdef FROM pg_indexes WHERE indexname = 'idx_mq_outbox_subject_id'`).Scan(&def))
	assert.Contains(t, def, "(subject, id) WHERE ((published_at IS NULL) AND (dead_at IS NULL))")

	// 以一条真实写入的普通记录为模板复制出积压；复制记录的 ID 小于之后写入的任何 UUIDv7，按 ID 顺序排在优先记录之前。
	w := NewWriter(WriterOptions{Service: "device"})
	tmpl, err := env.addDevice(ctx, w, "template", true)
	require.NoError(t, err)
	_, err = env.pool.Exec(ctx, `INSERT INTO mq_outbox (id, tenant_id, subject, ce_type, headers, payload, created_at)
		SELECT ('00000000-0000-7000-8000-' || lpad(to_hex(g), 12, '0'))::uuid, tenant_id, subject, ce_type, headers,
			payload, created_at
		FROM mq_outbox, generate_series(1, $1::int) AS g WHERE id = $2`, backlog, tmpl)
	require.NoError(t, err)
	_, err = env.pool.Exec(ctx, `ANALYZE mq_outbox`)
	require.NoError(t, err)
	revoked := addEvent(t, env, w, revokedSubject, "iot.device.device.access_revoked.v1")
	written := time.Now()

	// 实际取值的计划（EXPLAIN ANALYZE）与计划缓存可能改用的通用计划（GENERIC_PLAN，不知道参数取值）都要走该索引。
	quoted := `'` + revokedSubject + `'`
	for _, q := range []struct{ name, sql string }{
		{"优先探测", inline(lockPriority, "now()", quoted, quoted, strconv.Itoa(batchSize))},
		{"优先积压年龄统计", inline(priorityOldest, "ARRAY["+quoted+"]")},
	} {
		plan := explain(t, env, "ANALYZE, BUFFERS", q.sql)
		t.Logf("%s的执行计划（普通积压 %d 条）：\n%s", q.name, backlog, plan)
		assert.Contains(t, plan, "idx_mq_outbox_subject_id", "%s走部分索引", q.name)
	}
	for _, q := range []struct{ name, sql string }{
		{"优先探测", positional(lockPriority)},
		{"优先积压年龄统计", positional(priorityOldest)},
	} {
		plan := explain(t, env, "GENERIC_PLAN", q.sql)
		t.Logf("%s的通用计划：\n%s", q.name, plan)
		assert.Contains(t, plan, "idx_mq_outbox_subject_id", "%s的通用计划同样走部分索引", q.name)
	}
	st := pgStore{db: env.gdb, priority: []string{revokedSubject}}

	// 单次优先探测（逐个优先 subject 的锁定语句）与整批锁定的耗时，各取 20 次（超过计划缓存改用通用计划的 5 次）。
	var probeMax, batchMax time.Duration
	for range 20 {
		tx := env.gdb.WithContext(ctx).Begin()
		require.NoError(t, tx.Error)
		begin := time.Now()
		recs, err := lockRows(tx, lockPriority, time.Now(), revokedSubject, revokedSubject, batchSize)
		probeMax = max(probeMax, time.Since(begin))
		require.NoError(t, err)
		require.Len(t, recs, 1)
		require.NoError(t, tx.Rollback().Error)

		tx = env.gdb.WithContext(ctx).Begin()
		require.NoError(t, tx.Error)
		begin = time.Now()
		recs, err = lockBatch(tx, batchSize, time.Now(), st.priority)
		batchMax = max(batchMax, time.Since(begin))
		require.NoError(t, err)
		require.Len(t, recs, batchSize)
		assert.Equal(t, revoked, recs[0].id, "优先记录排在本批第一位")
		require.NoError(t, tx.Rollback().Error)
	}
	begin := time.Now()
	got, err := st.stats(ctx)
	statsTook := time.Since(begin)
	require.NoError(t, err)
	assert.False(t, got.priorityOldest.IsZero())
	t.Logf("单次优先探测最长 %s；整批（%d 条）锁定最长 %s；积压统计（含全量计数）%s", probeMax, batchSize, batchMax, statsTook)

	r := newPriorityRelay(t, env, prometheus.NewRegistry(), st.priority, batchSize)
	rctx, rcancel := context.WithCancel(context.Background())
	rdone := make(chan error, 1)
	started := time.Now()
	go func() { rdone <- r.Run(rctx) }()
	defer func() { rcancel(); <-rdone }()
	var publishedAt time.Time
	require.Eventually(t, func() bool {
		var at *time.Time
		require.NoError(t, env.pool.QueryRow(ctx, `SELECT published_at FROM mq_outbox WHERE id = $1`, revoked).Scan(&at))
		if at == nil {
			return false
		}
		publishedAt = time.Now()
		return true
	}, 30*time.Second, 5*time.Millisecond)
	assert.Equal(t, uint64(1), streamSeqOf(t, env, revoked), "优先记录在第一批的第一条发布")
	t.Logf("优先记录发布延迟：自写入 %s，自 relay 启动 %s", publishedAt.Sub(written), publishedAt.Sub(started))

	require.Eventually(t, func() bool { return domainCount(t, env) >= measured }, 5*time.Minute, 50*time.Millisecond)
	took := time.Since(started)
	t.Logf("relay 吞吐：%d 条用时 %s，约 %.0f 条/秒（批量 %d）", measured, took, float64(measured)/took.Seconds(), batchSize)
}

// inline 把 query 中的 ? 依次替换为 vals（只用于测试中拼出可 EXPLAIN 的语句，取值都是常量）。
func inline(query string, vals ...string) string {
	for _, v := range vals {
		query = strings.Replace(query, "?", v, 1)
	}
	return query
}

// positional 把 query 中的 ? 依次替换为 $1、$2…（供 EXPLAIN (GENERIC_PLAN)）。
func positional(query string) string {
	for i := 1; strings.Contains(query, "?"); i++ {
		query = strings.Replace(query, "?", "$"+strconv.Itoa(i), 1)
	}
	return query
}

// explain 返回 query 的 EXPLAIN (opts) 输出（在回滚的事务中执行，不改变数据与行锁）。
func explain(t *testing.T, env *itEnv, opts, query string) string {
	t.Helper()
	tx, err := env.pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	// 用简单查询协议原样发送：GENERIC_PLAN 的 $n 不绑定参数。
	res, err := tx.Conn().PgConn().Exec(t.Context(), `EXPLAIN (`+opts+`) `+query).ReadAll()
	require.NoError(t, err)
	require.Len(t, res, 1)
	lines := make([]string, 0, len(res[0].Rows))
	for _, row := range res[0].Rows {
		lines = append(lines, string(row[0]))
	}
	return strings.Join(lines, "\n")
}

// addEvent 在一个事务中写入一条指定 subject 的事件，返回记录 ID。
func addEvent(t *testing.T, env *itEnv, w *Writer, subject, typ string) uuid.UUID {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	tx := env.gdb.WithContext(t.Context()).Begin()
	require.NoError(t, tx.Error)
	require.NoError(t, w.Add(t.Context(), tx, mq.Event{
		ID: id, Subject: subject, Type: typ, Tenant: tenant, Payload: wrapperspb.String("dev-1"),
	}))
	require.NoError(t, tx.Commit().Error)
	return id
}

func newPriorityRelay(t *testing.T, env *itEnv, reg prometheus.Registerer, priority []string, batch int) *Relay {
	t.Helper()
	el, err := leader.New(t.Context(), env.conn.JetStream(), leader.Config{Bucket: "outbox_prio_it", TTL: time.Second},
		"outbox.device", "relay-"+uuid.NewString(), leader.WithLogger(quiet()))
	require.NoError(t, err)
	r, err := NewRelay(env.gdb, mq.NewPublisher(env.conn, mq.PublisherOptions{Service: "device"}), el, "device",
		RelayConfig{
			BatchSize: batch, PollInterval: 10 * time.Millisecond, MaxIdleInterval: 50 * time.Millisecond,
			PrioritySubjects: priority,
		},
		WithLogger(quiet()), WithMetrics(mq.NewMetrics(reg)))
	require.NoError(t, err)
	return r
}

// streamSeqOf 返回 Nats-Msg-Id 为 id 的消息在 DOMAIN 中的序号（即发布顺序）。
func streamSeqOf(t *testing.T, env *itEnv, id uuid.UUID) uint64 {
	t.Helper()
	s, err := env.conn.JetStream().Stream(t.Context(), mq.StreamDomain)
	require.NoError(t, err)
	info, err := s.Info(t.Context())
	require.NoError(t, err)
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
		msg, err := s.GetMsg(t.Context(), seq)
		if err != nil {
			require.ErrorIs(t, err, jetstream.ErrMsgNotFound)
			continue
		}
		if msg.Header.Get(mq.HeaderMsgID) == id.String() {
			return seq
		}
	}
	t.Fatalf("DOMAIN 中没有记录 %s", id)
	return 0
}
