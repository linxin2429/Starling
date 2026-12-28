//go:build integration

package send

import (
	"bytes"
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/testutil"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// 对测试容器里的预置表核对真实 schema、参数绑定、提交与重复键事务。生产拨号必须另过 egress。
func TestPostgresTransactions(t *testing.T) {
	ctx := t.Context()
	pg, err := testutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := pg.NewDatabase(t)
	migrate, err := pgx.Connect(ctx, pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	_, err = migrate.Exec(ctx, `CREATE TABLE daily(
        target_id uuid NOT NULL,message_id uuid NOT NULL,payload_digest text NOT NULL,payload bytea NOT NULL,
        signature text NOT NULL,event_time timestamptz NOT NULL,UNIQUE(target_id,message_id))`)
	require.NoError(t, err)
	_, err = migrate.Exec(ctx, "GRANT SELECT, INSERT ON daily TO "+pgx.Identifier{d.AppRole()}.Sanitize())
	require.NoError(t, err)
	require.NoError(t, migrate.Close(ctx))
	cfg, err := pgx.ParseConfig(d.AppDSN)
	require.NoError(t, err)
	cfg.Password = d.Password
	cfg.DefaultQueryExecMode = pgx.QueryExecModeExec
	cfg.RuntimeParams = map[string]string{"search_path": "pg_catalog"}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close(ctx)) }()
	probe := testAttempt(biz.Postgres, biz.ProbeOnly)
	require.Equal(t, biz.Confirmed, probe.pgTransaction(ctx, conn).Kind)
	require.Equal(t, biz.Rejected, pgProbe(ctx, conn, "absent").Kind)
	item := testAttempt(biz.Postgres, biz.Send)
	duplicate := testAttempt(biz.Postgres, biz.Send)
	duplicate.m, duplicate.allowed = item.m, item.allowed
	require.Equal(t, biz.Confirmed, item.pgTransaction(ctx, conn).Kind)
	require.Equal(t, biz.Confirmed, duplicate.pgTransaction(ctx, conn).Kind)
	check := testAttempt(biz.Postgres, biz.Query)
	require.Equal(t, biz.Absent, check.pgTransaction(ctx, conn).Kind)
	mismatch := testAttempt(biz.Postgres, biz.Query)
	mismatch.m.TargetID, mismatch.m.ActionID = item.m.TargetID, item.m.ActionID
	mismatch.m.Digest[0] ^= 255
	require.Equal(t, biz.Conflict, mismatch.pgTransaction(ctx, conn).Kind)
	invalid := testAttempt(biz.Postgres, biz.Send)
	invalid.m.Config.Table = "missing"
	require.Equal(t, biz.Rejected, invalid.pgTransaction(ctx, conn).Kind)
	var rows int
	require.NoError(t, conn.QueryRow(ctx, "SELECT count(*) FROM public.daily").Scan(&rows))
	require.Equal(t, 1, rows)
	pgCommitLost(t, cfg, conn)
}

// 只在隔离 PG 容器路径上丢弃服务端已经发出的 COMMIT 确认。查询语句和收件数据不经过该连接。
type lostCommit struct {
	net.Conn
	awaiting atomic.Bool
	lost     atomic.Bool
}

func (c *lostCommit) Write(b []byte) (int, error) {
	if len(b) > 5 && b[0] == 'Q' && bytes.EqualFold(b[5:], []byte("commit\x00")) {
		c.awaiting.Store(true)
	}
	return c.Conn.Write(b)
}

func (c *lostCommit) Read(b []byte) (int, error) {
	if c.awaiting.CompareAndSwap(true, false) {
		var reply [12]byte
		if _, err := io.ReadFull(c.Conn, reply[:]); err != nil {
			return 0, err
		}
		if bytes.Equal(reply[:], []byte("C\x00\x00\x00\x0bCOMMIT\x00")) {
			c.lost.Store(true)
		}
		return 0, io.ErrUnexpectedEOF
	}
	return c.Conn.Read(b)
}

func pgCommitLost(t *testing.T, cfg *pgx.ConnConfig, verify *pgx.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	isolated := cfg.Copy()
	var used atomic.Bool
	var wire *lostCommit
	isolated.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		// 驱动异步清理会请求取消连接，和生产 dbDial 一样禁止任何二次拨号。
		if !used.CompareAndSwap(false, true) {
			return nil, egress.ErrBlocked
		}
		c, err := cfg.DialFunc(ctx, network, address)
		if err != nil {
			return nil, err
		}
		wire = &lostCommit{Conn: c}
		return wire, nil
	}
	conn, err := pgx.ConnectConfig(ctx, isolated)
	require.NoError(t, err)
	defer func() { _ = conn.Close(ctx) }()
	item := testAttempt(biz.Postgres, biz.Send)
	require.Equal(t, biz.Ambiguous, item.pgTransaction(ctx, conn).Kind)
	select {
	case <-conn.PgConn().CleanupDone():
	case <-ctx.Done():
		t.Fatal("驱动未释放原连接")
	}
	require.NotNil(t, wire)
	require.True(t, wire.lost.Load())
	check := testAttempt(biz.Postgres, biz.Query)
	m := item.m
	check.m.TargetID, check.m.ActionID, check.m.Digest = m.TargetID, m.ActionID, m.Digest
	require.Equal(t, biz.Confirmed, check.pgTransaction(ctx, verify).Kind)
	var body []byte
	var signature string
	require.NoError(t, verify.QueryRow(ctx, `SELECT payload,signature FROM public.daily
        WHERE target_id=$1 AND message_id=$2`, m.TargetID, m.ActionID).Scan(&body, &signature))
	require.Equal(t, m.Payload, body)
	require.Equal(t, m.Signature, signature)
}
