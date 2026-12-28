//go:build integration

package sink

import (
	"bytes"
	"context"
	"crypto/sha256"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/testutil"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type crashLogin struct {
	DSN, Password string
}

func (l crashLogin) open(t *testing.T) *pgx.Conn {
	t.Helper()
	cfg, err := pgx.ParseConfig(l.DSN)
	require.NoError(t, err)
	cfg.Password = l.Password
	conn, err := pgx.ConnectConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.WithoutCancel(t.Context()))) })
	return conn
}

// 接收端有独立容器和账号。请求流水记录所有读写，去重表只保存按原动作实际生效的项目。
func crashTerminal(t *testing.T) crashLogin {
	t.Helper()
	pg, err := testutil.StartDurablePostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := pg.NewDatabase(t)
	owner := crashLogin{d.MigratorDSN, d.Password}.open(t)
	_, err = owner.Exec(t.Context(), `CREATE TABLE sink_call (
        tenant_id uuid NOT NULL, target_id uuid NOT NULL, revision bigint NOT NULL,
        action_id uuid NOT NULL, digest bytea NOT NULL, purpose text NOT NULL);
      CREATE TABLE sink_effect (
        tenant_id uuid NOT NULL, target_id uuid NOT NULL, revision bigint NOT NULL,
        action_id uuid NOT NULL, digest bytea NOT NULL, PRIMARY KEY (tenant_id, action_id))`)
	require.NoError(t, err)
	return crashLogin{d.AppDSN, d.Password}
}

// 子进程须在真实写前检查成功后才能接触测试终端，连接和写入均延迟到 Do 内。
func (l crashLogin) receiver(t *testing.T) *crashReceiver {
	return &crashReceiver{db: sync.OnceValue(func() *pgx.Conn { return l.open(t) })}
}

type crashReceiver struct {
	db          func() *pgx.Conn
	afterCommit func()
}

func (r *crashReceiver) Do(ctx context.Context, m *biz.Material, start func(context.Context) error) biz.Outcome {
	if err := start(ctx); err != nil {
		return biz.Result(biz.Deferred, "START_DENIED", nil)
	}
	if m.Purpose == biz.Send && (sha256.Sum256(m.Payload) != m.Digest ||
		!bytes.Contains(m.Payload, []byte(m.ActionID)) || !bytes.Contains(m.Payload, []byte("31.25")) ||
		bytes.Contains(m.Payload, []byte("secret"))) {
		return biz.Result(biz.Rejected, "INVALID_BODY", nil)
	}
	var stored []byte
	err := pgx.BeginFunc(ctx, r.db(), func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO sink_call (tenant_id,target_id,revision,action_id,digest,purpose)
            VALUES ($1,$2,$3,$4,$5,$6)`, m.TenantID, m.TargetID, m.Revision, m.ActionID, m.Digest[:], m.Purpose)
		if err != nil {
			return err
		}
		if m.Purpose == biz.Send {
			_, err = tx.Exec(ctx, `INSERT INTO sink_effect (tenant_id,target_id,revision,action_id,digest)
                VALUES ($1,$2,$3,$4,$5) ON CONFLICT (tenant_id,action_id) DO NOTHING`,
				m.TenantID, m.TargetID, m.Revision, m.ActionID, m.Digest[:])
			if err != nil {
				return err
			}
		}
		return tx.QueryRow(ctx, `SELECT digest FROM sink_effect
            WHERE tenant_id=$1 AND target_id=$2 AND revision=$3 AND action_id=$4`,
			m.TenantID, m.TargetID, m.Revision, m.ActionID).Scan(&stored)
	})
	if err != nil || !bytes.Equal(stored, m.Digest[:]) {
		return biz.Result(biz.Ambiguous, "NO_MATCH", nil)
	}
	// 接收器已经提交，但尚未向适配器调用方返回任何响应。
	if r.afterCommit != nil {
		r.afterCommit()
	}
	return biz.Result(biz.Confirmed, "MATCH", stored)
}

func (r *crashReceiver) check(t *testing.T, a *wf.Dispatch, digest []byte, sends, queries int) {
	t.Helper()
	var calls, writes, reads, effects, matches int
	err := r.db().QueryRow(t.Context(), `SELECT count(*),
        count(*) FILTER (WHERE purpose='SEND' AND action_id=$2 AND target_id=$3 AND revision=$4 AND digest=$5),
        count(*) FILTER (WHERE purpose='QUERY' AND action_id=$2 AND target_id=$3 AND revision=$4 AND digest=$5),
        (SELECT count(*) FROM sink_effect WHERE tenant_id=$1),
        (SELECT count(*) FROM sink_effect WHERE tenant_id=$1 AND action_id=$2 AND target_id=$3 AND revision=$4 AND digest=$5)
        FROM sink_call WHERE tenant_id=$1`, a.TenantID, a.ActionID, a.DestinationID, a.TargetRevision, digest).
		Scan(&calls, &writes, &reads, &effects, &matches)
	require.NoError(t, err)
	require.Equal(t, sends+queries, calls)
	require.Equal(t, sends, writes)
	require.Equal(t, queries, reads)
	require.Equal(t, min(sends, 1), effects)
	require.Equal(t, effects, matches)
}
