//go:build integration

package workflow

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/testutil"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

const (
	decisionBefore  = "before_commit"
	decisionTimeout = "commit_timeout"
	decisionUnacked = "before_ack"
)

type decisionIDs struct {
	SetExecution, SendExecution, Command, Message, Request, Notification string
}

type decisionProof struct {
	IDs                                     decisionIDs
	Backend                                 uint32
	Sequence                                uint64
	MID, Reason                             string
	Revision, Frozen                        int64
	Staged, Timeout, ClientError, Committed bool
}

// 钩子只安装在子进程的专用单连接池。通过最后一条 rule_input 插入区分决定事务与之前的读取事务。
type decisionHook struct {
	phase               string
	proof               decisionProof
	staging, committing bool
	withhold, deadline  atomic.Bool
}

func (h *decisionHook) TraceQueryStart(ctx context.Context, conn *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	sql := strings.TrimSpace(q.SQL)
	if strings.HasPrefix(sql, "INSERT INTO rule_input ") {
		h.staging = true
	} else if h.proof.Staged && h.proof.Backend == 0 && strings.EqualFold(sql, "commit") {
		h.committing = true
		h.proof.Backend = conn.PgConn().PID()
		switch h.phase {
		case decisionBefore:
			testutil.CrashPoint(h.phase, h.proof)
		case decisionTimeout:
			h.withhold.Store(true)
		}
	}
	return ctx
}

func (h *decisionHook) TraceQueryEnd(_ context.Context, _ *pgx.Conn, q pgx.TraceQueryEndData) {
	if h.staging {
		h.staging = false
		h.proof.Staged = q.Err == nil && q.CommandTag.RowsAffected() == 1
	}
	if h.committing {
		h.committing = false
		h.proof.Committed = q.Err == nil && q.CommandTag.String() == "COMMIT"
	}
}

type decisionLink struct {
	net.Conn
	hook *decisionHook
}

// 只在 COMMIT 已发出且服务端回包到达后扣住该方向的数据。等待真实套接字读超时，
// 让 pgx、事务封装和规则引擎各自处理原始错误。是否已提交由父进程的独立 PG 会话核实。
func (c *decisionLink) Read(dst []byte) (int, error) {
	n, err := c.Conn.Read(dst)
	if err != nil || n == 0 || !c.hook.withhold.CompareAndSwap(true, false) {
		return n, err
	}
	if err := c.SetReadDeadline(clock.Real().Now().Add(50 * time.Millisecond)); err != nil {
		return 0, err
	}
	for {
		_, err = c.Conn.Read(dst)
		if err != nil {
			c.hook.deadline.Store(errors.Is(err, os.ErrDeadlineExceeded))
			return 0, err
		}
	}
}

// 子进程只接入父进程创建的临时库，保持应用和密钥仓储使用不同的连接池。
func (c *decisionCase) childRig(t *testing.T, hook *decisionHook) *rig {
	t.Helper()
	cfg, err := pgx.ParseConfig(c.App)
	require.NoError(t, err)
	cfg.Password, cfg.Tracer = c.Password, hook
	dial := cfg.DialFunc
	cfg.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &decisionLink{Conn: conn, hook: hook}, nil
	}
	pool := stdlib.OpenDB(*cfg)
	pool.SetMaxOpenConns(1)
	app, err := db.FromSQLDB(pool, db.DefaultConfig("rule-decision"))
	require.NoError(t, err)
	t.Cleanup(app.Close)
	open := func(dsn string, platform bool) *db.DB {
		options := db.DefaultConfig("rule-decision")
		options.DSN, options.Password, options.AllowPlatform = dsn, c.Password, platform
		v, err := db.Open(t.Context(), options)
		require.NoError(t, err)
		t.Cleanup(v.Close)
		return v
	}
	x := c.instance(t, app, open(c.App, false), open(c.Platform, true), c.cache(t))
	x.engine.Store = &decisionStore{Store: x.db, hook: hook}
	return x
}

type decisionStore struct {
	*Store
	hook *decisionHook
}

// 仅旁观正式求值产生的标识和依赖，随后仍走完整 Store.Commit。
func (s *decisionStore) Commit(ctx context.Context, b wf.Batch, catalog wf.Catalog, dest wf.Destinations) (wf.CommitResult, error) {
	p := &s.hook.proof
	p.MID, p.Sequence = b.Input.Envelope.MID, b.Input.Position.Sequence
	for i := range b.Items {
		d := &b.Items[i]
		if d.After.Changed {
			p.Revision = d.After.Next.Revision
		}
		if d.Execution == nil {
			continue
		}
		for j := range d.Execution.Actions {
			a := &d.Execution.Actions[j]
			switch a.Intent.Kind {
			case re.SetProperty:
				p.IDs.SetExecution, p.IDs.Command, p.IDs.Request = a.View.ExecutionID, a.View.ID, a.Dispatch.RequestID
			case re.Notify:
				p.IDs.SendExecution, p.IDs.Message, p.IDs.Notification = a.View.ExecutionID, a.View.ID, a.NotificationID
				p.Frozen = a.Intent.Inputs["speed"].Int
			default:
				continue
			}
		}
	}
	return s.Store.Commit(ctx, b, catalog, dest)
}
