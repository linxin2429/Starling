//go:build integration

package server

import (
	"context"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

const (
	crashBeforeEncode = 0
	crashBeforeCommit = 1
	crashWritten      = 2
	crashEnqueued     = 3
	crashResent       = 4
)

// 触发器只在隔离分库设置屏障，不抛错、不改写行。每轮只占有一个锁，
// 未注入故障的事务及后续恢复仍按生产代码执行。
func (r *crashRig) installBarriers(t *testing.T) {
	t.Helper()
	sql := r.db.Gorm().WithContext(t.Context())
	require.NoError(t, sql.Exec(`CREATE FUNCTION crash_gate() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF TG_OP = 'INSERT' THEN
				PERFORM pg_advisory_xact_lock(6157, 1);
			ELSIF OLD.state='created' AND NEW.state='sent' THEN
				PERFORM pg_advisory_xact_lock(6157, 2);
			ELSIF OLD.state='created' AND NEW.state='queued' THEN
				PERFORM pg_advisory_xact_lock(6157, 3);
			ELSIF OLD.state='queued' AND NEW.state='sent' THEN
				PERFORM pg_advisory_xact_lock(6157, 4);
			END IF;
			RETURN NEW;
		END $$`).Error)
	require.NoError(t, sql.Exec(`CREATE TRIGGER crash_gate BEFORE INSERT OR UPDATE ON command
		FOR EACH ROW EXECUTE FUNCTION crash_gate()`).Error)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
		defer cancel()
		require.NoError(t, r.db.Gorm().WithContext(ctx).Exec("DROP FUNCTION crash_gate() CASCADE").Error)
	})
}

// 用 PostgreSQL 的实际阻塞关系定位未提交事务。等进程退出才解锁，再等数据库回收断开的会话。
func (r *crashRig) killDuringWrite(t *testing.T, p *crashProcess, stage int, submit func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	tx := r.db.Gorm().WithContext(ctx).Begin()
	require.NoError(t, tx.Error)
	unlock := sync.OnceValue(func() error { return tx.Rollback().Error })
	defer unlock()
	require.NoError(t, tx.Exec("SELECT pg_advisory_xact_lock(6157, ?)", stage).Error)
	submit()
	var backend int
	require.Eventually(t, func() bool {
		err := tx.Raw(`SELECT COALESCE(min(pid),0) FROM pg_locks
			WHERE locktype='advisory' AND classid=6157 AND objid::bigint=? AND objsubid=2
			AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`, stage).Row().Scan(&backend)
		return err == nil && backend > 0
	}, 7*time.Second, 10*time.Millisecond, "未观察到阶段 %d 的写入屏障", stage)
	p.stop(t, syscall.SIGKILL)
	r.discard(ctx, t, backend)
	require.NoError(t, unlock())
	require.Eventually(t, func() bool {
		var exited bool
		err := r.db.Gorm().WithContext(ctx).Raw(`SELECT NOT EXISTS(
			SELECT 1 FROM pg_stat_activity WHERE pid=?)`, backend).Row().Scan(&exited)
		return err == nil && exited
	}, 5*time.Second, 20*time.Millisecond, "数据库尚未回收中断的事务")
}

// discard 使被中断的事务不提交。COMMIT 与写入在同一次往返中发出，进程退出后服务端仍会执行完已收到的语句，
// 这种情形等同于提交后崩溃，由 killBeforeEncode 覆盖；这里终止会话，模拟服务端没有收到 COMMIT。
func (r *crashRig) discard(ctx context.Context, t *testing.T, backend int) {
	t.Helper()
	app, err := db.Open(ctx, r.cfg.DB)
	require.NoError(t, err)
	defer app.Close()
	var done bool
	require.NoError(t, app.Gorm().WithContext(ctx).Raw("SELECT pg_terminate_backend(?)", backend).Row().Scan(&done))
	require.True(t, done)
}

// 提交后、下发前使用现有脚本替身的编码入口。必须在编码返回前终止进程。
func (r *crashRig) killBeforeEncode(t *testing.T, p *crashProcess, submit func()) {
	t.Helper()
	gate := &scriptGate{entered: make(chan struct{}, 1), release: make(chan struct{})}
	r.script.gate.Store(gate)
	defer r.script.gate.Store(nil)
	defer close(gate.release)
	submit()
	select {
	case <-gate.entered:
		p.stop(t, syscall.SIGKILL)
	case <-clock.Real().After(7 * time.Second):
		t.Fatal("创建事务提交后没有进入脚本编码")
	}
}

// 本地断开导致 UNAVAILABLE，没有对端 ErrorInfo，不能据此推断创建或写出失败。
func (r *crashRig) interruptRequest(t *testing.T, p *crashProcess, req *commandv1.SetDevicePropertiesRequest, stage int) {
	t.Helper()
	ctx, cancel := context.WithCancel(r.user(t))
	var group sync.WaitGroup
	defer group.Wait()
	defer cancel()
	var callErr error
	submit := func() {
		group.Go(func() { _, callErr = r.commands.SetDeviceProperties(ctx, req) })
	}
	if stage == crashBeforeEncode {
		r.killBeforeEncode(t, p, submit)
	} else {
		r.killDuringWrite(t, p, stage, submit)
	}
	group.Wait()
	require.Equal(t, codes.Unavailable, status.Code(callErr), "%v", callErr)
	require.Empty(t, status.Convert(callErr).Details())
}

type crashRow struct {
	ID, RequestID       string
	State               biz.State
	CreatedAt, Deadline time.Time
	FinishedAt          time.Time
	Leased, Unconfirmed bool
	Revision            int64
}

// 同一快照核对指令与幂等键的对应关系。两边的孤立记录、重复资源或非异步请求均会使测试失败。
func (r *crashRig) snapshot(t *testing.T) map[string]crashRow {
	t.Helper()
	tenant := r.tenant.String()
	var rows []crashRow
	err := r.db.InTx(db.WithTenant(t.Context(), tenant), func(ctx context.Context) error {
		return r.db.Conn(ctx).Raw(`SELECT c.id, q.request_id, c.state, c.created_at, c.deadline_at AS deadline,
			c.finished_at, c.dispatch_until IS NOT NULL AS leased, c.unconfirmed_at IS NOT NULL AS unconfirmed,
			c.revision FROM command c FULL JOIN command_request q
			ON c.tenant_id=q.tenant_id AND c.id=q.resource_id AND c.mode='async'
			WHERE coalesce(c.tenant_id,q.tenant_id)=?`, tenant).Scan(&rows).Error
	}, db.ReadOnly())
	require.NoError(t, err)
	out := make(map[string]crashRow, len(rows))
	ids := make(map[string]bool, len(rows))
	for i := range rows {
		row := &rows[i]
		require.NotEmpty(t, row.ID)
		require.NotEmpty(t, row.RequestID)
		require.NotContains(t, out, row.RequestID)
		require.False(t, ids[row.ID], "同一指令 %s 对应多个幂等键", row.ID)
		ids[row.ID] = true
		out[row.RequestID] = *row
	}
	return out
}

func (r *crashRig) queueKey(device uuid.UUID) string {
	return "iot:cq:" + idgen.Compact(r.tenant) + ":{" + idgen.Compact(device) + "}"
}

func (r *crashRig) checkQueued(t *testing.T, row crashRow) {
	t.Helper()
	mid, err := idgen.Parse(row.ID)
	require.NoError(t, err)
	score, err := r.vk.ZScore(t.Context(), r.queueKey(r.device), idgen.Compact(mid)).Result()
	require.NoError(t, err)
	require.Equal(t, float64(row.CreatedAt.UnixMilli()), score)
}
