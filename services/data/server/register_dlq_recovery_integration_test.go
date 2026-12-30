//go:build integration

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
	dlqdata "github.com/linxin2429/Starling/services/data/internal/data/dlq"
	"github.com/linxin2429/Starling/services/data/internal/data/migrations"
	"github.com/linxin2429/Starling/services/data/internal/service"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

// 每次只终止本测试创建的独立执行者。基础设施、outbox 和北向接口始终在父进程中运行。
const dlqWorkerFlag = "STARLING_TEST_DLQ_WORKER"

type dlqCut struct {
	DSN, Password, NATS string
	Name                string
	Step                int64
	AfterPublish        bool
}

// dlqVictim 复用测试二进制，凭据通过 stdin 传入。文件描述符 3 通知父进程到达中断点。
func dlqVictim(t *testing.T) {
	t.Helper()
	var cut dlqCut
	require.NoError(t, json.NewDecoder(os.Stdin).Decode(&cut))
	pool, err := db.Open(t.Context(), testutil.Config(cut.DSN, cut.Password, nil))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{cut.NATS}
	conn, err := mq.Connect(t.Context(), cfg, mq.WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	runner := dlqWorker(t, pool, conn, &cut)
	require.NoError(t, runner.Run(t.Context()))
}

type interruptStep struct {
	lro.Step
	cut *dlqCut
}

func (s interruptStep) Prepare(ctx context.Context, t *lro.Task) (any, error) {
	if t.Step != s.cut.Step || dlq.TaskName(t.ID) != s.cut.Name {
		return s.Step.Prepare(ctx, t)
	}
	if s.cut.AfterPublish {
		if _, err := s.Step.Prepare(ctx, t); err != nil {
			return nil, err
		}
	}
	pipe := os.NewFile(3, "dlq-ready")
	if pipe == nil {
		return nil, errors.New("测试通知管道不可用")
	}
	defer pipe.Close()
	if _, err := pipe.Write([]byte{1}); err != nil {
		return nil, err
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

// 与正式装配使用相同的步骤与终态钩子。缩短 AckWait、退避和批次，便于逐一覆盖故障窗口。
func dlqWorker(t *testing.T, pool *db.DB, conn *mq.Conn, cut *dlqCut) *lro.Runner {
	t.Helper()
	tx := lro.NewTransactor(pool)
	quota := &dlqdata.Quota{Max: 3, Clock: clock.Real(), IDs: idgen.V7{}}
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "data"})
	rec, err := audit.NewRecorder("data", writer)
	require.NoError(t, err)
	store, err := lro.NewStore(migrations.TaskTable, writer, lro.StoreOptions{
		Service: "data", OnTerminal: quota.OnTerminal, Logger: slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	repo := dlqdata.NewRepository(tx, store, quota, rec, service.DLQTaskResource)
	metrics, err := dlqdata.NewMetrics(prometheus.NewRegistry())
	require.NoError(t, err)
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: "data"})
	stream := dlqdata.NewStream(conn, pub, dlqdata.ReplayOptions{AllowLegacy: true})
	uc := dlq.New(audit.PlatformTenantID, stream, repo, metrics, repo, 2)
	steps := dlqdata.NewSteps(repo, uc, noop.NewTracerProvider().Tracer("dlq"))
	next := steps.Next
	if cut != nil {
		next = func(*lro.Task) (lro.Step, error) { return interruptStep{Step: steps, cut: cut}, nil }
	}
	runner, err := lro.NewRunner(conn, store, tx, lro.RunnerOptions{
		Kind: dlq.TaskKind, Steps: next, Finalizer: steps.Finalizer(),
		Consumer: mq.ConsumerSpec{
			MaxDeliver: 5, AckWait: 3 * time.Second, HandlerTimeout: 1500 * time.Millisecond,
			MaxAckPending: 16, BatchSize: 1, Concurrency: 1, Retry: mq.Backoff{Base: 25 * time.Millisecond, Max: 100 * time.Millisecond},
		},
	})
	require.NoError(t, err)
	return runner
}

func (r *dlqRig) terminate(t *testing.T, name string, step int64, after bool) {
	t.Helper()
	bin, err := os.Executable()
	require.NoError(t, err)
	input, err := json.Marshal(dlqCut{
		DSN: r.db.Database.AppDSN, Password: r.db.Database.Password, NATS: r.w.cfg.NATS.Servers[0],
		Name: name, Step: step, AfterPublish: after,
	})
	require.NoError(t, err)
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	defer reader.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, bin, "-test.run=^TestIntegrationDLQ$")
	child.Env = append(os.Environ(), dlqWorkerFlag+"=1")
	child.Stdin = bytes.NewReader(input)
	child.ExtraFiles = []*os.File{writer}
	var log bytes.Buffer
	child.Stdout = &log
	child.Stderr = &log
	require.NoError(t, child.Start())
	require.NoError(t, writer.Close())
	var ready [1]byte
	_, readErr := io.ReadFull(reader, ready[:])
	killErr := child.Process.Kill()
	waitErr := child.Wait()
	require.NoError(t, readErr, "子进程未到达中断点，第 %d 步: %s", step, log.String())
	require.Equal(t, byte(1), ready[0])
	require.NoError(t, killErr)
	require.Error(t, waitErr)
	require.Equal(t, -1, child.ProcessState.ExitCode())
}

func (r *dlqRig) recovery(t *testing.T) {
	t.Run("步骤间与提交前结束执行者", func(t *testing.T) {
		s := dlqSource{"processor", "processor-script-recovery", "iot.scriptretry.recovery", mq.CETypeUplinkReceived}
		tenant := idgen.New()
		pending := make(map[string]scriptReplay, 5)
		for range 5 {
			r.publish(t, s.scriptEvent(tenant, pending))
		}
		require.Equal(t, 5, len(pending))
		task, err := r.create(t, s)
		require.NoError(t, err)
		// 第一批已审计、第二批已发布但未提交、第三批已审计。
		r.terminate(t, task.GetName(), 1, false)
		r.terminate(t, task.GetName(), 2, true)
		r.terminate(t, task.GetName(), 3, false)
		dlqRun(t, dlqWorker(t, r.db.App, r.w.mq, nil).Run)
		done := r.wait(t, task.GetName(), datav1.DlqReplayTask_STATE_SUCCEEDED, 15*time.Second)
		require.Equal(t, int64(5), done.GetResult().GetReplayedCount())
		require.Zero(t, done.GetResult().GetSkippedCount())
		require.Zero(t, done.GetResult().GetUnconfirmedCount())
		r.assertRemaining(t, s, 0, 5)
		r.checkScriptReplays(t, s, pending)
	})
	for _, when := range []struct {
		name                                string
		after                               bool
		step, replayed, retained, delivered int64
	}{
		{"before", false, 1, 0, 4, 0},
		{"after", true, 2, 2, 2, 4},
	} {
		t.Run("取消-"+when.name, func(t *testing.T) {
			s := dlqSource{"processor", "processor-script-" + when.name, "iot.scriptretry." + when.name, mq.CETypeUplinkReceived}
			for range 4 {
				r.publish(t, s.event(idgen.New(), []byte{8, 1}))
			}
			task, err := r.create(t, s)
			require.NoError(t, err)
			r.terminate(t, task.GetName(), when.step, when.after)
			stop, err := r.tasks.CancelDlqReplayTask(dlqCaller(t, "owner"), &datav1.CancelDlqReplayTaskRequest{Name: task.GetName()})
			require.NoError(t, err)
			require.True(t, stop.GetCancelRequested())
			dlqRun(t, dlqWorker(t, r.db.App, r.w.mq, nil).Run)
			done := r.wait(t, task.GetName(), datav1.DlqReplayTask_STATE_CANCELED, 15*time.Second)
			require.Equal(t, when.replayed, done.GetResult().GetReplayedCount())
			require.Equal(t, int64(2), done.GetResult().GetUnconfirmedCount())
			r.assertRemaining(t, s, when.retained, when.delivered)
		})
	}
	t.Run("五次发布失败", r.deliveryFailure)
	// 清除测试缩短 AckWait 的 durable。随后以正式装配启动同名执行者。
	require.NoError(t, r.w.mq.JetStream().DeleteConsumer(t.Context(), mq.StreamTasks, "data-task-dlq-replay"))
}

func (r *dlqRig) assertRemaining(t *testing.T, s dlqSource, retained, delivered int64) {
	t.Helper()
	stats, err := r.w.mq.DLQStats(t.Context(), mq.DLQSubject(s.service, s.durable))
	require.NoError(t, err)
	require.EqualValues(t, retained, stats.Subjects[mq.DLQSubject(s.service, s.durable)])
	stream, err := r.w.mq.JetStream().Stream(t.Context(), mq.StreamScriptRetry)
	require.NoError(t, err)
	info, err := stream.Info(t.Context(), jetstream.WithSubjectFilter(s.target))
	require.NoError(t, err)
	require.EqualValues(t, delivered, info.State.Subjects[s.target])
	r.discardRemaining(t, s)
}

func (r *dlqRig) discardRemaining(t *testing.T, s dlqSource) {
	t.Helper()
	ctx := dlqCaller(t, "owner")
	rows, err := r.messages.ListDlqMessages(ctx, &datav1.ListDlqMessagesRequest{Filter: "consumer = \"" + s.name() + "\""})
	require.NoError(t, err)
	for _, row := range rows.GetDlqMessages() {
		_, err = r.messages.DiscardDlqMessage(ctx, &datav1.DiscardDlqMessageRequest{Name: row.GetName(), Reason: "清理恢复测试"})
		require.NoError(t, err)
	}
}

func (r *dlqRig) deliveryFailure(t *testing.T) {
	// 测试集群没有创建 TIMERS，等待发布失败后仍保留原消息。
	s := dlqSource{"command", "command-timer", "timer.command.retry", mq.CETypeTimerFired}
	r.publish(t, s.event(idgen.New(), []byte{}))
	task, err := r.create(t, s)
	require.NoError(t, err)
	dlqRun(t, dlqWorker(t, r.db.App, r.w.mq, nil).Run)
	failed := r.wait(t, task.GetName(), datav1.DlqReplayTask_STATE_FAILED, 20*time.Second)
	require.Equal(t, int64(1), failed.GetResult().GetUnconfirmedCount())
	require.NotNil(t, failed.GetError())
	require.NotEmpty(t, failed.GetError().GetDetails())
	require.Zero(t, failed.GetResult().GetReplayedCount())
	steps := dlqSource{service: "data", durable: "data-task-dlq-replay"}
	require.Eventually(t, func() bool {
		m, err := r.w.mq.DLQNext(t.Context(), 1, mq.DLQSubject(steps.service, steps.durable))
		return err == nil && m.Header.Get(mq.HeaderDLQDelivered) == "5"
	}, 5*time.Second, 25*time.Millisecond)
	r.discardRemaining(t, s)
	r.discardRemaining(t, steps)
}
