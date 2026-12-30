//go:build integration

package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

type dlqRig struct {
	w        *wiring
	db       *testutil.DB
	users    dlqIdentities
	messages datav1.DlqMessageServiceClient
	tasks    datav1.DlqReplayTaskServiceClient
	exports  datav1.DataExportTaskServiceClient
	push     chan *eventv1.TaskUpdate
}

type dlqIdentities map[string]*principal.Principal

func (a dlqIdentities) VerifyPrincipalToken(_ context.Context, token string) (*principal.Principal, error) {
	p := a[token]
	if p == nil {
		return nil, errors.New("未登记的测试身份")
	}
	return p, nil
}

func (a dlqIdentities) Authorize(_ context.Context, p *principal.Principal, permission string) error {
	if p == a["forbidden"] || !strings.HasPrefix(permission, "data:dlq") && !strings.HasPrefix(permission,
		"data:dataExportTask:") {
		return status.Error(codes.PermissionDenied, "没有死信权限")
	}
	return nil
}

func dlqCaller(t *testing.T, token string) context.Context {
	t.Helper()
	return metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, token)
}

func newDLQRig(t *testing.T) *dlqRig {
	t.Helper()
	return newTaskRig(t, nil)
}

func newTaskRig(t *testing.T, setup func(*wiring, dlqIdentities)) *dlqRig {
	t.Helper()
	ctx := t.Context()
	pg, err := pkgtestutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := testutil.NewDB(t, pg, clock.Real())
	cfg := conf.DefaultConfig()
	cfg.App.Env = app.EnvTest
	cfg.App.Admin.Addr = ""
	cfg.App.Shutdown.DrainDelay = 0
	nc, err := tcnats.Run(ctx, pkgtestutil.NATSImage, testcontainers.WithCmd("-js"), pkgtestutil.NATSReady())
	testcontainers.CleanupContainer(t, nc)
	require.NoError(t, err)
	url, err := nc.ConnectionString(ctx)
	require.NoError(t, err)
	cfg.NATS.Servers = []string{url}
	cfg.Leader = leader.Config{Bucket: "dlq_it", TTL: time.Second}
	cfg.Pagination.Key = strings.Repeat("k", 32)
	a, err := app.New(ctx, cfg.App, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, a.Close(context.Background())) })
	conn, err := mq.Connect(ctx, cfg.NATS, mq.WithLogger(slog.New(slog.DiscardHandler)), mq.WithRegisterer(a.Metrics()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	o := mq.StreamOptions{}
	require.NoError(t, mq.EnsureStreams(ctx, conn.JetStream(),
		mq.DLQStream(o), mq.TasksStream(o), mq.EventsStream(0, o), mq.ScriptRetryStream(o), mq.AuditStream(o)))
	_, err = conn.JetStream().CreateOrUpdateConsumer(ctx, mq.PartitionStreamName(mq.StreamEvents, 0),
		jetstream.ConsumerConfig{Durable: "device-status", FilterSubject: "iot.evt.*.status.>", AckPolicy: jetstream.AckExplicitPolicy})
	require.NoError(t, err)

	users := dlqIdentities{}
	for _, token := range []string{"owner", "peer", "all", "app", "service", "ordinary", "delegated", "forbidden"} {
		users[token] = &principal.Principal{
			Type: principal.TypeUser, ID: idgen.New().String(), TenantID: audit.PlatformTenantID, DataScope: principal.ScopeSelf,
		}
	}
	users["all"].DataScope = principal.ScopeAll
	users["app"].Type = principal.TypeApp
	users["service"].Type = principal.TypeService
	users["ordinary"].TenantID = idgen.New().String()
	users["delegated"].HomeTenantID = audit.PlatformTenantID
	users["delegated"].TenantID = users["ordinary"].TenantID
	users["delegated"].PlatformAdmin = true
	srv, err := grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{
		Logger: a.Logger(), Verifier: users, Authorizer: users, Domain: "data.iot",
	})
	require.NoError(t, err)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "data", Clock: a.Clock()})
	recorder, err := audit.NewRecorder("data", writer, audit.WithClock(a.Clock()))
	require.NoError(t, err)
	w := &wiring{
		app: a, cfg: &cfg, identity: "dlq-it", db: d.App, platform: d.Platform, grpc: srv, mq: conn,
		publisher: mq.NewPublisher(conn, mq.PublisherOptions{Service: "data"}), writer: writer, audit: recorder,
	}
	if setup != nil {
		setup(w, users)
	}
	require.NoError(t, registerDLQ(ctx, w))
	r := &dlqRig{w: w, db: d, users: users, push: make(chan *eventv1.TaskUpdate, 256)}
	r.connect(t)
	return r
}

func (r *dlqRig) connect(t *testing.T) {
	t.Helper()
	ln := bufconn.Listen(4 << 20)
	dlqRun(t, func(ctx context.Context) error { return r.w.grpc.Serve(ctx, ln) })
	cc, err := grpc.NewClient("passthrough:///dlq",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cc.Close()) })
	r.exports = datav1.NewDataExportTaskServiceClient(cc)
	r.messages = datav1.NewDlqMessageServiceClient(cc)
	r.tasks = datav1.NewDlqReplayTaskServiceClient(cc)
	tenant := uuid.MustParse(audit.PlatformTenantID)
	sub, err := r.w.mq.Subscribe(t.Context(), mq.RealtimeSubject(tenant, "task"), mq.SubscribeOptions{},
		func(_ context.Context, m *mq.Message) {
			update := &eventv1.TaskUpdate{}
			if err := m.Unmarshal(update); err != nil {
				t.Errorf("无法解码推送: %v", err)
				return
			}
			r.push <- update
		})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sub.Unsubscribe()) })
	require.NoError(t, r.w.mq.Flush(t.Context()))
}

func dlqRun(t *testing.T, run func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("组件提前退出: %v", err)
		}
	})
}

func (r *dlqRig) relay(t *testing.T) {
	t.Helper()
	elector, err := r.w.elector(t.Context(), "outbox.data")
	require.NoError(t, err)
	relay, err := outbox.NewRelay(r.db.App.Gorm(), r.w.publisher, elector, "data",
		outbox.RelayConfig{PollInterval: 10 * time.Millisecond, MaxIdleInterval: 50 * time.Millisecond},
		outbox.WithLogger(r.w.app.Logger()))
	require.NoError(t, err)
	dlqRun(t, relay.Run)
}

type dlqSource struct {
	service, durable, target, eventType string
}

func (s dlqSource) name() string { return "dlqConsumers/" + s.service + "." + s.durable }
func (s dlqSource) event(tenant uuid.UUID, body []byte) mq.Event {
	return mq.Event{
		Subject: mq.DLQSubject(s.service, s.durable), Type: s.eventType, Tenant: tenant, Data: body, Source: mq.SourceOf(s.service),
		ID: idgen.New(),
		Header: nats.Header{
			mq.HeaderDLQStream: {"SOURCE"}, mq.HeaderDLQSequence: {"5"}, mq.HeaderDLQDelivered: {"8"},
			mq.HeaderDLQConsumer: {s.durable}, mq.HeaderDLQSubject: {s.target}, mq.HeaderDLQReason: {"permanent:INVALID"},
		},
	}
}

func dlqSources() []dlqSource {
	return []dlqSource{
		{"device", "device-status", "iot.evt.0.status.t.p", mq.CETypeStatusChanged},
		{"iam", "iam-audit", "audit.device.device.updated", audit.CEType},
		{"processor", "processor-script-p2", "iot.scriptretry.p2.sim", mq.CETypeUplinkReceived},
	}
}

func (r *dlqRig) publish(t *testing.T, ev mq.Event) string {
	t.Helper()
	ack, err := r.w.publisher.Publish(t.Context(), ev)
	require.NoError(t, err)
	return "dlqMessages/" + strconv.FormatUint(ack.Sequence, 10)
}

func (r *dlqRig) create(t *testing.T, s dlqSource) (*datav1.DlqReplayTask, error) {
	t.Helper()
	return r.tasks.CreateDlqReplayTask(dlqCaller(t, "owner"), &datav1.CreateDlqReplayTaskRequest{
		DlqReplayTask: &datav1.DlqReplayTask{Consumer: s.name()},
	})
}

func dlqReason(t *testing.T, err error, reason string) map[string]string {
	t.Helper()
	require.Error(t, err)
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			require.Equal(t, reason, info.GetReason(), err)
			return info.GetMetadata()
		}
	}
	t.Fatalf("缺少 ErrorInfo: %v", err)
	return nil
}

func (r *dlqRig) wait(t *testing.T, name string, state datav1.DlqReplayTask_State, timeout time.Duration) *datav1.DlqReplayTask {
	t.Helper()
	var task *datav1.DlqReplayTask
	require.Eventually(t, func() bool {
		current, err := r.tasks.GetDlqReplayTask(dlqCaller(t, "owner"), &datav1.GetDlqReplayTaskRequest{Name: name})
		if err != nil {
			return false
		}
		task = current
		return task.GetState() == state || task.GetState() == datav1.DlqReplayTask_STATE_FAILED
	}, timeout, 50*time.Millisecond, "等待任务 %s 状态变化", name)
	require.Equal(t, state, task.GetState(), task)
	return task
}

func TestIntegrationDLQ(t *testing.T) {
	if os.Getenv(dlqWorkerFlag) == "1" {
		dlqVictim(t)
		return
	}
	r := newDLQRig(t)
	t.Run("主体与权限码", r.access)
	t.Run("单条查看重放丢弃与失败审计", r.single)
	t.Run("PubAck超时的失败审计", r.ackTimeout)
	t.Run("审计写入失败不执行动作", r.auditUnavailable)
	t.Run("并发任务配额与可见范围", r.quota)
	r.relay(t)
	t.Run("中断与取消", r.recovery)
	dlqRun(t, r.w.app.Run)
	t.Run("批量重放和实时资源名", r.batch)
	t.Run("批量过滤与审计归属", r.batchAudit)
	t.Run("一万条五分钟内完成", r.volume)
}

func (r *dlqRig) access(t *testing.T) {
	// 使用合法格式的资源名，不授权主体在对象查找之前即被拒绝，不能根据返回结果探测对象是否存在。
	const name = "dlqMessages/1"
	task := "dlqReplayTasks/" + idgen.NewString()
	for _, token := range []string{"app", "service", "ordinary", "delegated", "forbidden"} {
		ctx := dlqCaller(t, token)
		denied := func(method string, err error) {
			t.Helper()
			require.Equal(t, codes.PermissionDenied, status.Code(err), "%s %s: %v", token, method, err)
		}
		_, err := r.messages.ListDlqConsumers(ctx, &datav1.ListDlqConsumersRequest{})
		denied("ListDlqConsumers", err)
		_, err = r.messages.ListDlqMessages(ctx, &datav1.ListDlqMessagesRequest{})
		denied("ListDlqMessages", err)
		_, err = r.messages.GetDlqMessage(ctx, &datav1.GetDlqMessageRequest{Name: name})
		denied("GetDlqMessage", err)
		_, err = r.messages.ReplayDlqMessage(ctx, &datav1.ReplayDlqMessageRequest{Name: name})
		denied("ReplayDlqMessage", err)
		_, err = r.messages.DiscardDlqMessage(ctx, &datav1.DiscardDlqMessageRequest{Name: name, Reason: "权限验证"})
		denied("DiscardDlqMessage", err)
		_, err = r.tasks.CreateDlqReplayTask(ctx, &datav1.CreateDlqReplayTaskRequest{
			DlqReplayTask: &datav1.DlqReplayTask{Consumer: "dlqConsumers/device.device-status"},
		})
		denied("CreateDlqReplayTask", err)
		_, err = r.tasks.GetDlqReplayTask(ctx, &datav1.GetDlqReplayTaskRequest{Name: task})
		denied("GetDlqReplayTask", err)
		_, err = r.tasks.ListDlqReplayTasks(ctx, &datav1.ListDlqReplayTasksRequest{})
		denied("ListDlqReplayTasks", err)
		_, err = r.tasks.CancelDlqReplayTask(ctx, &datav1.CancelDlqReplayTaskRequest{Name: task})
		denied("CancelDlqReplayTask", err)
	}
}

func (r *dlqRig) single(t *testing.T) {
	ctx := dlqCaller(t, "owner")
	tenant := idgen.New()
	sources := dlqSources()
	for _, s := range sources {
		ev := s.event(tenant, []byte{})
		name := r.publish(t, ev)
		row, err := r.messages.GetDlqMessage(ctx, &datav1.GetDlqMessageRequest{Name: name})
		require.NoError(t, err)
		require.True(t, row.GetReplayable())
		require.Equal(t, "tenants/"+tenant.String(), row.GetTenant())
		require.Equal(t, ev.ID.String(), row.GetMid())
		require.Equal(t, "SOURCE/5", row.GetOrigin())
		require.JSONEq(t, "{}", row.GetPayloadJson())
		result, err := r.messages.ReplayDlqMessage(ctx, &datav1.ReplayDlqMessageRequest{Name: name})
		require.NoError(t, err)
		require.Equal(t, int32(1), result.GetReplayCount())
		require.False(t, result.GetDuplicate())
		_, err = r.messages.ReplayDlqMessage(ctx, &datav1.ReplayDlqMessageRequest{Name: name})
		require.Equal(t, name, dlqReason(t, err, "DLQ_MESSAGE_NOT_FOUND")["dlq_message"])
	}

	// 原 subject 被篡改的死信仍可查看和丢弃。未知 protobuf 类型只能读取 64 KiB。
	ev := sources[0].event(tenant, make([]byte, 70<<10))
	ev.Type = "iot.device.unknown.event.v1"
	ev.Header.Set(mq.HeaderDLQSubject, "audit.iam.user.created")
	bad := r.publish(t, ev)
	_, err := r.messages.ReplayDlqMessage(ctx, &datav1.ReplayDlqMessageRequest{Name: bad})
	require.Equal(t, "subject_mismatch", dlqReason(t, err, "DLQ_MESSAGE_NOT_REPLAYABLE")["rule"])
	view, err := r.messages.GetDlqMessage(ctx, &datav1.GetDlqMessageRequest{Name: bad})
	require.NoError(t, err)
	require.False(t, view.GetReplayable())
	require.Len(t, view.GetPayload(), 64<<10)
	failedSource := dlqSource{"command", "command-timer", "timer.command.retry", mq.CETypeTimerFired}
	broken := r.publish(t, failedSource.event(tenant, []byte{0xff}))
	_, err = r.messages.ReplayDlqMessage(ctx, &datav1.ReplayDlqMessageRequest{Name: broken})
	dlqReason(t, err, "UNAVAILABLE")
	var auditRows []struct{ Payload []byte }
	err = r.db.Migrator.Gorm().WithContext(ctx).Raw(
		"SELECT payload FROM mq_outbox WHERE tenant_id=? AND subject=?", tenant,
		mq.AuditSubject("data", "dlq_message", "replay_failed")).Scan(&auditRows).Error
	require.NoError(t, err)
	require.Len(t, auditRows, 2)
	reasons := make(map[string]string)
	for _, row := range auditRows {
		record := &eventv1.AuditRecord{}
		require.NoError(t, proto.Unmarshal(row.Payload, record))
		require.Equal(t, eventv1.AuditRecord_RESULT_FAILED, record.GetResult())
		require.Equal(t, tenant.String(), record.GetTenantId())
		require.Equal(t, r.users["owner"].ID, record.GetActor().GetId())
		reasons[record.GetResourceName()] = record.GetErrorReason()
	}
	require.Equal(t, map[string]string{bad: "DLQ_MESSAGE_NOT_REPLAYABLE", broken: "UNAVAILABLE"}, reasons)

	r.page(t, bad, broken)
	for _, name := range []string{bad, broken} {
		_, err := r.messages.DiscardDlqMessage(ctx, &datav1.DiscardDlqMessageRequest{Name: name, Reason: "测试结束"})
		require.NoError(t, err)
	}
}

func (r *dlqRig) page(t *testing.T, first, second string) {
	ctx := dlqCaller(t, "owner")
	consumers, err := r.messages.ListDlqConsumers(ctx, &datav1.ListDlqConsumersRequest{})
	require.NoError(t, err)
	require.Len(t, consumers.GetDlqConsumers(), 2)
	require.Equal(t, "command", consumers.GetDlqConsumers()[0].GetService())
	page, err := r.messages.ListDlqMessages(ctx, &datav1.ListDlqMessagesRequest{PageSize: 1})
	require.NoError(t, err)
	require.Len(t, page.GetDlqMessages(), 1)
	require.Equal(t, first, page.GetDlqMessages()[0].GetName())
	require.Empty(t, page.GetDlqMessages()[0].GetPayload())
	require.NotEmpty(t, page.GetNextPageToken())
	filter := "consumer = \"dlqConsumers/command.command-timer\""
	_, err = r.messages.ListDlqMessages(ctx, &datav1.ListDlqMessagesRequest{PageToken: page.GetNextPageToken(), Filter: filter})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	last, err := r.messages.ListDlqMessages(ctx, &datav1.ListDlqMessagesRequest{PageToken: page.GetNextPageToken()})
	require.NoError(t, err)
	require.Empty(t, last.GetNextPageToken())
	require.Equal(t, second, last.GetDlqMessages()[0].GetName())
	filtered, err := r.messages.ListDlqMessages(ctx, &datav1.ListDlqMessagesRequest{Filter: filter})
	require.NoError(t, err)
	require.Len(t, filtered.GetDlqMessages(), 1)
	require.Equal(t, second, filtered.GetDlqMessages()[0].GetName())
}

func (r *dlqRig) quota(t *testing.T) {
	s := dlqSources()[0]
	_, err := r.create(t, s)
	dlqReason(t, err, "DLQ_MESSAGE_NOT_FOUND")
	name := r.publish(t, s.event(idgen.New(), []byte{0x08, 0x01}))
	type created struct {
		task *datav1.DlqReplayTask
		err  error
	}
	results := make([]created, 8)
	var wg sync.WaitGroup
	for i := range results {
		wg.Go(func() { results[i].task, results[i].err = r.create(t, s) })
	}
	wg.Wait()
	var names []string
	for _, result := range results {
		if result.err != nil {
			md := dlqReason(t, result.err, "QUOTA_EXCEEDED")
			require.Equal(t, "active_dlq_replay_tasks", md["quota"])
		} else {
			names = append(names, result.task.GetName())
			require.Equal(t, datav1.DlqReplayTask_STATE_QUEUED, result.task.GetState())
		}
	}
	require.Len(t, names, 3)
	get := &datav1.GetDlqReplayTaskRequest{Name: names[0]}
	_, err = r.tasks.GetDlqReplayTask(dlqCaller(t, "peer"), get)
	require.Equal(t, names[0], dlqReason(t, err, "DLQ_REPLAY_TASK_NOT_FOUND")["dlq_replay_task"])
	_, err = r.tasks.CancelDlqReplayTask(dlqCaller(t, "peer"), &datav1.CancelDlqReplayTaskRequest{Name: names[0]})
	dlqReason(t, err, "DLQ_REPLAY_TASK_NOT_FOUND")
	_, err = r.tasks.GetDlqReplayTask(dlqCaller(t, "all"), get)
	require.NoError(t, err)
	list := &datav1.ListDlqReplayTasksRequest{
		PageSize: 2, Filter: fmt.Sprintf("state = STATE_QUEUED AND consumer = %q AND create_time > \"2020-01-01T00:00:00Z\"", s.name()),
	}
	page, err := r.tasks.ListDlqReplayTasks(dlqCaller(t, "peer"), list)
	require.NoError(t, err)
	require.Zero(t, page.GetTotalSize())
	page, err = r.tasks.ListDlqReplayTasks(dlqCaller(t, "owner"), list)
	require.NoError(t, err)
	require.Equal(t, int32(3), page.GetTotalSize())
	require.Len(t, page.GetDlqReplayTasks(), 2)
	list.PageToken = page.GetNextPageToken()
	page, err = r.tasks.ListDlqReplayTasks(dlqCaller(t, "owner"), list)
	require.NoError(t, err)
	require.Len(t, page.GetDlqReplayTasks(), 1)
	for _, taskName := range names {
		for range 2 {
			got, err := r.tasks.CancelDlqReplayTask(dlqCaller(t, "all"), &datav1.CancelDlqReplayTaskRequest{Name: taskName})
			require.NoError(t, err)
			require.Equal(t, datav1.DlqReplayTask_STATE_CANCELED, got.GetState())
		}
	}
	var n int64
	err = r.db.Migrator.Gorm().WithContext(t.Context()).Table("mq_outbox").
		Where("subject=?", mq.AuditSubject("data", "dlq_replay_task", "canceled")).Count(&n).Error
	require.NoError(t, err)
	require.Equal(t, int64(3), n)
	_, err = r.messages.DiscardDlqMessage(dlqCaller(t, "owner"), &datav1.DiscardDlqMessageRequest{Name: name, Reason: "配额测试"})
	require.NoError(t, err)
}

func (r *dlqRig) batch(t *testing.T) {
	ctx := dlqCaller(t, "owner")
	for _, s := range dlqSources() {
		r.publish(t, s.event(idgen.New(), []byte{0x08, 0x01}))
		r.publish(t, s.event(uuid.Nil, []byte{}))
		task, err := r.create(t, s)
		require.NoError(t, err)
		late := r.publish(t, s.event(uuid.Nil, []byte{}))
		done := r.wait(t, task.GetName(), datav1.DlqReplayTask_STATE_SUCCEEDED, 20*time.Second)
		require.Equal(t, int64(2), done.GetResult().GetReplayedCount())
		require.Equal(t, int64(2), done.GetResult().GetTotalCount())
		require.Equal(t, int32(100), done.GetProgressPercent())
		require.Eventually(t, func() bool {
			select {
			case update := <-r.push:
				return update.GetName() == done.GetName() && update.GetKind() == "dlq_replay" &&
					update.GetState() == eventv1.TaskUpdate_STATE_SUCCEEDED
			default:
				return false
			}
		}, 5*time.Second, 5*time.Millisecond)
		_, err = r.tasks.CancelDlqReplayTask(ctx, &datav1.CancelDlqReplayTaskRequest{Name: task.GetName()})
		require.Equal(t, "STATE_SUCCEEDED", dlqReason(t, err, "DLQ_REPLAY_TASK_FINISHED")["state"])
		rows, err := r.messages.ListDlqMessages(ctx, &datav1.ListDlqMessagesRequest{})
		require.NoError(t, err)
		require.Len(t, rows.GetDlqMessages(), 1)
		require.Equal(t, late, rows.GetDlqMessages()[0].GetName())
		_, err = r.messages.DiscardDlqMessage(ctx, &datav1.DiscardDlqMessageRequest{Name: late, Reason: "上界外消息"})
		require.NoError(t, err)
	}
}

type scriptReplay struct {
	tenant uuid.UUID
	body   [2]byte
}

func (s dlqSource) scriptEvent(tenant uuid.UUID, pending map[string]scriptReplay) mq.Event {
	// 旧版重放路径透传原始字节。保持两字节的负载，让相邻消息的正文可以区分。
	want := scriptReplay{tenant: tenant, body: [2]byte{8, byte(len(pending)%127 + 1)}}
	ev := s.event(tenant, want.body[:])
	pending[ev.ID.String()] = want
	return ev
}

// 重放完成后只拉取本场景的 subject，不确认消息，以免从 WorkQueue 中删除已写入的记录。
func (r *dlqRig) checkScriptReplays(t *testing.T, s dlqSource, pending map[string]scriptReplay) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	js := r.w.mq.JetStream()
	name := "verify-" + idgen.NewString()
	c, err := js.CreateConsumer(ctx, mq.StreamScriptRetry, jetstream.ConsumerConfig{
		Name: name, FilterSubject: s.target, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: time.Minute, InactiveThreshold: time.Minute, MaxAckPending: len(pending),
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer stop()
		require.NoError(t, js.DeleteConsumer(cleanup, mq.StreamScriptRetry, name))
	})
	for len(pending) > 0 {
		before := len(pending)
		size := min(1000, before)
		batch, err := c.Fetch(size, jetstream.FetchContext(ctx))
		require.NoError(t, err)
		for msg := range batch.Messages() {
			h := msg.Headers()
			mid := h.Get(mq.HeaderID)
			want, ok := pending[mid]
			require.True(t, ok, "重复或未知的 MID %q", mid)
			require.Equal(t, s.target, msg.Subject(), mid)
			require.Equal(t, []string{mid}, h[mq.HeaderID])
			require.Equal(t, []string{want.tenant.String()}, h[mq.HeaderTenant], mid)
			require.Equal(t, []string{mid + "-r1"}, h[mq.HeaderMsgID])
			require.Equal(t, []string{"1"}, h[mq.HeaderReplay], mid)
			require.Equal(t, want.body[:], msg.Data(), mid)
			delete(pending, mid)
		}
		require.NoError(t, batch.Error())
		require.Equal(t, size, before-len(pending), "剩余 %d 条未核对", len(pending))
	}
}

// volume 验证 G10。计时只覆盖任务创建到重放完成。
func (r *dlqRig) volume(t *testing.T) {
	s := dlqSource{"processor", "processor-script-bulk", "iot.scriptretry.bulk", mq.CETypeUplinkReceived}
	const count = 10_000
	tenants := []uuid.UUID{idgen.New(), idgen.New()}
	pending := make(map[string]scriptReplay, count)
	ctx := t.Context()
	for range count / 100 {
		events := make([]mq.Event, 100)
		for i := range events {
			events[i] = s.scriptEvent(tenants[i%len(tenants)], pending)
		}
		_, err := r.w.publisher.PublishBatch(ctx, events)
		require.NoError(t, err)
	}
	require.Equal(t, count, len(pending))
	start := r.w.app.Clock().Now()
	task, err := r.create(t, s)
	require.NoError(t, err)
	done := r.wait(t, task.GetName(), datav1.DlqReplayTask_STATE_SUCCEEDED, 5*time.Minute)
	elapsed := r.w.app.Clock().Since(start)
	t.Logf("重放一万条用时 %s", elapsed)
	require.Less(t, elapsed, 5*time.Minute)
	require.Equal(t, int64(count), done.GetResult().GetReplayedCount())
	require.Equal(t, int64(count), done.GetResult().GetTotalCount())
	stats, err := r.w.mq.DLQStats(ctx, mq.DLQSubject(s.service, s.durable))
	require.NoError(t, err)
	require.Empty(t, stats.Subjects)
	target, err := r.w.mq.JetStream().Stream(ctx, mq.StreamScriptRetry)
	require.NoError(t, err)
	info, err := target.Info(ctx, jetstream.WithSubjectFilter(s.target))
	require.NoError(t, err)
	require.Equal(t, uint64(count), info.State.Subjects[s.target])
	last, err := target.GetLastMsgForSubject(ctx, s.target)
	require.NoError(t, err)
	require.Equal(t, last.Header.Get(mq.HeaderID)+"-r1", last.Header.Get(mq.HeaderMsgID))
	require.Equal(t, "1", last.Header.Get(mq.HeaderReplay))
	verify := r.w.app.Clock().Now()
	r.checkScriptReplays(t, s, pending)
	t.Logf("一万条逐条验数用时 %s", r.w.app.Clock().Since(verify))
}

// 目标有 core 订阅，没有持久化应答，用于验证 PubAck 未知时的审计。
func (r *dlqRig) ackTimeout(t *testing.T) {
	ctx := dlqCaller(t, "owner")
	s := dlqSource{"command", "command-timer", "timer.command.timeout", mq.CETypeTimerFired}
	tenant := idgen.New()
	name := r.publish(t, s.event(tenant, []byte{0x08, 0x01}))
	sub, err := r.w.mq.Subscribe(ctx, s.target, mq.SubscribeOptions{}, func(context.Context, *mq.Message) {})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sub.Unsubscribe()) })
	require.NoError(t, r.w.mq.Flush(ctx))
	_, err = r.messages.ReplayDlqMessage(ctx, &datav1.ReplayDlqMessageRequest{Name: name})
	dlqReason(t, err, "UNAVAILABLE")
	var rows []struct{ Payload []byte }
	err = r.db.Migrator.Gorm().WithContext(ctx).Raw(
		"SELECT payload FROM mq_outbox WHERE tenant_id=? AND subject=?", tenant,
		mq.AuditSubject("data", "dlq_message", "replay_failed")).Scan(&rows).Error
	require.NoError(t, err)
	require.Len(t, rows, 1)
	record := &eventv1.AuditRecord{}
	require.NoError(t, proto.Unmarshal(rows[0].Payload, record))
	require.Equal(t, eventv1.AuditRecord_RESULT_FAILED, record.GetResult())
	require.Equal(t, "TIMEOUT", record.GetErrorReason())
	_, err = r.messages.DiscardDlqMessage(ctx, &datav1.DiscardDlqMessageRequest{Name: name, Reason: "超时测试结束"})
	require.NoError(t, err)
}

func (r *dlqRig) auditUnavailable(t *testing.T) {
	ctx := dlqCaller(t, "owner")
	s := dlqSource{"processor", "processor-script-audit", "iot.scriptretry.audit", mq.CETypeUplinkReceived}
	name := r.publish(t, s.event(idgen.New(), []byte{}))
	// 只拦截当前隔离测试库的新增审计记录。
	tx := r.db.Migrator.Gorm().WithContext(ctx)
	require.NoError(t, tx.Exec(`ALTER TABLE mq_outbox ADD CONSTRAINT no_new_audit
		CHECK (subject NOT LIKE 'audit.data.%') NOT VALID`).Error)
	_, err := r.messages.GetDlqMessage(ctx, &datav1.GetDlqMessageRequest{Name: name})
	dlqReason(t, err, "UNAVAILABLE")
	_, err = r.messages.ReplayDlqMessage(ctx, &datav1.ReplayDlqMessageRequest{Name: name})
	dlqReason(t, err, "UNAVAILABLE")
	_, err = r.messages.DiscardDlqMessage(ctx, &datav1.DiscardDlqMessageRequest{Name: name, Reason: "审计失败"})
	dlqReason(t, err, "UNAVAILABLE")
	_, err = r.create(t, s)
	dlqReason(t, err, "UNAVAILABLE")
	require.NoError(t, tx.Exec("ALTER TABLE mq_outbox DROP CONSTRAINT no_new_audit").Error)
	r.assertRemaining(t, s, 1, 0)
	var count int64
	require.NoError(t, r.db.App.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(ctx context.Context) error {
		usage, ok := r.db.App.Tx(ctx)
		if !ok {
			return errors.New("缺少配额查询事务")
		}
		return usage.Table("data_tenant_usage").Where("tenant_id=?", audit.PlatformTenantID).Count(&count).Error
	}, db.ReadOnly()))
	require.Zero(t, count, "首个创建事务回滚后，配额行也应回滚")
}

func (r *dlqRig) batchAudit(t *testing.T) {
	ctx := dlqCaller(t, "owner")
	s := dlqSource{"processor", "processor-script-group", "iot.scriptretry.group", mq.CETypeUplinkReceived}
	tenant := idgen.New()
	old := r.publish(t, s.event(tenant, []byte{}))
	before, err := r.messages.GetDlqMessage(ctx, &datav1.GetDlqMessageRequest{Name: old})
	require.NoError(t, err)
	start := before.GetCreateTime().AsTime().Add(time.Nanosecond)
	invalid := s.event(tenant, []byte{})
	invalid.Header.Set(mq.HeaderDLQSubject, "iot.scriptretry.foreign")
	rejected := r.publish(t, invalid)
	r.publish(t, s.event(tenant, []byte{}))
	r.publish(t, s.event(tenant, []byte{}))
	r.publish(t, s.event(uuid.Nil, []byte{}))
	created, err := r.tasks.CreateDlqReplayTask(ctx, &datav1.CreateDlqReplayTaskRequest{
		DlqReplayTask: &datav1.DlqReplayTask{Consumer: s.name(), MessageStartTime: timestamppb.New(start)},
	})
	require.NoError(t, err)
	done := r.wait(t, created.GetName(), datav1.DlqReplayTask_STATE_SUCCEEDED, 15*time.Second)
	result := done.GetResult()
	require.Equal(t, int64(5), result.GetTotalCount())
	require.Equal(t, int64(3), result.GetReplayedCount())
	require.Equal(t, int64(1), result.GetSkippedCount())
	require.Equal(t, int64(1), result.GetRejectedCount())
	require.Equal(t, []string{rejected}, result.GetRejectedMessages())
	r.assertRemaining(t, s, 2, 3)
	stream, err := r.w.mq.JetStream().Stream(ctx, mq.StreamAudit)
	require.NoError(t, err)
	filter := jetstream.WithGetMsgSubject(mq.AuditSubject("data", "dlq_message", "batch_replay_requested"))
	groups := map[string]int{}
	// 此时用于推进任务的 outbox 记录已经发布，最终状态意味着上一步的审计也已被 relay 取到。
	next := uint64(1)
	require.Eventually(t, func() bool {
		m, err := stream.GetMsg(ctx, next, filter)
		if err != nil {
			return false
		}
		next = m.Sequence + 1
		rec := &eventv1.AuditRecord{}
		if proto.Unmarshal(m.Data, rec) != nil {
			return false
		}
		meta := rec.GetNewValue().GetFields()
		if meta["task"].GetStringValue() != done.GetName() {
			return false
		}
		if rec.GetActor().GetId() != r.users["owner"].ID || meta["step"].GetStringValue() != "1" {
			return false
		}
		groups[rec.GetTenantId()] = len(meta["items"].GetListValue().GetValues())
		return len(groups) == 2
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, map[string]int{tenant.String(): 2, audit.PlatformTenantID: 1}, groups)
}
