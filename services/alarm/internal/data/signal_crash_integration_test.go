//go:build integration

package data_test

import (
	"context"
	"net"
	"os"
	"strconv"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rollout"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
	"github.com/linxin2429/Starling/services/alarm/internal/data"
	"github.com/linxin2429/Starling/services/alarm/internal/service"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

const alarmCrashAfterCommit = "alarm.apply.committed_before_response"

type alarmCrashConfig struct {
	DSN, Password, Tenant string
	Now                   time.Time
}

type alarmCommitProof struct {
	Tenant, Request, Action string
	Response                []byte
	WithinDeadline          bool
}

// TestAlarmSignalCrashChild 仅打开父进程创建的测试库。收到唯一一次 RPC 后停在提交与回包之间。
func TestAlarmSignalCrashChild(t *testing.T) {
	cfg := pkgtest.CrashInput[alarmCrashConfig](t)
	f := testutil.New()
	f.Clock.Advance(cfg.Now.Sub(f.Clock.Now()))
	f.User.TenantID = cfg.Tenant
	gate, err := (rollout.Config{Internal: cfg.Tenant}).Compile("test")
	require.NoError(t, err)
	f.Engine.Gate = gate
	app, err := db.Open(t.Context(), testutil.Config(cfg.DSN, cfg.Password, nil), db.WithClock(f.Clock))
	require.NoError(t, err)
	defer app.Close()
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "alarm", Clock: f.Clock, IDs: idgen.V7{}})
	recorder, err := audit.NewRecorder("alarm", writer, audit.WithClock(f.Clock))
	require.NoError(t, err)
	f.Engine.Store = &data.Repository{App: app, Clock: f.Clock, Writer: writer, Audit: recorder}

	server, lis := alarmCrashServer(t, f.Engine, true)
	pkgtest.CrashReady(lis.Addr().String())
	require.NoError(t, server.Serve(lis))
}

// 仅在本机临时端口提供内部 gRPC 方法，以测试主体模拟已认证的 rule。子进程在 RPC
// 正常返回之后截住应答，服务端的业务事务已结束。接管副本没有该断点。
func alarmCrashServer(t *testing.T, engine *biz.Engine, interrupt bool) (*grpc.Server, net.Listener) {
	t.Helper()
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any,
		info *grpc.UnaryServerInfo, next grpc.UnaryHandler,
	) (any, error) {
		ctx = principal.WithPrincipal(ctx, &principal.Principal{Type: principal.TypeService, ID: "rule"})
		response, err := next(ctx, req)
		if err != nil || !interrupt || info.FullMethod != alarmv1.InternalService_ApplySignal_FullMethodName {
			return response, err
		}
		in := req.(*alarmv1.ApplySignalRequest)
		body, err := proto.Marshal(response.(*alarmv1.ApplySignalResponse))
		if err != nil {
			return nil, err
		}
		deadline, ok := ctx.Deadline()
		pkgtest.CrashPoint(alarmCrashAfterCommit, alarmCommitProof{
			Tenant: in.GetTenantId(), Action: in.GetSignal().GetActionId(), Request: in.GetRequestId(),
			Response: body, WithinDeadline: ok && clock.Real().Now().Before(deadline) && ctx.Err() == nil,
		})
		return response, nil
	}))
	alarmv1.RegisterInternalServiceServer(server, &service.Server{Engine: engine, SignalBytes: 16 << 10})
	return server, lis
}

func alarmCrashClient(t *testing.T, address string) alarmv1.InternalServiceClient {
	t.Helper()
	host, _, err := net.SplitHostPort(address)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1", host)
	conn, err := grpc.NewClient("passthrough:///"+address,
		grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithNoProxy(), grpc.WithDisableRetry())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return alarmv1.NewInternalServiceClient(conn)
}

// TestAlarmSignalCrash 三轮分别创建独立库、租户、策略、设备、请求和动作。
func TestAlarmSignalCrash(t *testing.T) {
	pg, err := pkgtest.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	for round := 1; round <= 3; round++ {
		t.Run(strconv.Itoa(round), func(t *testing.T) { testAlarmSignalCrash(t, pg) })
	}
}

func testAlarmSignalCrash(t *testing.T, pg *pkgtest.Postgres) {
	t.Helper()
	f, r, pools := setupPools(t, pg)
	policy := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	signal := f.Signal(policy, 1, biz.Raise)
	req := &alarmv1.ApplySignalRequest{
		TenantId: signal.TenantID, RequestId: uuid.NewV4().String(), Signal: contract.Signal(signal),
	}
	proc := pkgtest.StartCrash(t, "TestAlarmSignalCrashChild", alarmCrashAfterCommit, alarmCrashConfig{
		DSN: pools.Database.AppDSN, Password: pools.Database.Password, Tenant: signal.TenantID, Now: f.Clock.Now(),
	})
	var address string
	proc.Ready(t, &address)
	client := alarmCrashClient(t, address)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	response, err := client.ApplySignal(ctx, req)
	require.Equal(t, codes.DeadlineExceeded, status.Code(err), "%v", err)
	require.Nil(t, response)

	var proof alarmCommitProof
	proc.Wait(t, &proof)
	require.True(t, proof.WithinDeadline)
	require.Equal(t, req.GetRequestId(), proof.Request)
	require.Equal(t, signal.TenantID, proof.Tenant)
	require.Equal(t, signal.ActionID, proof.Action)
	var committed alarmv1.ApplySignalResponse
	require.NoError(t, proto.Unmarshal(proof.Response, &committed))
	require.Equal(t, alarmv1.SignalOutcome_SIGNAL_OUTCOME_APPLIED, committed.GetOutcome())
	require.Equal(t, biz.Raised, committed.GetReason())
	require.True(t, biz.IsID(committed.GetAlarmId()))
	require.Equal(t, int64(1), committed.GetRevision())
	require.Equal(t, int64(1), committed.GetCurrentSeq())
	require.False(t, committed.GetReviewRequired())
	// 另一进程的独立连接在 SIGKILL 之前就能读到全部已提交事实，且派发任务尚未运行。
	before := inspectAlarmCrash(t, r, req, committed.GetAlarmId())
	before.check(t, 1, false, 0)
	t.Logf("ApplySignal 客户端 DeadlineExceeded，提交已可见，request_id=%s，变更事件 %s，待派发候选 %s",
		proof.Request, before.ChangeID, before.CandidateID)
	proc.Kill(t)

	server, lis := alarmCrashServer(t, f.Engine, false)
	var replica errgroup.Group
	replica.Go(func() error { return server.Serve(lis) })
	t.Cleanup(func() {
		server.Stop()
		require.NoError(t, replica.Wait())
	})
	peer := alarmCrashClient(t, lis.Addr().String())
	takeoverAlarmCrash(t, f, r, peer, req, &committed, before)
	t.Logf("副本 PID=%d 接管 action_id=%s alarm_id=%s，原动作命中 1 次", os.Getpid(), signal.ActionID, committed.GetAlarmId())
}

func takeoverAlarmCrash(t *testing.T, f *testutil.Fixture, r *data.Repository, peer alarmv1.InternalServiceClient,
	req *alarmv1.ApplySignalRequest, committed *alarmv1.ApplySignalResponse, before alarmCrashFacts,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	result, err := peer.GetSignalResult(ctx, &alarmv1.GetSignalResultRequest{
		TenantId: req.GetTenantId(), ActionId: req.GetSignal().GetActionId(),
	})
	require.NoError(t, err)
	require.Equal(t, committed.GetOutcome(), result.GetOutcome())
	require.Equal(t, committed.GetAlarmId(), result.GetAlarmId())
	require.Equal(t, committed.GetRevision(), result.GetRevision())
	require.Equal(t, committed.GetCurrentSeq(), result.GetCurrentSeq())
	require.Equal(t, committed.GetReason(), result.GetReason())
	require.Equal(t, committed.GetReviewRequired(), result.GetReviewRequired())
	replay := func(in *alarmv1.ApplySignalRequest) {
		t.Helper()
		out, err := peer.ApplySignal(ctx, in)
		require.NoError(t, err)
		require.True(t, proto.Equal(committed, out), "重试后 RPC 结果必须等于原始提交响应")
	}
	replay(req)
	require.Equal(t, before, inspectAlarmCrash(t, r, req, committed.GetAlarmId()))
	// 更换请求 ID，使请求缓存不能遮蔽业务 action_id 去重。
	again := proto.CloneOf(req)
	again.RequestId = uuid.NewV4().String()
	replay(again)
	before.Requests++
	require.Equal(t, before, inspectAlarmCrash(t, r, req, committed.GetAlarmId()))
	f.Drain(t)
	after := inspectAlarmCrash(t, r, req, committed.GetAlarmId())
	after.check(t, 2, true, 0)
	require.Equal(t, before.SignalID, after.SignalID)
	require.Equal(t, before.CursorID, after.CursorID)
	require.Equal(t, before.KeyID, after.KeyID)
	require.Equal(t, before.ChangeID, after.ChangeID)
	require.Equal(t, before.CandidateID, after.CandidateID)
	group := notices(t, f, r)
	require.Len(t, group, 1)
	notice := group[0]
	checkAlarmCrashNotification(t, r, req, notice)
	checkAlarmCrashReceipts(t, f, r, notice)
	replay(req)
	replay(again)
	late := proto.CloneOf(req)
	late.RequestId = uuid.NewV4().String()
	replay(late)
	f.Drain(t)
	final := inspectAlarmCrash(t, r, req, committed.GetAlarmId())
	final.check(t, 3, true, 2)
	after.Requests++
	after.Deliveries = 2
	require.Equal(t, after, final)
	checkAlarmCrashNotification(t, r, req, notice)
	t.Logf("通知 %s 事件 %s，请求身份 %d，实例 %d，变更 %d，领取代次 %d，通知 %d，回执修订 2",
		notice.ID, notice.Mid, final.Requests, final.Instances, final.Changes, final.Generation, final.Notices)
}
