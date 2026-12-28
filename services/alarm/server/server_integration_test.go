//go:build integration

package server

import (
	"context"
	"crypto/sha256"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/alarm/conf"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

type fakeIAM struct {
	iamv1.UnimplementedInternalServiceServer
	denied atomic.Bool
}

// ResolveRolePermissions 为测试租户的管理员授予告警资源权限。
func (*fakeIAM) ResolveRolePermissions(context.Context, *iamv1.ResolveRolePermissionsRequest) (*iamv1.ResolveRolePermissionsResponse, error) {
	return &iamv1.ResolveRolePermissionsResponse{Permissions: []string{"alarm:*:*"}, PermVersion: 1}, nil
}

// BatchCheckGrants 返回与原检查顺序一致的主体快照，可模拟撤权。
func (f *fakeIAM) BatchCheckGrants(_ context.Context, q *iamv1.BatchCheckGrantsRequest) (*iamv1.BatchCheckGrantsResponse, error) {
	out := &iamv1.BatchCheckGrantsResponse{
		TenantId: q.GetTenantId(), TenantEpoch: 1, TenantRevision: 1, GrantEpoch: 1, Pv: 1, OrgTreeVersion: 1,
		CheckTime: timestamppb.New(clock.Real().Now()), Enabled: true,
	}
	for _, item := range q.GetChecks() {
		check := &iamv1.GrantResult{CheckId: item.GetCheckId(), Purpose: item.GetPurpose(), Allowed: !f.denied.Load()}
		if check.GetAllowed() {
			check.Scope, check.PrincipalEpoch, check.Uv = iamv1.DataScope_DATA_SCOPE_ALL, 1, 1
		}
		out.Results = append(out.Results, check)
	}
	return out, nil
}

func (f *fakeIAM) serve(t *testing.T) string {
	t.Helper()
	var config net.ListenConfig
	ln, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	svc := grpc.NewServer()
	iamv1.RegisterInternalServiceServer(svc, f)
	var g errgroup.Group
	g.Go(func() error { return svc.Serve(ln) })
	t.Cleanup(func() { svc.GracefulStop(); require.NoError(t, g.Wait()) })
	return ln.Addr().String()
}

func bus(t *testing.T) string {
	t.Helper()
	endpoint := mqtest.StartNATS(t)
	conn, err := nats.Connect(endpoint)
	require.NoError(t, err)
	defer conn.Close()
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	require.NoError(t, mq.EnsureStreams(t.Context(), js, requiredStreams()...))
	return endpoint
}

func integrate(t *testing.T, iam *fakeIAM, tenant string, gateway *testutil.Signer) *conf.Config {
	t.Helper()
	ctx := t.Context()
	pg, err := pkgtest.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := pg.NewDatabase(t)
	s3, err := pkgtest.StartSeaweedFS(ctx, "iot-exports")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s3.Terminate(context.WithoutCancel(ctx))) })
	c := conf.DefaultConfig()
	c.App.Env, c.App.Admin.Addr, c.App.Log.Level = "test", "127.0.0.1:0", "error"
	c.App.Shutdown.DrainDelay = 0
	c.GRPC.Addr = "127.0.0.1:0"
	c.IAM.Target = iam.serve(t)
	c.Notify.Target, c.Rule.Target, c.Product.Target = c.IAM.Target, c.IAM.Target, c.IAM.Target
	c.Device.Target, c.Scheduler.Target = c.IAM.Target, c.IAM.Target
	c.Rollout.Internal = tenant
	c.Features = conf.Features{Publish: true, Export: true, Notify: true}
	c.DB = testutil.Config(d.AppDSN, d.Password, func(p *db.Config) { p.MaxConns = 24 })
	c.DEKDB = testutil.Config(d.AppDSN, d.Password, nil)
	c.DBPlatform = testutil.Config(d.PlatformDSN, d.Password, func(p *db.Config) { p.AllowPlatform = true })
	c.Migrate.Config = testutil.Config(d.MigratorDSN, d.Password, nil)
	c.Migrate.AppRole, c.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	c.OSS.Endpoint, c.OSS.AccessKey, c.OSS.SecretKey = s3.Endpoint, s3.AppAccessKey, s3.AppSecretKey
	c.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	c.Pagination.Key = idgen.NewString()
	c.NATS.Servers, c.NATS.User = []string{bus(t)}, ""
	c.Leader.Bucket = "alarm_tests"
	sign, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	key, err := sign.MarshalPEM()
	require.NoError(t, err)
	c.ServiceToken = conf.ServiceTokenConfig{Active: "alarm1", Keys: map[string]conf.ServiceKey{"alarm1": {PrivateKey: string(key)}}}
	c.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{gateway.Key.ID: gateway.Verifier}
	for _, name := range []string{"rule", "notify"} {
		peer := testutil.NewSigner(t, name, []string{"service"}, "iot-internal")
		c.PrincipalToken.Keys[peer.Key.ID] = peer.Verifier
	}
	require.NoError(t, c.Validate())
	return &c
}

func start(t *testing.T, c *conf.Config, seed func()) *grpc.ClientConn {
	t.Helper()
	m := c.Migration()
	require.NoError(t, m.Validate())
	ctx := t.Context()
	require.NoError(t, RunMigrate(ctx, &m, []string{db.MigrateUpTo, "20261227131700"}, io.Discard))
	_, err := New(ctx, c, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.ErrorContains(t, err, "请完成必需迁移")
	for _, cmd := range []string{"up", "partitions", "status"} {
		require.NoError(t, RunMigrate(t.Context(), &m, []string{cmd}, io.Discard))
	}
	checkDeploymentLock(t, &m)
	seed()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	h, err := New(ctx, c)
	require.NoError(t, err)
	var g errgroup.Group
	g.Go(func() error { return h.Run(ctx) })
	t.Cleanup(func() { cancel(); require.NoError(t, g.Wait()) })
	require.Eventually(t, func() bool {
		if h.AdminAddr() == "" {
			return false
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+h.AdminAddr()+"/readyz", http.NoBody)
		if err != nil {
			return false
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 15*time.Second, 50*time.Millisecond)
	cfg := grpcx.DefaultClientConfig(h.GRPCAddr())
	cfg.MaxAttempts = 1
	conn, err := grpcx.Dial(cfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn
}

func TestService(t *testing.T) {
	iam := &fakeIAM{}
	f := testutil.New()
	f.User.Roles = []string{"alarm_admin"}
	gateway := testutil.NewSigner(t, "apigw", []string{"user", "app"}, "iot-internal")
	cfg := integrate(t, iam, f.User.TenantID, gateway)
	var alarmID string
	conn := start(t, cfg, func() { alarmID = seedAlarm(t, cfg, f) })
	cli := v1.NewAlarmExportTaskServiceClient(conn)
	ctx := metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, gateway.Token(t, f.User))
	_, err := cli.ListAlarmExportTasks(t.Context(), &v1.ListAlarmExportTasksRequest{})
	require.Error(t, err)
	checkPolicyTimes(ctx, t, f, v1.NewAlarmPolicyServiceClient(conn))
	verifyDelivery(ctx, t, cfg, f, v1.NewAlarmServiceClient(conn), alarmID)
	now := clock.Real().Now()
	q := &v1.AlarmExportQuery{StartTime: timestamppb.New(now.Add(-time.Hour)), EndTime: timestamppb.New(now)}
	stats, err := v1.NewAlarmServiceClient(conn).GetAlarmStatistics(ctx, &v1.GetAlarmStatisticsRequest{
		StartTime: q.GetStartTime(), EndTime: q.GetEndTime(), GroupBy: "LEVEL",
	})
	testutil.OK(t, err)
	require.Equal(t, int64(1), stats.GetSummary().GetInstanceCount())
	require.Equal(t, int64(1), stats.GetSummary().GetClearedCount())
	for _, kind := range []string{biz.Records, biz.Stats} {
		t.Run(kind, func(t *testing.T) {
			req := &v1.CreateAlarmExportTaskRequest{
				RequestId: uuid.NewV4().String(), AlarmExportTask: &v1.AlarmExportTask{Kind: kind, Query: q},
			}
			task, err := cli.CreateAlarmExportTask(ctx, req)
			testutil.OK(t, err)
			again, err := cli.CreateAlarmExportTask(ctx, req)
			testutil.OK(t, err)
			require.Equal(t, task.GetName(), again.GetName())
			get := &v1.GetAlarmExportTaskRequest{Name: task.GetName()}
			require.Eventually(t, func() bool {
				task, err = cli.GetAlarmExportTask(ctx, get)
				return err == nil && task.GetEndTime() != nil
			}, 20*time.Second, 125*time.Millisecond)
			require.Equal(t, "STATE_SUCCEEDED", task.GetState().String(), "%v", task.GetError())
			checkDownload(ctx, t, cli, task, iam)
		})
	}
	list, err := cli.ListAlarmExportTasks(ctx, &v1.ListAlarmExportTasksRequest{})
	require.NoError(t, err)
	require.Len(t, list.GetAlarmExportTasks(), 2)
	other := *f.User
	other.TenantID = idgen.NewString()
	ctx = metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, gateway.Token(t, &other))
	_, err = cli.CreateAlarmExportTask(ctx, &v1.CreateAlarmExportTaskRequest{
		RequestId: uuid.NewV4().String(), AlarmExportTask: &v1.AlarmExportTask{Kind: biz.Records, Query: q},
	})
	require.Error(t, err)
}

func checkDownload(ctx context.Context, t *testing.T, cli v1.AlarmExportTaskServiceClient, task *v1.AlarmExportTask, iam *fakeIAM) {
	t.Helper()
	q := &v1.GenerateAlarmExportTaskDownloadUrlRequest{Name: task.GetName(), RequestId: uuid.NewV4().String()}
	link, err := cli.GenerateAlarmExportTaskDownloadUrl(ctx, q)
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link.GetDownloadUrl(), http.NoBody)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	digest := sha256.Sum256(b)
	require.Equal(t, task.GetResult().GetSha256(), digest[:])
	require.Equal(t, task.GetResult().GetSizeBytes(), int64(len(b)))
	switch task.GetKind() {
	case biz.Records:
		require.Contains(t, string(b), ",NOTIFICATION,QUEUED,")
		require.Equal(t, 1, strings.Count(string(b), ",DELIVERY,"))
	case biz.Stats:
		require.Contains(t, string(b), "ALL,1,0,1,0,1,1,0,1,0,")
	}
	iam.denied.Store(true)
	_, err = cli.GenerateAlarmExportTaskDownloadUrl(ctx, q)
	iam.denied.Store(false)
	require.Error(t, err)
}

// 服务用连续推进的实际时钟，持久化结果应与写入响应和幂等重放完全一致。
func checkPolicyTimes(ctx context.Context, t *testing.T, f *testutil.Fixture, cli v1.AlarmPolicyServiceClient) {
	t.Helper()
	d := f.Definition()
	in := &v1.CreateAlarmPolicyRequest{RequestId: uuid.NewV4().String(), AlarmPolicy: &v1.AlarmPolicy{
		DisplayName: d.DisplayName, Level: d.Level, Spec: contract.Spec(d.Spec),
	}}
	created, err := cli.CreateAlarmPolicy(ctx, in)
	testutil.OK(t, err)
	repeated, err := cli.CreateAlarmPolicy(ctx, in)
	testutil.OK(t, err)
	require.True(t, proto.Equal(created, repeated))
	get := &v1.GetAlarmPolicyRequest{Name: created.GetName()}
	got, err := cli.GetAlarmPolicy(ctx, get)
	testutil.OK(t, err)
	require.True(t, proto.Equal(created, got))
	update := &v1.UpdateAlarmPolicyRequest{
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
		AlarmPolicy: &v1.AlarmPolicy{
			Name: created.GetName(), DisplayName: "冷柜观察-" + idgen.NewString(), Etag: created.GetEtag(),
		},
	}
	updated, err := cli.UpdateAlarmPolicy(ctx, update)
	testutil.OK(t, err)
	require.True(t, proto.Equal(created.GetCreateTime(), updated.GetCreateTime()))
	require.True(t, updated.GetUpdateTime().AsTime().After(created.GetUpdateTime().AsTime()))
	got, err = cli.GetAlarmPolicy(ctx, get)
	testutil.OK(t, err)
	require.True(t, proto.Equal(updated, got))
}

type unavailableOutput struct{}

func (unavailableOutput) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func checkDeploymentLock(t *testing.T, m *conf.Migration) {
	t.Helper()
	ctx := t.Context()
	pool, err := db.Open(ctx, m.Migrate.Config, db.WithName("alarm-deploy-check"))
	require.NoError(t, err)
	defer pool.Close()
	ok, err := needsMaintenance(ctx, pool, []string{db.MigrateRedo})
	require.NoError(t, err)
	require.True(t, ok)
	err = withDeploymentLock(ctx, pool, func() error {
		return RunMigrate(ctx, m, []string{"partitions"}, io.Discard)
	})
	require.ErrorContains(t, err, "已有迁移或分区维护在执行")
	err = RunMigrate(ctx, m, []string{"partitions"}, unavailableOutput{})
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.Error(t, RunMigrate(ctx, m, []string{"bad"}, io.Discard))
	require.NoError(t, RunMigrate(ctx, m, []string{"partitions"}, io.Discard))
}
