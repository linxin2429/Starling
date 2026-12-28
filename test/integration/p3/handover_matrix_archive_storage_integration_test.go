//go:build integration

package p3

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/pkg/testutil"
	dataconf "github.com/linxin2429/Starling/services/data/conf"
	dataserver "github.com/linxin2429/Starling/services/data/server"
)

// 只在本用例的独立 PG 中创建写入账号，核销 API 使用只读归档证明的应用账号。
func archiveMatrixDB(t *testing.T, c *dataconf.Config) string {
	t.Helper()
	ctx := t.Context()
	pg, err := testutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := pg.NewDatabase(t)
	name := d.Name + "_writer"
	role := pgx.Identifier{name}.Sanitize()
	admin, err := pgx.Connect(ctx, pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		defer func() { require.NoError(t, admin.Close(stop)) }()
		_, err := admin.Exec(stop, "DROP OWNED BY "+role+"; DROP ROLE "+role)
		require.NoError(t, err)
	})
	_, err = admin.Exec(ctx, "CREATE ROLE "+role+" LOGIN NOBYPASSRLS PASSWORD '"+d.Password+"'")
	require.NoError(t, err)
	_, err = admin.Exec(ctx, "GRANT USAGE ON SCHEMA public TO "+role)
	require.NoError(t, err)
	c.DB.DSN, c.DB.Password = d.AppDSN, d.Password
	c.DBPlatform.DSN, c.DBPlatform.Password = d.PlatformDSN, d.Password
	c.Migrate.DSN, c.Migrate.Password = d.MigratorDSN, d.Password
	c.Migrate.AppRole, c.Migrate.PlatformRole, c.Migrate.WriterRole = d.AppRole(), d.PlatformRole(), name
	require.NoError(t, dataserver.RunMigrate(ctx, c, []string{db.MigrateUp}, io.Discard))
	c.Migrate = dataconf.DefaultConfig().Migrate
	u, err := url.Parse(d.AppDSN)
	require.NoError(t, err)
	u.User = url.User(name)
	return u.String()
}

func archiveMatrixTD(t *testing.T, c *dataconf.Config) {
	t.Helper()
	ctx := t.Context()
	td, err := testutil.StartTDengine(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, td.Terminate(context.Background())) })
	admin := tdx.DefaultConfig()
	admin.Endpoints = []string{td.Endpoint}
	admin.User, admin.Password = testutil.TDengineUser, testutil.TDenginePassword
	client, err := tdx.Open(ctx, admin, tdx.Deps{})
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()
	for _, spec := range tdx.DatabaseSpecs() {
		_, err = client.EnsureDatabase(ctx, tdx.DatabaseOptions{
			Name: spec.Name, KeepDays: spec.KeepDays, DurationDays: spec.DurationDays,
			Replica: 1, CacheModel: tdx.CacheModelBoth, VGroups: 1,
		})
		require.NoError(t, err)
	}
	for user, cfg := range map[string]*tdx.Config{tdx.WriterAccount: &c.TDengine.Config, tdx.ReaderAccount: &c.TDReader} {
		cfg.Endpoints = []string{td.Endpoint}
		cfg.User, cfg.Password = user, rand.Text()+"aA1!"
		_, err = client.CreateBusinessAccount(ctx, cfg.User, cfg.Password)
		require.NoError(t, err)
	}
}

// 以零输入的完整基线启动生产写入路径，不伪造检查点、写入结果或消费确认。
func archiveMatrixIngest(t *testing.T, bus *mq.Conn, c *dataconf.Config) {
	t.Helper()
	ctx := t.Context()
	js := bus.JetStream()
	epoch := idgen.New()
	o := mq.StreamOptions{Replicas: 1}
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.IngestReceiptsStream(o), mq.ProcGuardStream(epoch, o),
		mq.ProcPlanStream(epoch, 0, o), mq.UplinkStream(0, o), mq.ScriptRetryStream(o), mq.TraceStream(0, o)))
	archiveMatrixDurables(t, js)
	guard, err := proof.NewStore(bus).InitGuard(ctx, proof.Guard{Epoch: epoch.String(), BlockSize: 1})
	require.NoError(t, err)
	pos := func(name string) proof.Position {
		s, err := js.Stream(ctx, name)
		require.NoError(t, err)
		info := s.CachedInfo()
		return proof.Position{Name: name, CreatedAt: info.Created}
	}
	b := proof.Baseline{
		Epoch: guard.Epoch, BlockSize: 1, CapturedAt: clock.Real().Now().UTC(),
		Uplink:      []proof.Position{pos(mq.UplinkStreamNames(1)[0])},
		Events:      []proof.Position{pos(mq.EventsStreamNames(1)[0])},
		Plans:       []proof.Position{pos(mq.PartitionStreamName(mq.StreamProcPlan, 0))},
		ScriptRetry: pos(mq.StreamScriptRetry), GuardStream: pos(mq.StreamProcGuard),
		Receipts: pos(mq.StreamIngestReceipts), Guards: []proof.Guard{guard},
	}
	b.GuardStream.LastSeq = guard.GuardSeq
	require.NoError(t, b.Validate())
	raw, err := json.Marshal(&b)
	require.NoError(t, err)
	cfg := &c.Writer.Ingest
	cfg.SourceEpoch, cfg.BlockSize, cfg.ScriptPools = b.Epoch, b.BlockSize, []string{"p0"}
	cfg.BaselinePath = filepath.Join(t.TempDir(), "archive-baseline.json")
	require.NoError(t, os.WriteFile(cfg.BaselinePath, raw, 0o600))
	cfg.PlanMaintainerNATS = c.NATS
	cfg.PlanMaintainerNATS.User, cfg.PlanMaintainerNATS.Password = "ingest-plan-maintainer", rand.Text()
	c.Latest.ProofEpoch = idgen.NewString()
}

const matrixArchiveWriter = "data-rule-exec"

func archiveMatrixDurables(t *testing.T, js jetstream.JetStream) {
	t.Helper()
	ev := mq.EventsStreamNames(1)[0]
	for _, d := range []struct {
		name, stream     string
		filters          []string
		wait             time.Duration
		deliver, pending int
	}{
		{"processor-uplink", mq.UplinkStreamNames(1)[0], []string{"iot.up.>"}, 30 * time.Second, 8, 1024},
		{"processor-script-p0", mq.StreamScriptRetry, []string{
			mq.ScriptRetrySubject("p0", false), mq.ScriptRetrySubject("p0", true),
		}, 30 * time.Second, 20, 4096},
		{"data-writer-tdengine", ev, []string{mq.EventsFilter()}, time.Minute, 8, 6512},
		{"data-writer-latest", ev, []string{mq.EventTypeFilter(mq.EventTypeProp)}, 30 * time.Second, 8, 2560},
		{"data-ingest-receipt", mq.StreamIngestReceipts, []string{mq.IngestReceiptFilter()}, 30 * time.Second, 8, 2048},
		{matrixArchiveWriter, mq.StreamRuleExec, []string{mq.RuleExecFilter()}, time.Minute, 8, 8192},
	} {
		_, err := js.CreateConsumer(t.Context(), d.stream, jetstream.ConsumerConfig{
			Durable: d.name, FilterSubjects: d.filters, AckWait: d.wait, MaxDeliver: d.deliver,
			MaxAckPending: d.pending, AckPolicy: jetstream.AckExplicitPolicy,
		})
		require.NoError(t, err)
	}
}
