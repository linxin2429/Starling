//go:build integration

package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/testutil"
)

func testEvents(t *testing.T) jetstream.JetStream {
	t.Helper()
	ctx := t.Context()
	secret := idgen.NewString()
	c, err := tcnats.Run(ctx, testutil.NATSImage, testcontainers.WithCmd("-js"), testutil.NATSReady(),
		tcnats.WithUsername("iotctl"), tcnats.WithPassword(secret))
	testcontainers.CleanupContainer(t, c)
	require.NoError(t, err)
	dsn, err := c.ConnectionString(ctx)
	require.NoError(t, err)
	addr, err := url.Parse(dsn)
	require.NoError(t, err)
	t.Setenv("IOT_NATS_PORT", addr.Port())
	t.Setenv("IOT_NATS_IOTCTL_PASSWORD", secret)
	nc, js, err := openBus()
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	return js
}

func TestJetStreamSampling(t *testing.T) {
	js := testEvents(t)
	ctx := t.Context()
	clk := clock.Real()
	_, err := track(ctx, js, clk, clk.Now())
	require.Error(t, err)
	streams := append(mq.EventsStreamNames(8), mq.StreamAudit)
	consumers := make([]jetstream.Consumer, 0, len(streams))
	for _, name := range streams {
		subject := "load." + name
		stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
			Name: name, Subjects: []string{subject}, MaxBytes: 1 << 20,
		})
		require.NoError(t, err)
		durable := "command-status"
		if name == mq.StreamAudit {
			durable = "iam-audit"
		}
		consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
			Durable: durable, AckPolicy: jetstream.AckExplicitPolicy,
		})
		require.NoError(t, err)
		consumers = append(consumers, consumer)
		_, err = js.Publish(ctx, subject, []byte("sample"))
		require.NoError(t, err)
	}
	q, err := collect(ctx, js)
	require.NoError(t, err)
	require.Equal(t, [8]uint64{1, 1, 1, 1, 1, 1, 1, 1}, q.Status)
	require.Equal(t, uint64(1), q.Audit)
	require.Equal(t, uint64(8), q.total())
	require.Zero(t, q.Delivered)
	require.Positive(t, q.Fill)
	pending := make([]jetstream.Msg, 0, len(consumers))
	for _, consumer := range consumers {
		msg, err := consumer.Next(jetstream.FetchMaxWait(5 * time.Second))
		require.NoError(t, err)
		pending = append(pending, msg)
	}
	q, err = collect(ctx, js)
	require.NoError(t, err)
	require.Equal(t, uint64(8), q.total(), "已投递但未确认仍属积压")
	require.Equal(t, uint64(1), q.Audit)
	require.Equal(t, uint64(8), q.Delivered)
	for _, msg := range pending {
		require.NoError(t, msg.DoubleAck(ctx))
	}
	rows, err := track(ctx, js, clk, clk.Now().Add(-time.Minute))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Zero(t, rows[0].total())
	require.Zero(t, rows[0].Audit)
	require.Equal(t, uint64(8), rows[0].Delivered)
	t.Run("发送端无法启动时停止所有采样", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		work := assignment{Secret: []byte(idgen.NewString())}
		e := experiment{clk: clk, bus: js, fleet: &devices{assignments: []assignment{work}}, result: report{Quick: true}}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		err := e.drive(ctx)
		require.ErrorContains(t, err, "应用客户端")
		require.NotContains(t, err.Error(), string(work.Secret))
		require.False(t, e.result.Acceptance)
	})
	_, err = js.PauseConsumer(ctx, mq.StreamAudit, "iam-audit", clk.Now().Add(time.Minute))
	require.NoError(t, err)
	_, err = collect(ctx, js)
	require.ErrorContains(t, err, "暂停")
}

func executeSQL(t *testing.T, db *pgx.Conn, query string, args ...any) {
	t.Helper()
	_, err := db.Exec(t.Context(), query, args...)
	require.NoError(t, err)
}

// 只安装采样涉及的现有迁移和两个测试分区。测试对照使用独立写连接。
func database(t *testing.T, pg *testutil.Postgres, admin *pgx.Conn, service, file string) *pgx.Conn {
	t.Helper()
	name := "iot_" + service
	executeSQL(t, admin, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize())
	db, err := pgx.Connect(t.Context(), pg.AdminDSNFor(t, name))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close(context.Background())) })
	path := filepath.Join("..", "..", "..", "services", service, "internal", "data", "migrations", file)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	up, _, found := strings.Cut(string(raw), "-- +goose Down")
	require.True(t, found)
	executeSQL(t, db, up)
	return db
}

func testPostgres(t *testing.T) (postgres, *pgx.Conn, *pgx.Conn) {
	t.Helper()
	ctx := t.Context()
	pg, err := testutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	admin, err := pgx.Connect(ctx, pg.AdminDSN())
	require.NoError(t, err)
	defer admin.Close(ctx)
	dsn, err := url.Parse(pg.AdminDSN())
	require.NoError(t, err)
	secret, ok := dsn.User.Password()
	require.True(t, ok)
	t.Setenv("IOT_PG_PORT", dsn.Port())
	t.Setenv("IOT_PG_SUPERUSER_PASSWORD", secret)
	cmd := database(t, pg, admin, "command", "20261224160100_create_command.sql")
	executeSQL(t, cmd, outbox.SchemaUp)
	executeSQL(t, cmd, `CREATE TABLE cmd_before PARTITION OF command FOR VALUES FROM (MINVALUE) TO ('2025-01-01');
        CREATE TABLE cmd_current PARTITION OF command FOR VALUES FROM ('2025-01-01') TO (MAXVALUE)`)
	_, err = openPG(ctx)
	require.Error(t, err, "未建立 IAM 库时应整体失败并关闭 command 连接")
	iam := database(t, pg, admin, "iam", "20261111010600_create_log.sql")
	executeSQL(t, iam, `CREATE TABLE audit_before PARTITION OF audit_log FOR VALUES FROM (MINVALUE) TO ('2025-01-01');
        CREATE TABLE audit_current PARTITION OF audit_log FOR VALUES FROM ('2025-01-01') TO (MAXVALUE)`)
	p, err := openPG(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, p.close(context.Background())) })
	return p, cmd, iam
}

func createRows(t *testing.T, cmd, iam *pgx.Conn, d *devices, now time.Time) {
	t.Helper()
	const insert = `INSERT INTO command
        (id,tenant_id,product_id,device_id,product_key,device_name,type,mode,state,revision,method,topic,qos,
         params_json,reply_code,reply_message,error_reason,attempts,retry_step,deadline_at,trace_parent,
         created_at,updated_at,created_by,updated_by)
         VALUES ($1,$2,$3,$4,'test-key','node','service_invoke','sync',$5,2,$6,'load',1,
         '{}',200,'','',1,0,$7::timestamptz+interval '30 seconds','',$7,$7,'actor','actor')`
	tenant, product := d.tenants[0], d.products[0]
	for _, row := range []struct {
		tenant, product, state, method string
		at                             time.Time
	}{
		{tenant, product, "succeeded", "thing.service.echo", now},
		{tenant, product, "timeout", "thing.service.count", now},
		{tenant, product, "succeeded", "thing.service.echo", now.AddDate(-1, 0, 0)},
		{idgen.NewString(), product, "succeeded", "thing.service.echo", now},
		{tenant, idgen.NewString(), "succeeded", "thing.service.echo", now},
	} {
		executeSQL(t, cmd, insert, idgen.New(), row.tenant, row.product, idgen.New(), row.state, row.method, row.at)
	}
	executeSQL(t, cmd, "UPDATE command SET revision=revision+1")
	executeSQL(t, cmd, `INSERT INTO mq_outbox(id,subject,ce_type,payload) VALUES ($1,'audit.command.created','test','{}')`, idgen.New())
	executeSQL(t, cmd, "SELECT pg_stat_force_next_flush()")
	for _, row := range []struct {
		source, tenant string
		at             time.Time
	}{
		{"command", tenant, now},
		{"command", tenant, now},
		{"iam", tenant, now},
		{"command", idgen.NewString(), now},
		{"command", tenant, now.AddDate(-1, 0, 0)},
	} {
		executeSQL(t, iam, `INSERT INTO audit_log
           (id,tenant_id,created_at,received_at,source,actor_type,actor_id,action,resource_type,resource_name,
            result,created_by,updated_by)
           VALUES ($1,$2,$3,$3,$4,'app','load','created','command.iot/Command','commands/'||$1::uuid::text,
            'succeeded','actor','actor')`,
			idgen.New(), row.tenant, row.at, row.source)
	}
}

func TestPostgresSampling(t *testing.T) {
	p, cmd, iam := testPostgres(t)
	ctx := t.Context()
	_, err := p.command.Exec(ctx, "DELETE FROM mq_outbox")
	require.ErrorContains(t, err, "25006")
	_, err = p.iam.Exec(ctx, "DELETE FROM audit_log")
	require.ErrorContains(t, err, "25006")
	clk := clock.Real()
	d := devices{tenants: []string{idgen.NewString()}, products: []string{idgen.NewString()}}
	now := time.Date(2025, time.March, 1, 0, 0, 0, 0, time.UTC)
	before, err := p.size(ctx)
	require.NoError(t, err)
	createRows(t, cmd, iam, &d, now)
	totals, err := p.totals(ctx, &d, now)
	require.NoError(t, err)
	require.Equal(t, records{Total: 2, Successful: 1, Timeout: 1, Audited: 2}, totals)
	after, err := p.size(ctx)
	require.NoError(t, err)
	growth, err := after.growth(before)
	require.NoError(t, err)
	require.Equal(t, int64(5), growth.Records)
	require.Positive(t, growth.Bytes)
	var actual int64
	require.NoError(t, iam.QueryRow(ctx, "SELECT pg_total_relation_size('audit_before')+pg_total_relation_size('audit_current')").Scan(&actual))
	require.Equal(t, actual, after.bytes)
	counts, err := p.writes(ctx, clk)
	require.NoError(t, err)
	require.Equal(t, int64(5), counts.inserted)
	require.Equal(t, int64(5), counts.updated)
	require.Equal(t, int64(1), counts.outbox)
	stats, err := p.rates(ctx, clk, []stage{{Name: "measured", Duration: time.Second, Start: clk.Now().Add(-3 * time.Second)}})
	require.NoError(t, err)
	require.Len(t, stats, 1)
	require.Equal(t, "measured", stats[0].Phase)
	testMeasurement(t, p, before, &d, now)
}

func testMeasurement(t *testing.T, p postgres, before size, d *devices, now time.Time) {
	t.Helper()
	prom := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, `{"status":"success","data":{"result":[{"value":[1,"0"]}]}}`)
	}))
	t.Cleanup(prom.Close)
	_, port, err := net.SplitHostPort(prom.Listener.Addr().String())
	require.NoError(t, err)
	t.Setenv("IOT_PROMETHEUS_PORT", port)
	d.record(idgen.NewString())
	d.record(idgen.NewString())
	e := experiment{
		pg: p, clk: clock.NewFake(now.Add(time.Minute)), fleet: d, result: report{Start: now, Quick: true},
		stages:  []stage{{"sync", 1, time.Second, now}, {"timeout", 1, time.Second, now.Add(time.Second)}},
		batches: [clients]batch{{"sync": {{"echo", 10000, ""}}, "timeout": {{"count", 30000000, ""}}}},
		samples: []sample{{MS: now.Add(time.Minute).UnixMilli()}},
	}
	require.NoError(t, e.measure(t.Context(), before))
	require.False(t, e.result.Acceptance)
	require.Len(t, e.result.Phases, 2)
	require.Equal(t, int64(5), e.result.Audit.Records)
	require.Zero(t, e.result.Audit.Average, "短测不能估计全年容量")
	t.Setenv("IOT_PROMETHEUS_PORT", "missing")
	e.result = report{Start: now}
	require.ErrorContains(t, e.measure(t.Context(), before), "IOT_PROMETHEUS_PORT")
	require.False(t, e.result.Acceptance)
	require.Len(t, e.result.Phases, 2, "指标缺失时仍保留阶段数据")
	require.Positive(t, e.result.Audit.Average)
}
