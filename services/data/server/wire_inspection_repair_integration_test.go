//go:build integration

package server

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

type repairDeviceServer struct {
	devicev1.UnimplementedInternalServiceServer
	tenant, product, device uuid.UUID
	created                 time.Time
}

func (s *repairDeviceServer) ResolveDeviceTargets(_ context.Context, r *devicev1.ResolveDeviceTargetsRequest) (
	*devicev1.ResolveDeviceTargetsResponse, error,
) {
	if r.TenantId != s.tenant.String() || !r.RequireCurrentScope || len(r.GetDeviceIds().GetDeviceIds()) != 1 ||
		r.GetDeviceIds().GetDeviceIds()[0] != s.device.String() {
		return &devicev1.ResolveDeviceTargetsResponse{}, nil
	}
	d := &devicev1.DeviceTarget{
		DeviceId: s.device.String(), ProductId: s.product.String(),
		CreateTime: timestamppb.New(s.created), Disabled: proto.Bool(false),
	}
	if r.IncludeConnectivity {
		d.Connectivity = &devicev1.DeviceConnectivity{}
	}
	return &devicev1.ResolveDeviceTargetsResponse{Targets: []*devicev1.DeviceTarget{d}}, nil
}

func (s *repairDeviceServer) serve(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	devicev1.RegisterInternalServiceServer(srv, s)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(l) }()
	t.Cleanup(func() { srv.Stop(); assert.NoError(t, <-done) })
	return "passthrough:///" + l.Addr().String()
}

func testInspectionRepairEndpoint(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	r := writerRig{cfg: conf.DefaultConfig()}
	r.keys(t)
	server := &repairDeviceServer{tenant: idgen.New(), product: idgen.New(), device: idgen.New(), created: clock.Real().Now().Add(-3 * time.Hour)}
	r.cfg.Device.Target = server.serve(t)
	r.cfg.DB = testutil.Config(d.Database.AppDSN, d.Database.Password, nil)
	r.cfg.Units = []string{conf.UnitAPI}
	request := inspection.PrefixRepair{
		TenantID: server.tenant, SourceEpoch: idgen.New(), CheckpointID: idgen.New(),
		DeviceIDs: []uuid.UUID{server.device}, Quiesced: true,
	}
	c := prepareRepairEndpoint(t, d, request)
	for _, expected := range []int{1, 0} {
		n, err := runPrefixRepair(ctx, &r.cfg, request)
		require.NoError(t, err)
		require.Equal(t, expected, n)
	}
	v, err := c.Coverage(ctx, coverage.Request{
		TenantID: server.tenant, ProductID: server.product, DeviceID: server.device,
		CreatedAt: server.created, Source: coverage.Status,
	})
	require.NoError(t, err)
	require.True(t, v.Prefix.Valid())
	require.Zero(t, v.Prefix.Epoch)
}

func prepareRepairEndpoint(t *testing.T, d *testutil.DB, r inspection.PrefixRepair) *pg.Control {
	t.Helper()
	ctx, clk := t.Context(), clock.Real()
	now := clk.Now().UTC().Truncate(time.Millisecond)
	at := now.Add(-2 * time.Hour)
	position := func(stream string) proof.Position { return proof.Position{Name: stream, CreatedAt: at} }
	baseline := &proof.Baseline{
		Epoch: r.SourceEpoch.String(), BlockSize: 4096, CapturedAt: at,
		Receipts: position(mq.StreamIngestReceipts), ScriptRetry: position(mq.StreamScriptRetry),
		GuardStream: proof.Position{Name: mq.StreamProcGuard, CreatedAt: at, LastSeq: 1},
		Uplink:      []proof.Position{position(mq.PartitionStreamName(mq.StreamUplink, 0))},
		Events:      []proof.Position{position(mq.PartitionStreamName(mq.StreamEvents, 0))},
		Plans:       []proof.Position{position(mq.PartitionStreamName(mq.StreamProcPlan, 0))},
		Guards:      []proof.Guard{{Epoch: r.SourceEpoch.String(), BlockSize: 4096, GuardSeq: 1}},
	}
	j := pg.Journal{DB: d.Writer, Clock: clk, Epoch: r.SourceEpoch, Owner: idgen.New(), Partitions: 1}
	require.NoError(t, j.Activate(ctx, baseline, []string{"p0"}))
	w := d.Writer.Conn(ctx)
	require.NoError(t, w.Exec("UPDATE ingest_health SET checked_at=?,blocked=false", now).Error)
	const put = `INSERT INTO ingest_checkpoint(id,source_epoch,cut_at,topology_digest,uplink,state,lease_version,observed_at)
 VALUES (?,?,?,?,'{0}','uplink',1,?)`
	require.NoError(t, w.Exec(put, r.CheckpointID, r.SourceEpoch, now.Add(-5*time.Second), make([]byte, 32), now).Error)
	const ready = `UPDATE ingest_checkpoint SET max_retry_seq=0,retry_seq=0,max_event_seq='{0}',events='{0}',
 state='ready',settled_at=? WHERE id=?`
	require.NoError(t, w.Exec(ready, now, r.CheckpointID).Error)
	catalog := databaseCatalog()
	routes := pg.Routes{DB: d.Writer}
	_, err := routes.Apply(ctx, route.State{TenantID: r.TenantID, Tier: "d30", Version: 1}, catalog, now, time.Minute)
	require.NoError(t, err)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "data", Clock: clk})
	a, err := audit.NewRecorder("data", writer, audit.WithClock(clk))
	require.NoError(t, err)
	c := &pg.Control{Evidence: pg.Evidence{DB: d.App, Clock: clk, Catalog: catalog}, Audit: a}
	b, err := c.ClaimBaseline(ctx, r.TenantID)
	require.NoError(t, err)
	require.NoError(t, c.StageBaseline(ctx, b, nil, true))
	return c
}
