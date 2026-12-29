//go:build integration

package server

import (
	"context"
	"database/sql"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
)

const (
	archiveRows = 1_000_000
	archiveSpan = 90 * 24 * time.Hour
	archiveDB   = "iot_d365"
)

// TestArchiveScale 使用实际服务、设备可见性 RPC 与 TDengine。批量造数不计入接口耗时。
func TestArchiveScale(t *testing.T) {
	if os.Getenv("IOT_TEST_SUITE") != "load" {
		t.Skip("G5 百万行专项，设置 IOT_TEST_SUITE=load 运行")
	}
	r := newWriterRig(t)
	start := time.Now().UTC().Truncate(time.Millisecond).Add(-archiveSpan)
	catalog := route.Catalog{"d365": {Name: archiveDB, KeepDays: 365}}
	store := pg.Routes{DB: r.pg.Writer}
	_, err := store.Apply(t.Context(), route.State{TenantID: r.tenant, Tier: "d365", Version: 2},
		catalog, start, time.Minute)
	require.NoError(t, err)
	r.run(t, "scale-writer", conf.UnitWriter)
	r.ready(t)
	seed := idgen.NewV7At(start)
	for _, table := range []struct{ name, prefix string }{
		{schema.DeviceLogs, "dlog"}, {schema.JobLogs, "job"}, {schema.OtaLogs, "ota"},
	} {
		r.populateArchive(t, table.name, table.prefix, seed, start)
	}
	api := r.run(t, "scale-reader", conf.UnitAPI)
	conn, err := grpc.NewClient("passthrough:///"+api.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	client := datav1.NewDeviceLogServiceClient(conn)
	p := &principal.Principal{
		Type: principal.TypeUser, ID: idgen.NewString(), TenantID: r.tenant.String(),
		DataScope: principal.ScopeAll, PlatformAdmin: true,
	}
	for _, name := range []string{schema.DeviceLogs, schema.JobLogs, schema.OtaLogs} {
		t.Run(name, func(t *testing.T) {
			page := archivePage(client, "devices/"+r.device.String(), name, start)
			var token string
			durations := make([]time.Duration, 100)
			for i := range durations {
				ctx := r.caller(t, p)
				begin := time.Now()
				ids, next, err := page(ctx, token)
				durations[i] = time.Since(begin)
				require.NoError(t, err)
				require.NotEmpty(t, next)
				require.Len(t, ids, 20)
				for j, mid := range ids {
					require.Equal(t, idgen.Derive(seed, uint32(archiveRows-1-i*20-j)).String(), mid)
				}
				token = next
			}
			slices.Sort(durations)
			t.Logf("90 天 %d 行，100 页 P50=%s P99=%s max=%s", archiveRows, durations[49], durations[98], durations[99])
			require.Less(t, durations[98], 500*time.Millisecond)
		})
	}
}

func (r *writerRig) populateArchive(t *testing.T, table, prefix string, seed uuid.UUID, start time.Time) {
	t.Helper()
	b := &tdx.Batch{
		DB: archiveDB, STable: table, Kind: table, TagNames: []string{"tenant_id", "product_id", "device_id"},
		Tables: []tdx.TableRows{{
			Name: prefix + "_" + idgen.Compact(r.device),
			Tags: []string{idgen.Compact(r.tenant), idgen.Compact(r.product), idgen.Compact(r.device)},
			Rows: make([][]any, 1000),
		}},
	}
	for _, c := range schema.Fixed(table) {
		b.Columns = append(b.Columns, c.Name)
	}
	rows := b.Tables[0].Rows
	for base := 0; base < archiveRows; base += len(rows) {
		for i := range rows {
			n := base + i
			at := start.Add(time.Duration(n) * (archiveSpan / archiveRows))
			mid := idgen.Compact(idgen.Derive(seed, uint32(n)))
			switch table {
			case schema.DeviceLogs:
				rows[i] = []any{at, mid, "info", "motor", "I1", nil, "设备温度正常，保持当前转速", at, false}
			case schema.JobLogs:
				job := idgen.Compact(idgen.Derive(seed, uint32(archiveRows+n)))
				rows[i] = []any{at, mid, job, mid, 1, "message", "succeeded", 100, nil, nil, at, at}
			case schema.OtaLogs:
				rows[i] = []any{at, mid, int64(n + 1), "version_changed", "main", "1", "2", nil, nil, nil, nil, nil, nil}
			}
		}
		result, err := r.admin.WriteBatch(t.Context(), b)
		require.NoError(t, err)
		require.Empty(t, result.Invalid)
		require.Zero(t, result.Expired)
	}
	q := r.query(archiveDB, table, tdx.Agg(tdx.AggCount, "")).TimeRange(start, start.Add(archiveSpan)).Limit(1)
	count, _, err := tdx.QueryRows(t.Context(), r.admin, q, func(row *sql.Rows) (int, error) {
		var n int
		err := row.Scan(&n)
		return n, err
	})
	require.NoError(t, err)
	require.Equal(t, []int{archiveRows}, count)
	t.Logf("%s 已核实 %d 行", table, count[0])
}

type archiveRead func(context.Context, string) ([]string, string, error)

func archivePage(client datav1.DeviceLogServiceClient, parent, table string, at time.Time) archiveRead {
	start, end := timestamppb.New(at), timestamppb.New(at.Add(archiveSpan))
	return func(ctx context.Context, token string) ([]string, string, error) {
		switch table {
		case schema.DeviceLogs:
			r, err := client.ListDeviceLogs(ctx, &datav1.ListDeviceLogsRequest{
				Parent: parent, StartTime: start, EndTime: end, PageToken: token,
			})
			return archiveIDs(r.GetDeviceLogs()), r.GetNextPageToken(), err
		case schema.JobLogs:
			r, err := client.ListJobLogs(ctx, &datav1.ListJobLogsRequest{
				Parent: parent, StartTime: start, EndTime: end, PageToken: token,
			})
			return archiveIDs(r.GetJobLogs()), r.GetNextPageToken(), err
		default:
			r, err := client.ListOtaLogs(ctx, &datav1.ListOtaLogsRequest{
				Parent: parent, StartTime: start, EndTime: end, PageToken: token,
			})
			return archiveIDs(r.GetOtaLogs()), r.GetNextPageToken(), err
		}
	}
}

func archiveIDs[T interface{ GetMid() string }](rows []T) []string {
	ids := make([]string, len(rows))
	for i, r := range rows {
		ids[i] = r.GetMid()
	}
	return ids
}
