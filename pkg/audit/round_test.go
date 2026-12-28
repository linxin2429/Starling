package audit_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
)

type roundFixture struct {
	*audit.Round
	opts   audit.RoundOptions
	clk    *clock.Fake
	driver *dbtest.Driver
}

func newScan(t *testing.T, period time.Duration) *roundFixture {
	t.Helper()
	fake := dbtest.New()
	app, err := db.FromSQLDB(fake.Open(), db.Config{})
	require.NoError(t, err)
	t.Cleanup(app.Close)
	clk := clock.NewFake(now)
	w := outbox.NewWriter(outbox.WriterOptions{Service: "rule", Clock: clk})
	rec, err := audit.NewRecorder("rule", w, audit.WithClock(clk))
	require.NoError(t, err)
	opts := audit.RoundOptions{App: app, Recorder: rec, Scope: "dispatch_due", Instance: "worker-2", Period: period}
	r, err := audit.NewRound(opts)
	require.NoError(t, err)
	return &roundFixture{Round: r, opts: opts, driver: fake, clk: clk}
}

func (f *roundFixture) events(t *testing.T) []*eventv1.AuditRecord {
	t.Helper()
	var events []*eventv1.AuditRecord
	for _, call := range f.driver.Calls() {
		if strings.HasPrefix(call.SQL, "SELECT set_config") {
			require.Equal(t, []any{audit.PlatformTenantID, "off"}, call.Args)
		}
		if !strings.HasPrefix(call.SQL, "INSERT INTO mq_outbox") {
			continue
		}
		require.Positive(t, call.Tx)
		require.Equal(t, uuid.MustParse(audit.PlatformTenantID), call.Args[1])
		require.Equal(t, mq.AuditSubject("rule", "scan", f.opts.Scope), call.Args[2])
		require.Equal(t, audit.CEType, call.Args[3])
		require.NotContains(t, call.Args[4], "traceparent")
		require.NotContains(t, call.Args[4], "baggage")
		b, ok := call.Args[5].([]byte)
		require.True(t, ok)
		rec := &eventv1.AuditRecord{}
		require.NoError(t, proto.Unmarshal(b, rec))
		require.Equal(t, uuid.MustParse(rec.GetId()), call.Args[0])
		events = append(events, rec)
	}
	return events
}

func TestRoundStartsBeforeReadAndSummarizes(t *testing.T) {
	f := newScan(t, 0)
	actor := &principal.Principal{Type: principal.TypeUser, ID: userA, TenantID: tenantA, Name: "敏感资料"}
	ctx := serverCtx(actor, "/iot.testing.v1.EchoService/Echo")
	id := idgen.NewV7At(now)
	o := f.opts
	o.IDs = idgen.NewSequence(id)
	r, err := audit.NewRound(o)
	require.NoError(t, err)
	err = r.RunStats(ctx, func(ctx context.Context, page func(int64, error)) (audit.RoundStats, error) {
		_, ok := db.TxFromContext(ctx)
		require.False(t, ok)
		require.Len(t, f.driver.Txs(), 1)
		require.True(t, f.driver.Txs()[0].Committed)
		require.Len(t, f.events(t), 1)
		page(3, nil)
		page(0, nil)
		page(2, nil)
		f.clk.Advance(time.Second)
		return audit.RoundStats{Processed: 3, Skipped: 1, Duplicate: 1, Deleted: 8, WindowEnd: now.In(time.FixedZone("local", 3600))}, nil
	})
	require.NoError(t, err)
	require.NoError(t, r.Close(ctx))
	pair := f.events(t)
	require.Len(t, pair, 2)
	require.NotEqual(t, pair[0].GetId(), pair[1].GetId())
	for _, rec := range pair {
		require.Equal(t, audit.PlatformTenantID, rec.GetTenantId())
		require.Equal(t, "rule", rec.GetActor().GetId())
		require.Empty(t, rec.GetActorTenantId())
		require.Empty(t, rec.GetRequestId())
		require.Empty(t, rec.GetTraceId())
		require.Empty(t, rec.GetClientIp())
		require.Empty(t, rec.GetMethod())
		require.Empty(t, rec.GetPermission())
		require.Equal(t, "rule.iot/Scan", rec.GetResourceType())
		require.Equal(t, "scans/"+id.String(), rec.GetResourceName())
		require.Equal(t, eventv1.AuditRecord_RESULT_SUCCEEDED, rec.GetResult())
		require.Empty(t, rec.GetErrorReason())
	}
	begin, end := pair[0].GetNewValue().AsMap(), pair[1].GetNewValue().AsMap()
	require.Equal(t, "STARTED", begin["state"])
	require.NotContains(t, begin, "finished_at")
	require.NotContains(t, begin, "window_end")
	require.Equal(t, map[string]any{
		"round_id": id.String(), "started_at": now.Format(time.RFC3339Nano), "finished_at": f.clk.Now().Format(time.RFC3339Nano),
		"instance": "worker-2", "scope": "dispatch_due", "state": "SUCCEEDED", "reason": "", "canceled": false,
		"pages": 3.0, "empty_pages": 1.0, "rows": 5.0, "errors": 0.0, "window_end": now.Format(time.RFC3339Nano),
		"processed": 3.0, "skipped": 1.0, "lost": 0.0, "failed": 0.0, "duplicate": 1.0, "deleted": 8.0,
	}, end)
}

func TestRoundPeriodAndExplicitFlush(t *testing.T) {
	f := newScan(t, 15*time.Second)
	ctx := t.Context()
	require.NoError(t, f.Flush(ctx))
	require.Empty(t, f.events(t))
	empty := func(context.Context) (int64, error) { return 0, nil }
	require.NoError(t, f.Run(ctx, empty))
	f.clk.Advance(15*time.Second - time.Nanosecond)
	cause := errors.New("private database details")
	err := f.RunStats(ctx, func(_ context.Context, page func(int64, error)) (audit.RoundStats, error) {
		page(5, nil)
		page(-1, cause)
		return audit.RoundStats{Lost: 1, Failed: 1, WindowEnd: now}, cause
	})
	require.ErrorIs(t, err, cause)
	require.Len(t, f.events(t), 1)
	f.clk.Advance(time.Nanosecond)
	require.NoError(t, f.Run(ctx, empty))
	records := f.events(t)
	require.Len(t, records, 3)
	require.Equal(t, records[0].GetResourceName(), records[1].GetResourceName())
	require.NotEqual(t, records[0].GetResourceName(), records[2].GetResourceName())
	require.Equal(t, eventv1.AuditRecord_RESULT_FAILED, records[1].GetResult())
	require.Equal(t, errorx.ReasonInternal, records[1].GetErrorReason())
	require.NotContains(t, records[1].String(), cause.Error())
	values := records[1].GetNewValue().AsMap()
	require.Equal(t, "FAILED", values["state"])
	require.Equal(t, 3.0, values["pages"])
	require.Equal(t, 1.0, values["empty_pages"])
	require.Equal(t, 5.0, values["rows"])
	require.Equal(t, 1.0, values["errors"])
	require.Equal(t, 1.0, values["failed"])
	require.Equal(t, 1.0, values["lost"])
	require.NotContains(t, values, "window_end")
	require.NoError(t, f.Flush(ctx))
	require.NoError(t, f.Close(ctx))
	require.NoError(t, f.Close(ctx))
	require.Error(t, f.Run(ctx, empty))
	require.Len(t, f.events(t), 4)
}

func TestRoundCancellationAndReasons(t *testing.T) {
	for _, tc := range []struct {
		name, state, reason string
		failure             error
		cancel              bool
	}{
		{"现场取消", "CANCELED", errorx.ReasonCanceled, nil, true},
		{"取消遮蔽数据库错误", "CANCELED", errorx.ReasonCanceled, errors.New("secret"), true},
		{"服务取消", "CANCELED", errorx.ReasonCanceled, errorx.Canceled("JOB_CANCELED", "secret"), false},
		{"超时", "FAILED", errorx.ReasonTimeout, context.DeadlineExceeded, false},
		{"业务原因", "FAILED", "SCAN_LOST_LEASE", errorx.Aborted("SCAN_LOST_LEASE", "secret"), false},
		{"不合法原因", "FAILED", errorx.ReasonInternal, errorx.Internal("secret value", "secret"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newScan(t, 0)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			err := f.RunPages(ctx, func(_ context.Context, page func(int64, error)) error {
				page(3, nil)
				if tc.cancel {
					cancel()
				}
				return tc.failure
			})
			require.Error(t, err)
			records := f.events(t)
			require.Len(t, records, 2)
			end := records[1]
			require.Equal(t, tc.reason, end.GetErrorReason())
			require.NotContains(t, end.String(), "secret")
			v := end.GetNewValue().AsMap()
			require.Equal(t, tc.state, v["state"])
			require.Equal(t, tc.state == "CANCELED", v["canceled"])
			require.Equal(t, 1.0, v["errors"])
			require.Equal(t, 1.0, v["pages"])
			require.Equal(t, 3.0, v["rows"])
		})
	}
}
