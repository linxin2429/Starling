//go:build integration

package data

import (
	"context"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func (f *setup) isolation(t *testing.T) {
	ctx, c, req := seed(t, f.now)
	assertOK(t, f.r.Create(ctx, c, req))
	require.Error(t, f.db.App.Gorm().WithContext(ctx).Raw("SELECT count(*) FROM command").Row().Scan(new(int64)))
	var seen int64
	visible := func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw("SELECT count(*) FROM command WHERE id=?", c.ID).Row().Scan(&seen)
	}
	assertOK(t, f.r.tenant(ctx, c.TenantID, visible))
	require.Equal(t, int64(1), seen)
	assertOK(t, f.r.tenant(ctx, idgen.New(), visible))
	require.Zero(t, seen)
	for _, query := range []string{
		"UPDATE command SET revision=revision+1 WHERE false",
		"DELETE FROM command WHERE false",
		"DELETE FROM broadcast WHERE false",
		"SELECT action FROM script_circuit_override LIMIT 1",
		"SELECT request_hash FROM command_request LIMIT 1",
		"SELECT grant_snapshot FROM command_rule_action LIMIT 1",
		"DELETE FROM command_rule_action WHERE false",
		"SELECT owner FROM command_resend_cursor LIMIT 1",
		"DELETE FROM command_resend_cursor WHERE false",
		"SELECT payload FROM mq_outbox LIMIT 1",
	} {
		err := f.r.platform(ctx, func(_ context.Context, tx *gorm.DB) error { return tx.Exec(query).Error })
		require.Error(t, err, query)
	}
	const comments = `SELECT count(*) FROM pg_class c JOIN pg_attribute a ON c.oid=a.attrelid
    WHERE c.relname IN ('command','broadcast','command_request','command_timer_intent','script_circuit_override','command_rule_action',
        'command_resend_cursor','job','job_execution','job_progress','job_target_upload')
      AND a.attnum>0 AND NOT a.attisdropped
      AND (obj_description(c.oid) IS NULL OR col_description(c.oid,a.attnum) IS NULL
         OR (c.relname IN ('job','job_execution','job_target_upload') AND NOT a.attnotnull
             AND position('空' IN col_description(c.oid,a.attnum))=0)
         OR NOT c.relrowsecurity OR NOT c.relforcerowsecurity)`
	var missing int64
	require.NoError(t, f.db.Migrator.Gorm().WithContext(ctx).Raw(comments).Row().Scan(&missing))
	require.Zero(t, missing)
	require.NoError(t, f.r.tenant(ctx, c.TenantID, func(_ context.Context, tx *gorm.DB) error {
		if err := tx.Exec("SET LOCAL enable_seqscan=off").Error; err != nil {
			return err
		}
		var plan []string
		err := tx.Raw("EXPLAIN SELECT id FROM command WHERE created_at=? AND tenant_id=? AND device_id=? AND numeric_id=?",
			c.CreatedAt, c.TenantID, c.DeviceID, c.NumericID).Scan(&plan).Error
		if err != nil {
			return err
		}
		text := strings.Join(plan, "\n")
		require.Contains(t, text, db.PartitionName("command", c.CreatedAt))
		require.NotContains(t, text, "Append")
		require.Contains(t, text, "Index")
		return nil
	}))
}

func (f *setup) rollback(t *testing.T) {
	ctx, c, req := seed(t, f.now)
	// 事件约束拒绝后，写在前面的幂等键与指令也必须回滚。
	invalid := c
	invalid.Creator = "invalid-actor"
	require.Error(t, f.r.Create(ctx, invalid, req))
	_, err := f.r.Get(ctx, c.Ref)
	require.ErrorIs(t, err, biz.ErrCommandNotFound)
	saved, err := f.r.Request(ctx, c.TenantID, req)
	require.NoError(t, err)
	require.Empty(t, saved)
	assertOK(t, f.r.Create(ctx, c, req))
	_, err = f.r.Change(ctx, c.Ref, func(m *biz.Change) error {
		m.Written(f.now, false)
		return biz.ErrConflict
	})
	require.ErrorIs(t, err, biz.ErrConflict)
	got, err := f.r.Get(ctx, c.Ref)
	assertOK(t, err)
	require.Equal(t, biz.Created, got.State)
	require.NotEmpty(t, got.Payload)
}

func (f *setup) supersession(t *testing.T) {
	ctx, c, req := seed(t, f.now)
	c.Type = biz.Raw
	c.Topic = "/sys/p123456789/dev1/thing/model/down_raw"
	c.PropertyIDs = []string{"light", "fan"}
	assertOK(t, f.r.Create(ctx, c, req))
	newer := c
	newer.CreatedAt = f.now.Add(time.Millisecond)
	newer.UpdatedAt = newer.CreatedAt
	newer.ID = idgen.NewV7At(newer.CreatedAt)
	newer.PropertyIDs = []string{"fan", "speed"}
	assertOK(t, f.r.Create(ctx, newer, biz.Request{}))
	test := func(want bool) {
		t.Helper()
		got, err := f.r.Superseded(ctx, c)
		assertOK(t, err)
		require.Equal(t, want, got)
	}
	test(false)
	_, err := f.r.Change(ctx, newer.Ref, func(m *biz.Change) error { m.Dirty = true; m.UnconfirmedAt = f.now; return nil })
	assertOK(t, err)
	test(true)
	c.PropertyIDs = []string{"light"}
	test(false)
	c.PropertyIDs = []string{"fan"}
	_, err = f.r.Change(ctx, newer.Ref, func(m *biz.Change) error {
		m.Answer(biz.Reply{At: f.now, Code: 200}, f.now)
		return nil
	})
	assertOK(t, err)
	test(true)
	q := biz.Query{
		TenantID: c.TenantID, ProductID: c.ProductID, DeviceID: c.DeviceID,
		From: f.now, Until: newer.CreatedAt, IncludeUntil: true, Type: biz.Raw, Mode: biz.Async, Limit: 10,
	}
	rows, err := f.r.List(ctx, q)
	assertOK(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, newer.ID, rows[0].ID)
	require.Empty(t, rows[1].Payload)
	q.Before, q.BeforeID, q.State = newer.CreatedAt, newer.ID, biz.Created
	rows, err = f.r.List(ctx, q)
	assertOK(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, c.ID, rows[0].ID)
}

func (f *setup) queue(t *testing.T) {
	ctx, c, req := seed(t, f.now)
	c.State = biz.Queued
	c.DispatchUntil = f.now.Add(time.Second)
	assertOK(t, f.r.Create(ctx, c, req))
	k := biz.Key{TenantID: c.TenantID, ID: c.DeviceID}
	rows, err := f.r.Queued(ctx, k, uuid.Nil, 100)
	assertOK(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, c.ID, rows[0].ID)
	evicted, err := f.r.EvictFirst(ctx, k, f.now)
	assertOK(t, err)
	require.Equal(t, uuid.Nil, evicted)
	staleID := idgen.New()
	stale, err := f.r.StaleMembers(ctx, k, []uuid.UUID{c.ID, staleID})
	assertOK(t, err)
	require.Equal(t, []uuid.UUID{staleID}, stale)
	page, err := f.r.QueuePage(ctx, biz.Ref{}, 100)
	assertOK(t, err)
	require.Len(t, page, 1)
	require.Equal(t, c.ID, page[0].ID)
	require.Empty(t, page[0].Payload)
	now := f.now.Add(5 * time.Minute)
	for _, want := range []bool{true, false} {
		changed, err := f.r.RepairTrigger(ctx, c, now, now)
		assertOK(t, err)
		require.Equal(t, want, changed)
	}
	evicted, err = f.r.EvictFirst(ctx, k, now)
	assertOK(t, err)
	require.Equal(t, c.ID, evicted)
	got, err := f.r.Get(ctx, c.Ref)
	assertOK(t, err)
	require.Equal(t, biz.ErrQueueEvicted.Reason(), got.ErrorReason)
	require.Equal(t, int64(1), got.Attempts)
}

func (f *setup) intents(t *testing.T) {
	ctx, c, _ := seed(t, f.now)
	retry := biz.Intent{TenantID: c.TenantID, Kind: biz.TimerRetry, Version: 1, Key: c.ID.String(), FireAt: f.now}
	for range 2 {
		assertOK(t, f.r.SaveIntent(ctx, retry))
	}
	at := f.now.Add(time.Hour)
	filter := biz.IntentFilter{TenantID: c.TenantID, At: at, Limit: 20}
	list, err := f.r.DueIntents(ctx, filter)
	assertOK(t, err)
	require.Len(t, list, 1)
	tenants, err := f.r.RetryTenants(ctx, at, uuid.Nil, 100)
	assertOK(t, err)
	require.Contains(t, tenants, c.TenantID)
	assertOK(t, f.r.ResolveIntents(ctx, []biz.Resolution{{Intent: list[0], Reason: "UNAVAILABLE", RetryAt: at}}))
	filter.At = at.Add(-time.Minute)
	none, err := f.r.DueIntents(ctx, filter)
	assertOK(t, err)
	require.Empty(t, none)
	filter.At = at
	list, err = f.r.DueIntents(ctx, filter)
	assertOK(t, err)
	require.Len(t, list, 1)
	require.Equal(t, int64(1), list[0].Attempts)
	assertOK(t, f.r.ResolveIntents(ctx, []biz.Resolution{{Intent: list[0], Reason: "INVALID_ARGUMENT", Quarantine: true}}))
	stats, err := f.r.Stats(ctx, at)
	assertOK(t, err)
	require.Positive(t, stats.Quarantined)
	require.Positive(t, stats.Pending)
	require.Positive(t, stats.Lag[biz.TimerExpire])
	filter.TenantID, filter.Paused = uuid.Nil, []uuid.UUID{c.TenantID}
	list, err = f.r.DueIntents(ctx, filter)
	assertOK(t, err)
	require.NotEmpty(t, list)
	results := make([]biz.Resolution, len(list))
	for i := range list {
		results[i].Intent = list[i]
	}
	assertOK(t, f.r.ResolveIntents(ctx, results))
}

func (f *setup) management(t *testing.T) {
	ctx, c, req := seed(t, f.now)
	key := biz.Key{TenantID: c.TenantID, ID: c.ProductID}
	intervention, err := f.r.Circuit(ctx, key)
	assertOK(t, err)
	require.Zero(t, intervention.Revision)
	for i, action := range []string{biz.CircuitOpen, biz.CircuitReset} {
		intervention, err = f.r.Override(ctx, biz.Circuit{Key: key, Action: action, Version: 2, UpdatedAt: f.now, Updater: c.Creator})
		assertOK(t, err)
		require.Equal(t, int64(i+1), intervention.Revision)
		got, err := f.r.Circuit(ctx, key)
		assertOK(t, err)
		require.Equal(t, action, got.Action)
	}
	b := biz.Broadcast{
		Key: biz.Key{ID: c.ID, TenantID: c.TenantID}, ProductID: c.ProductID, ProductKey: c.ProductKey,
		Path: "update", Topic: "/broadcast/p123456789/update", ContentJSON: biz.RecordJSON([]byte{0xff}), PayloadSize: 1,
		CreatedAt: c.CreatedAt, Creator: c.Creator, Nodes: 2,
	}
	assertOK(t, f.r.CreateBroadcast(ctx, b, req))
	b.Responded, b.Recipients, b.FinishedAt = 1, 12, f.now
	finished, err := f.r.FinishBroadcast(ctx, b)
	assertOK(t, err)
	require.False(t, finished.AuditedAt.IsZero())
	b.Recipients = 100
	_, err = f.r.FinishBroadcast(ctx, b)
	assertOK(t, err)
	got, err := f.r.GetBroadcast(ctx, b.Key)
	assertOK(t, err)
	require.Equal(t, int64(12), got.Recipients)
	list, err := f.r.ListBroadcasts(ctx, biz.Query{
		TenantID: c.TenantID, From: f.now.Add(-time.Minute),
		Until: f.now.Add(time.Minute), ExcludeFrom: true, Limit: 1,
	})
	assertOK(t, err)
	require.Len(t, list, 1)
	require.Equal(t, got.ContentJSON, list[0].ContentJSON)
	assertOK(t, f.r.AuditTask(ctx, "finalize.command", "instance1", "started", biz.Work{Processed: 4}))
}

func (f *setup) scan(t *testing.T) {
	ctx, c, req := seed(t, f.now)
	assertOK(t, f.r.Create(ctx, c, req))
	end := f.now.Add(2 * time.Hour)
	for _, kind := range []string{biz.SweepDeadline, biz.SweepCreated, biz.SweepBroadcast} {
		rows, err := f.r.Scan(ctx, kind, biz.Pending{}, end, end, 100)
		assertOK(t, err)
		if kind == biz.SweepBroadcast {
			continue
		}
		require.NotEmpty(t, rows)
		after, err := f.r.Scan(ctx, kind, rows[len(rows)-1], end, end, 100)
		assertOK(t, err)
		require.Empty(t, after)
	}
	n, err := f.r.Purge(ctx, end, 100)
	assertOK(t, err)
	require.Positive(t, n)
}

// 写出结果未知的服务调用在十分钟内只等待回证，重新投递和触发点修复都跳过它，期满后才领取并终结。
func (f *setup) awaiting(t *testing.T) {
	end := f.now.Add(rulecommand.RetryWindow)
	for _, tc := range []struct {
		kind    biz.Kind
		method  string
		marker  time.Time
		skipped bool
	}{
		{biz.Invoke, "thing.service.reboot", f.now, true},
		{biz.Invoke, "thing.service.reboot", time.Time{}, false},
		{biz.Set, "thing.property.set", f.now, false},
		{biz.Custom, "", f.now, false},
	} {
		ctx, c, req := seed(t, f.now)
		c.Type, c.Method, c.UnconfirmedAt = tc.kind, tc.method, tc.marker
		assertOK(t, f.r.Create(ctx, c, req))
		_, err := f.r.Change(ctx, c.Ref, func(m *biz.Change) error {
			m.State, m.Dirty = biz.Created, true
			return nil
		})
		assertOK(t, err)
		scanned := func(now time.Time) bool {
			rows, err := f.r.Scan(ctx, biz.SweepCreated, biz.Pending{}, now, now, 500)
			assertOK(t, err)
			return slices.ContainsFunc(rows, func(p biz.Pending) bool { return p.ID == c.ID })
		}
		before := end.Add(-time.Millisecond)
		require.Equal(t, !tc.skipped, scanned(before), tc.method)
		require.True(t, scanned(end), tc.method)
		_, err = f.r.Change(ctx, c.Ref, func(m *biz.Change) error {
			m.State, m.Dirty = biz.Queued, true
			return nil
		})
		assertOK(t, err)
		page, err := f.r.QueuePage(ctx, biz.Ref{}, 500)
		assertOK(t, err)
		i := slices.IndexFunc(page, func(row biz.Command) bool { return row.ID == c.ID })
		require.GreaterOrEqual(t, i, 0)
		require.Equal(t, c.Method, page[i].Method)
		require.True(t, tc.marker.Equal(page[i].UnconfirmedAt))
		repaired, err := f.r.RepairTrigger(ctx, c, before, end)
		assertOK(t, err)
		require.Equal(t, !tc.skipped, repaired, tc.method)
		if tc.skipped {
			repaired, err = f.r.RepairTrigger(ctx, c, end, end)
			assertOK(t, err)
			require.True(t, repaired)
		}
		_, err = f.r.Change(ctx, c.Ref, func(m *biz.Change) error {
			m.Expire(biz.Async, c.Deadline)
			return nil
		})
		assertOK(t, err)
	}
}

func (f *setup) replies(t *testing.T) {
	for _, code := range []int32{math.MinInt32, -1, 0, 200, math.MaxInt32} {
		ctx, c, req := seed(t, f.now)
		c.Mode, c.Type, c.Method = biz.Sync, biz.Fetch, "thing.property.get"
		c.Topic = "/sys/p123456789/dev1/thing/property/get"
		c.ParamsJSON = `["light"]`
		assertOK(t, f.r.Create(ctx, c, req))
		_, err := f.r.Change(ctx, c.Ref, func(m *biz.Change) error {
			m.Expire(biz.Sync, c.Deadline)
			return nil
		})
		assertOK(t, err)
		result, err := f.r.Change(ctx, c.Ref, func(m *biz.Change) error {
			m.Answer(biz.Reply{At: c.Deadline, Code: code, Message: "ok\x00", Output: []byte{0xff}}, c.Deadline)
			return nil
		})
		assertOK(t, err)
		require.Equal(t, biz.Timeout, result.State)
		require.Equal(t, int64(3), result.Revision)
		require.NotContains(t, result.ReplyMessage, "\x00")
		require.Contains(t, result.OutputJSON, "base64")
		if code < 0 {
			require.Equal(t, int32(400), result.ReplyCode)
		} else {
			require.Equal(t, code, result.ReplyCode)
		}
	}
}

func (f *setup) plans(t *testing.T) {
	// 此库只有少量测试行。排除顺序扫描和显式排序，核实真实平台角色下谓词可使用预期部分索引。
	require.NoError(t, f.r.platform(t.Context(), func(_ context.Context, tx *gorm.DB) error {
		for _, setting := range []string{"SET LOCAL enable_seqscan=off", "SET LOCAL enable_sort=off"} {
			if err := tx.Exec(setting).Error; err != nil {
				return err
			}
		}
		for _, tc := range []struct {
			index, stmt string
			partitioned bool
		}{
			{
				"idx_command_open_deadline_at",
				`SELECT id FROM command WHERE state IN ('created','queued','sent','delivered') AND deadline_at<now() ORDER BY deadline_at LIMIT 500`, true,
			},
			{
				"idx_command_open_device",
				`SELECT tenant_id,device_id,id FROM command WHERE state='queued' ORDER BY tenant_id,device_id,id LIMIT 500`, true,
			},
			{
				"idx_command_created_at_undispatched",
				`SELECT tenant_id,id,mode,created_at FROM command WHERE state='created' AND mode='async' AND created_at<now()
				AND (dispatch_until IS NULL OR dispatch_until<=now()) ` + readyForQueue +
					strings.ReplaceAll(settled, "?", "now()") + ` ORDER BY created_at,id LIMIT 500`, true,
			},
			{
				"idx_command_timer_intent_next_attempt_at",
				`SELECT id FROM command_timer_intent WHERE quarantined_at IS NULL AND next_attempt_at<=now() AND kind<>'retry' ORDER BY next_attempt_at,id LIMIT 100`, false,
			},
			{
				"idx_command_timer_intent_tenant_id_next_attempt_at",
				`SELECT tenant_id FROM command_timer_intent WHERE kind='retry' AND quarantined_at IS NULL AND next_attempt_at<=now() ORDER BY tenant_id LIMIT 200`, false,
			},
		} {
			expected := tc.index
			if tc.partitioned {
				err := tx.Raw(`SELECT i.inhrelid::regclass::text FROM pg_inherits i JOIN pg_index idx ON idx.indexrelid=i.inhrelid
				WHERE i.inhparent=?::regclass AND idx.indrelid=?::regclass AND idx.indpred IS NOT NULL`, tc.index, db.PartitionName("command", f.now)).Row().Scan(&expected)
				if err != nil {
					return err
				}
			}
			var plan []string
			if err := tx.Raw("EXPLAIN (ANALYZE, BUFFERS) " + tc.stmt).Scan(&plan).Error; err != nil {
				return err
			}
			text := strings.Join(plan, "\n")
			require.Contains(t, text, expected, tc.index)
			require.Contains(t, text, "Execution Time")
		}
		return nil
	}))
}
