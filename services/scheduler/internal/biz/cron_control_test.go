package biz

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/cronexpr"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
)

type calendarMock struct {
	CronRepo
	CronAudit
	clk                       *clock.Fake
	plan                      *CronSchedule
	through                   int64
	rows                      []Occurrence
	proof                     *TimerProof
	request                   RequestKey
	first                     *CronResult
	writes, conflicts, audits int
	err                       error
}

func (m *calendarMock) ReadCron(context.Context, CronKey) (*CronSchedule, error) {
	return m.plan, m.err
}

func (m *calendarMock) LockCron(context.Context, CronKey) (*CronSchedule, error) {
	return m.plan, m.err
}

func (m *calendarMock) ClaimRequest(_ context.Context, k RequestKey, _ time.Time) (*CronResult, error) {
	if m.request == k && m.first != nil {
		return m.first, nil
	}
	return nil, m.err
}

func (m *calendarMock) FinishRequest(_ context.Context, k RequestKey, r CronResult, _ time.Time) error {
	m.request, m.first = k, &r
	return m.err
}

func (m *calendarMock) SaveCron(_ context.Context, writes []*CronWrite, _ int64) error {
	if m.conflicts > 0 {
		m.conflicts--
		return ErrConcurrentCreate
	}
	m.writes += len(writes)
	for _, w := range writes {
		m.plan = w.Plan
	}
	return m.err
}

func (m *calendarMock) Change(context.Context, *CronSchedule, *CronSchedule, bool, Outcome) error {
	m.audits++
	return m.err
}

func (m *calendarMock) ReadTimer(context.Context, TimerKey) (*TimerProof, error) {
	return m.proof, m.err
}

func (m *calendarMock) History(_ context.Context, w CronRange) (int64, []Occurrence, error) {
	var rows []Occurrence
	for i := range m.rows {
		r := m.rows[i]
		if r.Seq <= w.AfterSeq || (w.ThroughSeq != nil && r.Seq > *w.ThroughSeq) {
			continue
		}
		rows = append(rows, r)
		if len(rows) >= int(w.Limit) {
			break
		}
	}
	return m.through, rows, m.err
}

func newControl(t *testing.T) (*Calendar, *calendarMock, CronChange) {
	t.Helper()
	c, p := testCron(t)
	mock := &calendarMock{clk: clock.NewFake(*p.StartAt)}
	codec, err := pagination.NewCodec(bytes.Repeat([]byte{7}, 32))
	require.NoError(t, err)
	reg := newBook().registrar(mock.clk, 10)
	calendar := NewCalendar(reg, CronOptions{
		Enabled: true, Quota: 2, Catalog: c, Repo: mock, Audit: mock, Pagination: codec,
	})
	return calendar, mock, CronChange{CronKey: p.CronKey, Definition: p.Definition, RequestID: uuid.New()}
}

func TestChangeValidation(t *testing.T) {
	c, m, base := newControl(t)
	for _, tc := range []struct {
		name   string
		mutate func(*CronChange)
	}{
		{"owner", func(r *CronChange) { r.Owner = "alarm" }},
		{"system", func(r *CronChange) { r.System = true }},
		{"tenant", func(r *CronChange) { r.TenantID = uuid.Nil }},
		{"invalid key", func(r *CronChange) { r.Name = "not-an-id" }},
		{"upper case", func(r *CronChange) { r.Name = "019FA010-BAAA-7000-8000-000000000001" }},
		{"request version", func(r *CronChange) { r.RequestID = idgen.New() }},
		{"revision", func(r *CronChange) { r.Revision = 0 }},
		{"max revision", func(r *CronChange) { r.Revision = -1; r.Disable = true }},
		{"no start", func(r *CronChange) { r.StartAt = nil }},
		{"submicrosecond", func(r *CronChange) { r.StartAt = new(r.StartAt.Add(time.Nanosecond)) }},
		{"year bound", func(r *CronChange) { r.StartAt = new(time.Date(9999, 12, 31, 23, 59, 0, 0, time.UTC)) }},
		{"calendar", func(r *CronChange) { r.Expression = "0 0 30 2 *" }},
		{"version", func(r *CronChange) { r.TimeZone = "Asia/Shanghai"; r.TZDBVersion = "old" }},
		{"zone", func(r *CronChange) { r.TZDBVersion = cronexpr.Version; r.TimeZone = "Local" }},
		{"payload", func(r *CronChange) { r.Payload = make([]byte, 4097) }},
		{"policy", func(r *CronChange) { r.Policy = "bogus" }},
		{"data must coalesce", func(r *CronChange) { r.Owner = "data" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := base
			tc.mutate(&r)
			_, err := c.Change(t.Context(), r)
			require.Error(t, err)
		})
	}
	require.Zero(t, m.writes)
	require.Zero(t, m.audits)
	require.Empty(t, c.quota.states)
}

func TestControlRetryReplayAndDisable(t *testing.T) {
	ctx := t.Context()
	c, m, r := newControl(t)
	_, err := c.GetCron(ctx, r.CronKey)
	require.True(t, errorx.IsReason(err, errorx.ReasonNotFound))
	c.cron.Enabled = false
	_, err = c.Change(ctx, r)
	require.True(t, errorx.IsReason(err, errorx.ReasonPreconditionFailed))
	c.cron.Enabled = true
	m.conflicts = 3
	_, err = c.Change(ctx, r)
	require.True(t, errorx.IsReason(err, errorx.ReasonUnavailable))
	r.TZDBVersion = ""
	m.conflicts = 2
	created, err := c.Change(ctx, r)
	require.NoError(t, err)
	require.True(t, created.Active)
	require.Equal(t, Created, created.Outcome)
	require.Equal(t, "UTC", m.plan.TZDBVersion)
	require.Equal(t, 1, m.audits)
	r.TraceParent = ""
	replay, err := c.Change(ctx, r)
	require.NoError(t, err)
	require.Equal(t, created, replay)
	require.Equal(t, 1, m.audits)
	require.Equal(t, 1, m.writes)
	c.cron.Enabled = false
	cancel := CronChange{CronKey: r.CronKey, Disable: true, Definition: Definition{Revision: 1}}
	res, err := c.Change(ctx, cancel)
	require.NoError(t, err)
	require.False(t, res.Active)
	require.Nil(t, res.NextAt)
	require.Equal(t, DisableSucceeded, res.Outcome)
	p, err := c.GetCron(ctx, r.CronKey)
	require.NoError(t, err)
	require.Equal(t, Disabled, p.State)
	require.EqualValues(t, 1, p.LastSeq)
	m.err = errors.New("unavailable")
	_, err = c.Change(ctx, cancel)
	require.ErrorIs(t, err, m.err)
	_, err = c.GetCron(ctx, r.CronKey)
	require.ErrorIs(t, err, m.err)
	_, err = c.History(ctx, CronQuery{CronKey: r.CronKey})
	require.ErrorIs(t, err, m.err)
	require.ErrorIs(t, storeError(context.Canceled), context.Canceled)
	require.ErrorIs(t, storeError(context.DeadlineExceeded), context.DeadlineExceeded)
}

func TestTimerEvidence(t *testing.T) {
	ctx := t.Context()
	c, m, r := newControl(t)
	key := TimerKey{TenantID: r.TenantID, Owner: r.Owner, Key: Key{Kind: "wait", Name: r.Name}}
	_, err := c.GetTimer(ctx, key)
	require.True(t, errorx.IsReason(err, errorx.ReasonNotFound))
	p := &TimerProof{
		TimerKey: key, Version: 1, State: Pending, FireID: idgen.New(), FireAt: r.StartAt, ScheduledAt: r.StartAt,
	}
	require.NoError(t, p.Prove("system:rule", nil))
	empty := sha256.Sum256(nil)
	require.Equal(t, empty[:], p.PayloadDigest)
	p.State, p.EndedAt = Fired, r.StartAt
	require.True(t, errorx.IsReason(p.Prove("system:rule", nil), errorx.ReasonPreconditionFailed))
	require.NoError(t, p.Prove("system:scheduler", r.Payload))
	m.proof = p
	proof, err := c.GetTimer(ctx, key)
	require.NoError(t, err)
	require.Equal(t, p, proof)
	p.FireAt = nil
	require.Error(t, p.Prove("system:scheduler", nil))
	p.State = Canceled
	require.NoError(t, p.Prove("system:rule", nil))
	require.Empty(t, p.PayloadDigest)
	require.Equal(t, uuid.Nil, p.FireID)
	require.Nil(t, p.ScheduledAt)
	m.clk.Advance(Retention)
	_, err = c.GetTimer(ctx, key)
	require.True(t, errorx.IsReason(err, errorx.ReasonNotFound))
	p.Version = 0
	require.Error(t, p.Prove("system:scheduler", nil))
	m.err = context.Canceled
	_, err = c.GetTimer(ctx, key)
	require.ErrorIs(t, err, context.Canceled)
	key.TenantID = uuid.Nil
	_, err = c.GetTimer(ctx, key)
	require.Error(t, err)
}

func TestTimerKinds(t *testing.T) {
	k := Key{Name: idgen.NewString()}
	for owner, kinds := range map[string][]string{"rule": {"wait", "delay"}, "alarm": {"escalation", "storm"}} {
		for _, kind := range kinds {
			k.Kind = kind
			require.NoError(t, validateTimer(owner, k, new(int64(1)), "version", 0))
			require.Error(t, validateTimer(owner, k, nil, "max_version", 0))
			require.Error(t, validateTimer(owner, k, new(int64(0)), "version", 1))
		}
	}
	for _, tc := range [][2]string{
		{"rule", "storm"}, {"alarm", "delay"}, {"data", "wait"}, {"rule", "cron"}, {"rule", "orphan_check"},
	} {
		k.Kind = tc[1]
		require.Error(t, validateWait(tc[0], k, ""))
	}
	for _, kind := range []string{CronKind, InspectionKind} {
		k.Kind = kind
		require.Error(t, validateTimer("command", k, new(int64(1)), "version", 0))
	}
	k.Kind, k.Name = "wait", "uppercase"
	require.Error(t, validateWait("rule", k, ""))
	k.Name = InspectionKind
	require.Error(t, validateTimer("processor", k, nil, "version", 0))
}

func TestPagingScopeAndMissing(t *testing.T) {
	c, m, r := newControl(t)
	ctx := t.Context()
	q := CronQuery{CronKey: r.CronKey, PageSize: 2}
	m.through = 15
	m.rows = []Occurrence{{Seq: 2}, {Seq: 5}, {Seq: 6}, {Seq: 8}}
	start, err := c.History(ctx, q)
	require.NoError(t, err)
	require.NotEmpty(t, start.NextToken)
	require.Equal(t, m.rows[:2], start.Rows)
	require.Equal(t, []Missing{{1, 1}, {3, 4}}, start.Missing)
	m.through = 17
	m.rows = append(m.rows, Occurrence{Seq: 16})
	q.PageToken = start.NextToken
	// 轮换期间旧签名继续生效，新记录不能扩大本轮上界。
	c.cron.Pagination, err = pagination.NewCodec(bytes.Repeat([]byte{8}, 32),
		pagination.WithPreviousKeys(bytes.Repeat([]byte{7}, 32)))
	require.NoError(t, err)
	end, err := c.History(ctx, q)
	require.NoError(t, err)
	require.EqualValues(t, 15, end.ThroughSeq)
	require.Empty(t, end.NextToken)
	require.Equal(t, m.rows[2:4], end.Rows)
	require.Equal(t, []Missing{{7, 7}, {9, 15}}, end.Missing)
	for _, mutate := range []func(*CronQuery){
		func(q *CronQuery) { q.AfterSeq++ },
		func(q *CronQuery) { q.Owner = "data" },
		func(q *CronQuery) { q.TenantID = idgen.New() },
		func(q *CronQuery) { q.Name = idgen.NewString() },
		func(q *CronQuery) { q.PageToken += "a" },
	} {
		other := q
		mutate(&other)
		_, err = c.History(ctx, other)
		require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	}
	m.through = 10
	_, err = c.History(ctx, q)
	require.True(t, errorx.IsReason(err, errorx.ReasonConflict))
	m.clk.Advance(pageLifetime)
	_, err = c.History(ctx, q)
	require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	q.PageToken, q.AfterSeq = "", -1
	_, err = c.History(ctx, q)
	require.Error(t, err)
	q.AfterSeq = 0
	m.rows = []Occurrence{{Seq: 2}, {Seq: 2}}
	_, err = c.History(ctx, q)
	require.True(t, errorx.IsReason(err, errorx.ReasonPreconditionFailed))
	m.rows = nil
	p, err := c.History(ctx, q)
	require.NoError(t, err)
	require.Equal(t, []Missing{{1, 10}}, p.Missing)
}

func TestInvalidKeysets(t *testing.T) {
	c, m, r := newControl(t)
	q := CronQuery{CronKey: r.CronKey}
	for _, set := range [][]string{
		{"1"},
		{"a", "5", "6", "7", "8"},
		{"0", "3", "0", "1", "2"},
		{"3", "1", "0", "1", "2"},
		{"2", "3", "0", "1", "2"},
	} {
		token, err := c.cron.Pagination.NextKeyset(true, set, q.filter())
		require.NoError(t, err)
		q.PageToken = token
		_, err = q.scope(c.cron.Pagination, m.clk.Now())
		require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	}
	_, err := q.scope(nil, m.clk.Now())
	require.ErrorIs(t, err, ErrUnavailable)
}

// FuzzCronCursor 验证签名绑定、原窗口和恢复位置。无效游标不应产生候选查询。
func FuzzCronCursor(f *testing.F) {
	codec, err := pagination.NewCodec(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		f.Fatal(err)
	}
	now := time.Date(2026, 11, 30, 23, 59, 0, 0, time.UTC)
	q := CronQuery{CronKey: CronKey{
		Owner: "rule", TenantID: uuid.MustParse("00000000-0000-7000-8000-000000000003"),
		Name: "00000000-0000-7000-8000-000000000004",
	}, AfterSeq: 3}
	scope, err := q.scope(codec, now)
	if err != nil {
		f.Fatal(err)
	}
	valid, err := codec.NextKeyset(true, scope.keyset(4, 11), q.filter())
	if err != nil {
		f.Fatal(err)
	}
	f.Add(valid, int64(0))
	f.Add(valid, int64(pageLifetime))
	f.Add("malformed", int64(-1))
	f.Add(strings.Repeat("a", 5000), int64(1))
	f.Fuzz(func(t *testing.T, token string, elapsed int64) {
		if token == "" {
			return
		}
		test := q
		test.PageToken = token
		w, err := test.scope(codec, now.Add(time.Duration(elapsed)))
		if err != nil {
			require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
			return
		}
		if w.AfterSeq != 4 || w.ThroughSeq == nil || *w.ThroughSeq != 11 || !w.From.Equal(scope.From) ||
			!w.To.Equal(scope.To) || elapsed >= int64(pageLifetime) {
			t.Fatal("解码后的原始截止、位置或时间窗口错误")
		}
	})
}
