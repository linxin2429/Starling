package outbox

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
)

// prioStore 在 memStore 的统计上附加优先记录的最老写入时间。
type prioStore struct {
	*memStore
	oldest time.Time
}

func (s prioStore) stats(ctx context.Context) (stats, error) {
	st, err := s.memStore.stats(ctx)
	st.priorityOldest = s.oldest
	return st, err
}

func TestRelayPriorityLag(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(now)
	tests := []struct {
		name     string
		priority []string
		oldest   time.Time
		want     float64
	}{
		{"有积压的优先记录", []string{"dom.device.device.access_revoked"}, now.Add(-12 * time.Second), 12},
		{"没有优先记录", []string{"dom.device.device.access_revoked"}, time.Time{}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			st := prioStore{memStore: newMemStore(), oldest: tt.oldest}
			m := mq.NewMetrics(prometheus.NewRegistry())
			r, err := NewRelay(placeholderDB, &fakePublisher{}, &fakeElector{}, "device",
				RelayConfig{PrioritySubjects: tt.priority}, WithLogger(quiet()), WithMetrics(m), WithClock(clk))
			require.NoError(t, err)
			assert.Equal(t, tt.priority, r.store.(pgStore).priority, "优先 subject 传给存储")
			r.store = st
			m.OutboxPriorityLag("device").Set(-1)
			r.refreshStats(t.Context())
			assert.InDelta(t, tt.want, testutil.ToFloat64(m.OutboxPriorityLag("device")), 0)
		})
	}

	// 未配置时不输出该指标。
	reg := prometheus.NewRegistry()
	m := mq.NewMetrics(reg)
	r, err := NewRelay(placeholderDB, &fakePublisher{}, &fakeElector{}, "device", RelayConfig{},
		WithLogger(quiet()), WithMetrics(m), WithClock(clk))
	require.NoError(t, err)
	r.store = prioStore{memStore: newMemStore(), oldest: now.Add(-time.Minute)}
	r.refreshStats(t.Context())
	n, err := testutil.GatherAndCount(reg, "iot_mq_outbox_priority_lag_seconds")
	require.NoError(t, err)
	assert.Zero(t, n)

	// 失去 leadership 时清零。
	r.cfg.PrioritySubjects = []string{"dom.a.b.c"}
	m.OutboxPriorityLag("device").Set(5)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, r.lead(ctx))
	assert.Zero(t, testutil.ToFloat64(m.OutboxPriorityLag("device")))
}

func TestRelayConfigPrioritySubjects(t *testing.T) {
	t.Parallel()
	tests := []struct {
		subjects []string
		wantErr  bool
	}{
		{nil, false},
		{[]string{"dom.device.device.access_revoked"}, false},
		{[]string{"dom.device.*.access_revoked"}, true},
		{[]string{"dom.device.>"}, true},
		{[]string{""}, true},
	}
	for _, tt := range tests {
		err := RelayConfig{PrioritySubjects: tt.subjects}.Validate()
		if tt.wantErr {
			require.ErrorContains(t, err, "priority_subjects", "%v", tt.subjects)
			continue
		}
		require.NoError(t, err, "%v", tt.subjects)
	}
}
