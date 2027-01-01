package observe

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// 每个原因都要有自己的标签。归入 other 时告警与看板分不清是哪一种。
func TestReasonLabels(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m := New(reg)
	ctx := t.Context()
	scopes := []string{GapDevice, GapPartition, GapStream}
	for r := range reasonCount {
		require.NotEmpty(t, r.String(), "原因 %d 没有名称", int(r))
		m.Blocked(ctx, r)
	}
	for r := range gapCount {
		require.NotEmpty(t, r.String(), "缺口原因 %d 没有名称", int(r))
		for _, scope := range scopes {
			m.SourceGap(ctx, scope, r, 1)
		}
	}
	families, err := reg.Gather()
	require.NoError(t, err)
	got := map[string]int{}
	for _, f := range families {
		for _, sample := range f.GetMetric() {
			for _, label := range sample.GetLabel() {
				if label.GetValue() == "other" {
					require.Zero(t, sample.GetCounter().GetValue(), f.GetName())
				}
			}
			if sample.GetCounter().GetValue() == 1 {
				got[f.GetName()]++
			}
		}
	}
	require.Equal(t, map[string]int{
		"iot_rule_catalog_blocked_total": int(reasonCount),
		"iot_rule_source_gaps_total":     len(scopes) * int(gapCount),
	}, got)
}

// 封存的序列随解除消失，否则告警不会恢复。
func TestSourceSealed(t *testing.T) {
	t.Parallel()
	m := New(prometheus.NewRegistry())
	m.SourceSealed("DOMAIN", "rule-alarm", false)
	require.Zero(t, testutil.CollectAndCount(m.source.sealed))
	m.SourceSealed("EVENTS_3", "rule-eval", true)
	require.Equal(t, 1, testutil.CollectAndCount(m.source.sealed))
	m.SourceSealed("EVENTS_3", "rule-eval", false)
	require.Zero(t, testutil.CollectAndCount(m.source.sealed))
}
