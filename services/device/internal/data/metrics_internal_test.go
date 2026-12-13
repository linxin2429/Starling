package data

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInternalMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := NewInternalMetrics(reg)
	require.NoError(t, err)
	_, err = NewInternalMetrics(reg)
	require.Error(t, err, "重复注册")
	assert.Equal(t, 2, testutil.CollectAndCount(m.authLookups), "预置 found / not_found")

	m.AuthContextLookup(true)
	m.AuthContextLookup(false)
	m.AuthContextLookup(false)
	assert.InDelta(t, 1, testutil.ToFloat64(m.authLookups.WithLabelValues(authLookupFound)), 0)
	assert.InDelta(t, 2, testutil.ToFloat64(m.authLookups.WithLabelValues(authLookupNotFound)), 0)
	mfs, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, mfs, 1)
	assert.Equal(t, "iot_device_auth_context_lookups_total", mfs[0].GetName(), "指标名与设计第 15 节一致")

	var nilM *InternalMetrics
	nilM.AuthContextLookup(true)
	unregistered, err := NewInternalMetrics(nil)
	require.NoError(t, err, "不注册也可创建")
	unregistered.AuthContextLookup(true)
}
