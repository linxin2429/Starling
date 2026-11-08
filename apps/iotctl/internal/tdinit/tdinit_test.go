package tdinit_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/tdinit"
	"github.com/dengxinlin/iot-platform/pkg/tdx"
)

func TestPlan(t *testing.T) {
	t.Parallel()
	dev, err := tdinit.ProfileByName("dev")
	require.NoError(t, err)
	prod, err := tdinit.ProfileByName("prod")
	require.NoError(t, err)
	_, err = tdinit.ProfileByName("x")
	require.Error(t, err)

	prod.VGroups, prod.CacheSizeMB = 48, 64
	plan := tdinit.Plan(prod)
	require.Len(t, plan, 7)
	names := make([]string, 0, len(plan))
	for _, o := range plan {
		names = append(names, o.Name)
		assert.Equal(t, "ms", o.Precision, "TD-07")
		assert.Equal(t, 3, o.Replica)
		assert.Equal(t, 2, o.WALLevel, "TD-08")
		assert.GreaterOrEqual(t, o.KeepDays, 3*o.DurationDays, "KEEP ≥ 3 × DURATION")
		if strings.HasPrefix(o.Name, "iot_d") {
			assert.Equal(t, tdx.CacheModelBoth, o.CacheModel)
			assert.Equal(t, 64, o.CacheSizeMB)
		} else {
			assert.Empty(t, o.CacheModel)
		}
	}
	assert.Equal(t, []string{"iot_d30", "iot_d90", "iot_d365", "iot_d1095", "iot_trace", "iot_ops", "iot_rollup"}, names)
	assert.Equal(t, 1, tdinit.Plan(dev)[0].Replica)

	assert.Equal(t,
		"CREATE DATABASE IF NOT EXISTS iot_d90 KEEP 90d DURATION 10d REPLICA 3 PRECISION 'ms' CACHEMODEL 'both'"+
			" VGROUPS 48 CACHESIZE 64 WAL_LEVEL 2",
		tdinit.Describe(plan[1]))
	assert.Equal(t, "CREATE DATABASE IF NOT EXISTS x KEEP 3d DURATION 1d PRECISION 'ms'",
		tdinit.Describe(tdx.DatabaseOptions{Name: "x", KeepDays: 3, DurationDays: 1, Precision: "ms"}))

	sub, err := tdinit.Filter(plan, []string{"iot_trace", "iot_d30"})
	require.NoError(t, err)
	assert.Equal(t, "iot_trace", sub[0].Name)
	assert.Equal(t, "iot_d30", sub[1].Name)
	all, err := tdinit.Filter(plan, nil)
	require.NoError(t, err)
	assert.Len(t, all, 7)
	_, err = tdinit.Filter(plan, []string{"iot_x"})
	require.Error(t, err)
}

func TestDiff(t *testing.T) {
	t.Parallel()
	o := tdx.DatabaseOptions{
		Name: "iot_d90", KeepDays: 90, DurationDays: 10, Replica: 1, Precision: "ms",
		CacheModel: tdx.CacheModelBoth, VGroups: 4, WALLevel: 2,
	}
	same := tdx.DatabaseInfo{
		Name: "iot_d90", Keep: "129600m,129600m,129600m", Duration: "14400m", Replica: 1, Precision: "ms",
		CacheModel: "both", VGroups: 4, WALLevel: 2,
	}
	assert.Empty(t, tdinit.Diff(o, same))
	for _, keep := range []string{"90d,90d,90d", "2160h"} {
		info := same
		info.Keep = keep
		assert.Empty(t, tdinit.Diff(o, info), keep)
	}

	other := tdx.DatabaseInfo{
		Keep: "60d", Duration: "x", Replica: 3, Precision: "us", CacheModel: "none", VGroups: 2, WALLevel: 1,
	}
	assert.Len(t, tdinit.Diff(o, other), 7)
	info := same
	info.Keep, info.Duration = "", "1441"
	assert.Len(t, tdinit.Diff(o, info), 2, "无法换算的值原样展示")

	o.CacheModel = ""
	assert.Len(t, tdinit.Diff(o, same), 1, "未开启缓存的库期望 none")
}

type fakeAdmin struct {
	infos       map[string]tdx.DatabaseInfo
	ensureErr   error
	describeErr error
	ensured     []string
}

func (f *fakeAdmin) EnsureDatabase(_ context.Context, o tdx.DatabaseOptions) (tdx.DatabaseInfo, error) {
	if f.ensureErr != nil {
		return tdx.DatabaseInfo{}, f.ensureErr
	}
	f.ensured = append(f.ensured, o.Name)
	if info, ok := f.infos[o.Name]; ok {
		return info, nil
	}
	return tdx.DatabaseInfo{
		Name: o.Name, Keep: "1d", Duration: "1d", Replica: o.Replica, Precision: o.Precision,
		CacheModel: "none", WALLevel: o.WALLevel,
	}, nil
}

func (f *fakeAdmin) DescribeDatabase(_ context.Context, name string) (tdx.DatabaseInfo, error) {
	if f.describeErr != nil {
		return tdx.DatabaseInfo{}, f.describeErr
	}
	info, ok := f.infos[name]
	if !ok {
		return tdx.DatabaseInfo{}, tdx.ErrSchemaMismatch.WithMessagef("库 %s 不存在", name)
	}
	return info, nil
}

func TestApplyAndStatus(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	plan := []tdx.DatabaseOptions{
		{Name: "a", KeepDays: 3, DurationDays: 1, Replica: 1, Precision: "ms", WALLevel: 2},
		{Name: "b", KeepDays: 3, DurationDays: 1, Replica: 1, Precision: "ms", WALLevel: 2},
	}
	admin := &fakeAdmin{infos: map[string]tdx.DatabaseInfo{
		"a": {Name: "a", Keep: "3d", Duration: "1d", Replica: 1, Precision: "ms", CacheModel: "none", WALLevel: 2},
	}}
	res, err := tdinit.Apply(ctx, admin, plan)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, admin.ensured)
	assert.Empty(t, res[0].Diffs)
	assert.NotEmpty(t, res[1].Diffs)

	res, err = tdinit.Status(ctx, admin, plan)
	require.NoError(t, err)
	assert.Empty(t, res[0].Diffs)
	assert.Equal(t, []string{"库不存在"}, res[1].Diffs)

	boom := errors.New("boom")
	_, err = tdinit.Apply(ctx, &fakeAdmin{ensureErr: boom}, plan)
	require.ErrorIs(t, err, boom)
	_, err = tdinit.Status(ctx, &fakeAdmin{describeErr: boom}, plan)
	require.ErrorIs(t, err, boom)
}
