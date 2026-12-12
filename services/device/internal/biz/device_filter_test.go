package biz_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/dsl"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

const (
	groupStatic  = "0193a1b2-0000-7000-8000-0000000000a1"
	groupDynamic = "0193a1b2-0000-7000-8000-0000000000a2"
	groupMissing = "0193a1b2-0000-7000-8000-0000000000a3"
)

// TestParseDeviceFilter 覆盖设备字段白名单（第 5.5.2 节）每个字段的运算符与取值格式，以及 group 引用个数。
func TestParseDeviceFilter(t *testing.T) {
	t.Parallel()
	uid := "0193a1b2-0000-7000-8000-000000000001"
	tests := []struct {
		src  string
		rule string // 空表示接受
	}{
		{``, ""},
		{`   `, ""},
		{`product_key="a1B2c3D4e5F"`, ""},
		{`product_key!="a1B2c3D4e5F"`, ""},
		{`product_key="a1B2-3"`, dsl.RuleValueInvalid},
		{`product_key="a1B2c3D4e5F*"`, dsl.RuleValueInvalid},
		{`product_key>"a1B2c3D4e5F"`, dsl.RuleOperatorNotAllowed},
		{`device_name="dev-0001"`, ""},
		{`device_name="d*"`, ""},
		{`device_name!="dev-0001"`, ""},
		{`device_name="abc"`, dsl.RuleValueInvalid},
		{`device_name="a b*"`, dsl.RuleValueInvalid},
		{`device_name!="dev*"`, dsl.RuleValueInvalid},
		{`display_name="客厅*"`, ""},
		{`display_name!="x"`, dsl.RuleOperatorNotAllowed},
		{`display_name="` + strings.Repeat("长", 65) + `"`, dsl.RuleValueInvalid},
		{`state=STATE_ONLINE`, ""},
		{`state!=STATE_DISABLED`, ""},
		{`state="STATE_ONLINE"`, dsl.RuleValueInvalid},
		{`state=STATE_UNSPECIFIED`, dsl.RuleValueInvalid},
		{`tags.region="sh"`, ""},
		{`tags.region!="sh"`, ""},
		{`tags.region:*`, ""},
		{`tags:*`, dsl.RuleUnknownField},
		{`tags.region<"sh"`, dsl.RuleOperatorNotAllowed},
		{`group="deviceGroups/` + uid + `"`, ""},
		{`group="` + uid + `"`, dsl.RuleValueInvalid},
		{`group!="deviceGroups/` + uid + `"`, dsl.RuleOperatorNotAllowed},
		{`department="departments/` + uid + `"`, ""},
		{`department!="departments/` + uid + `"`, ""},
		{`department="departments/` + strings.ToUpper(uid) + `"`, dsl.RuleValueInvalid},
		{`name="devices/` + uid + `"`, ""},
		{`name="abc"`, dsl.RuleValueInvalid},
		{`create_time>="2026-01-01T00:00:00Z"`, ""},
		{`activate_time<"2026-01-01T08:00:00+08:00"`, ""},
		{`create_time="2026-01-01T00:00:00Z"`, dsl.RuleOperatorNotAllowed},
		{`create_time>"2026-01-01"`, dsl.RuleValueInvalid},
		{`firmware_version<"1.2"`, dsl.RuleFieldUnavailable},
		{`serial="x"`, dsl.RuleUnknownField},
		{`product_key="a1B2c3D4e5F" AND tags.region="sh" AND state=STATE_ONLINE`, ""},
		{`state=STATE_ONLINE AND`, dsl.RuleSyntax},
		{
			strings.Repeat(`group="deviceGroups/`+uid+`" OR `, 5) + `group="deviceGroups/` + uid + `"`,
			biz.RuleTooManyGroups,
		},
	}
	for _, tt := range tests {
		f, err := biz.ParseDeviceFilter(tt.src)
		if tt.rule == "" {
			require.NoError(t, err, tt.src)
			continue
		}
		var de *dsl.Error
		require.ErrorAs(t, err, &de, tt.src)
		assert.Equal(t, tt.rule, de.Rule, tt.src)
		assert.Nil(t, f)
	}
}

func TestParseGroupFilter(t *testing.T) {
	t.Parallel()
	f, err := biz.ParseGroupFilter(`state=STATE_ONLINE`)
	require.NoError(t, err)
	assert.Equal(t, "state = STATE_ONLINE", f.String())
	_, err = biz.ParseGroupFilter(`state=STATE_ONLINE OR group="deviceGroups/` + groupStatic + `"`)
	var de *dsl.Error
	require.ErrorAs(t, err, &de)
	assert.Equal(t, biz.RuleGroupInGroupFilter, de.Rule)
	assert.Equal(t, 22, de.Pos)
}

// stubRefs 返回固定的分组与产品状态行。
func stubRefs(t *testing.T, groups map[uuid.UUID]biz.StoredGroup, products map[string]uuid.UUID) *mock.MockFilterRefRepo {
	t.Helper()
	refs := mock.NewMockFilterRefRepo(gomock.NewController(t))
	refs.EXPECT().Groups(gomock.Any(), testTenant, gomock.Any()).Return(groups, nil).AnyTimes()
	refs.EXPECT().ProductIDs(gomock.Any(), testTenant, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ uuid.UUID, keys []string) (map[string]uuid.UUID, error) {
			out := map[string]uuid.UUID{}
			for _, k := range keys {
				if id, ok := products[k]; ok {
					out[k] = id
				}
			}
			return out, nil
		}).AnyTimes()
	return refs
}

func TestResolveDeviceFilter(t *testing.T) {
	t.Parallel()
	pk2 := uuid.MustParse("0193a1b2-0000-7000-8000-0000000000f2")
	many := make([]string, 0, 20)
	for range 20 {
		many = append(many, `tags.k="v"`)
	}
	groups := map[uuid.UUID]biz.StoredGroup{
		uuid.MustParse(groupStatic):                            {},
		uuid.MustParse(groupDynamic):                           {Dynamic: true, Filter: `product_key = "b2C3d4E5f6G" AND state = STATE_ONLINE`},
		uuid.MustParse("0193a1b2-0000-7000-8000-0000000000a4"): {Dynamic: true, Filter: strings.Join(many, " AND ")},
	}
	refs := stubRefs(t, groups, map[string]uuid.UUID{"a1B2c3D4e5F": testProduct, "b2C3d4E5f6G": pk2})
	parse := func(src string) *dsl.Filter {
		f, err := biz.ParseDeviceFilter(src)
		require.NoError(t, err)
		return f
	}

	got, err := biz.ResolveDeviceFilter(context.Background(), refs, testTenant, parse(
		`product_key="a1B2c3D4e5F" AND (group="deviceGroups/`+groupStatic+`" OR group="deviceGroups/`+groupDynamic+`")`))
	require.NoError(t, err)
	assert.False(t, got.Groups[uuid.MustParse(groupStatic)].Dynamic)
	dyn := got.Groups[uuid.MustParse(groupDynamic)]
	require.True(t, dyn.Dynamic)
	assert.Equal(t, `product_key = "b2C3d4E5f6G" AND state = STATE_ONLINE`, dyn.Expr.String())
	assert.Equal(t, map[string]uuid.UUID{"a1B2c3D4e5F": testProduct, "b2C3d4E5f6G": pk2}, got.ProductIDs,
		"内联的动态分组条件中的 product_key 一并解析")
	assert.Equal(t, `product_key = "a1B2c3D4e5F" AND (group = "deviceGroups/`+groupStatic+
		`" OR group = "deviceGroups/`+groupDynamic+`")`, got.Canonical())

	empty, err := biz.ResolveDeviceFilter(context.Background(), refs, testTenant, nil)
	require.NoError(t, err)
	assert.Empty(t, empty.Canonical())

	_, err = biz.ResolveDeviceFilter(context.Background(), refs, testTenant,
		parse(`state=STATE_ONLINE AND group="deviceGroups/`+groupMissing+`"`))
	var de *dsl.Error
	require.ErrorAs(t, err, &de)
	assert.Equal(t, biz.RuleGroupNotFound, de.Rule)
	assert.Equal(t, 23, de.Pos)

	// 18 个比较 + 2 次引用 20 个比较的动态分组：内联后 18 + 20 + 20 = 58 > 50
	src := strings.Join(many[:18], " AND ") + ` AND group="deviceGroups/0193a1b2-0000-7000-8000-0000000000a4"` +
		` AND group="deviceGroups/0193a1b2-0000-7000-8000-0000000000a4"`
	_, err = biz.ResolveDeviceFilter(context.Background(), refs, testTenant, parse(src))
	require.ErrorAs(t, err, &de)
	assert.Equal(t, biz.RuleTooManyGroups, de.Rule)
	_, err = biz.ResolveDeviceFilter(context.Background(), refs, testTenant,
		parse(strings.Join(many[:18], " AND ")+` AND group="deviceGroups/0193a1b2-0000-7000-8000-0000000000a4"`))
	require.NoError(t, err, "18 - 1 + 20 = 37 ≤ 50")
}

func TestResolveDeviceFilterCorruptedGroup(t *testing.T) {
	t.Parallel()
	for name, stored := range map[string]string{"invalid": `state=`, "empty": ``, "group_in_group": `group="deviceGroups/` +
		groupStatic + `"`} {
		refs := stubRefs(t, map[uuid.UUID]biz.StoredGroup{uuid.MustParse(groupDynamic): {Dynamic: true, Filter: stored}}, nil)
		f, err := biz.ParseDeviceFilter(`group="deviceGroups/` + groupDynamic + `"`)
		require.NoError(t, err)
		_, err = biz.ResolveDeviceFilter(context.Background(), refs, testTenant, f)
		require.Error(t, err, name)
		var de *dsl.Error
		assert.False(t, errors.As(err, &de) && de.Rule == biz.RuleGroupInGroupFilter && name != "group_in_group", name)
	}
}

func TestListDevices(t *testing.T) {
	t.Parallel()
	t.Run("ok_with_truncated_count", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.rebuild(func(d *biz.DeviceDeps) {
			d.FilterRefs = stubRefs(t, nil, map[string]uuid.UUID{"a1B2c3D4e5F": testProduct})
		})
		f, err := e.uc.ParseFilter(`product_key="a1B2c3D4e5F"`)
		require.NoError(t, err)
		after := &biz.DeviceCursor{CreatedAt: testNow, ID: deviceID}
		var query biz.DeviceQuery
		e.queries.EXPECT().ListDevices(gomock.Any(), testTenant, gomock.Any()).DoAndReturn(
			func(_ context.Context, _ uuid.UUID, q biz.DeviceQuery) ([]*biz.Device, error) {
				query = q
				return []*biz.Device{device(deviceID2, deptChild, otherUser)}, nil
			})
		e.queries.EXPECT().CountDevices(gomock.Any(), testTenant, gomock.Any(), gomock.Any(), biz.MaxCountedDevices).
			Return(int64(biz.MaxCountedDevices+1), nil)
		out, err := e.uc.List(userCtx(principal.ScopeOrgAndBelow, deptA), biz.DeviceListInput{
			TenantID: testTenant, Filter: f, After: after, Offset: 5, Limit: 21, Ascending: true,
		})
		require.NoError(t, err)
		assert.Len(t, out.Devices, 1)
		assert.Equal(t, int64(biz.MaxCountedDevices), out.Total)
		assert.True(t, out.Truncated)
		assert.Equal(t, authz.ScopeFilter{TenantID: testTenant.String(), OrgIDs: []string{deptA.String(), deptChild.String()}},
			query.Scope, "数据范围已展开")
		assert.Equal(t, testProduct, query.Filter.ProductIDs["a1B2c3D4e5F"])
		assert.Same(t, after, query.After)
		assert.Equal(t, int64(5), query.Offset)
		assert.Equal(t, int32(21), query.Limit)
		assert.True(t, query.Ascending)
		assert.Equal(t, []string{"snapshot"}, e.txCalls, "列表与计数在同一快照")
		assert.Equal(t, 1, e.query.acquired)
		assert.Equal(t, 1, e.query.release, "名额在查询结束后释放")
		assert.Equal(t, []biz.QueryOp{biz.QueryOpList}, e.query.ops)
	})
	t.Run("rate_limited", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.query.err = biz.RateLimited(0)
		_, err := e.uc.List(adminCtx(), biz.DeviceListInput{TenantID: testTenant, Limit: 21})
		assert.Equal(t, errorx.ReasonRateLimited, reasonOf(err))
		assert.Empty(t, e.txCalls)
	})
	t.Run("timeout", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.queries.EXPECT().ListDevices(gomock.Any(), testTenant, gomock.Any()).
			Return(nil, errorx.DeadlineExceeded(errorx.ReasonTimeout, "数据库操作超时").WithMetadata("sqlstate", "57014"))
		_, err := e.uc.List(adminCtx(), biz.DeviceListInput{TenantID: testTenant, Limit: 21})
		require.ErrorIs(t, err, biz.ErrTimeout)
		assert.Equal(t, "查询超时，请缩小查询条件", errorx.From(err).Message())
		assert.Equal(t, map[string]int{"timeout:list": 1}, e.metrics.counts)
		assert.Equal(t, 1, e.query.release)
	})
	t.Run("request_deadline_not_counted", func(t *testing.T) {
		t.Parallel()
		cases := map[string]struct {
			err      error
			expired  bool
			wantCode errorx.Code
		}{
			// 在查询池排队等连接时请求到期：pgxpool 返回 ctx 的错误。
			"pool_wait_deadline": {err: errorx.From(context.DeadlineExceeded), expired: true, wantCode: errorx.CodeDeadlineExceeded},
			// 请求到期后 pgx 发出取消请求，服务端以 57014 结束语句。
			"canceled_by_request_deadline": {
				err:     errorx.DeadlineExceeded(errorx.ReasonTimeout, "数据库操作超时").WithMetadata("sqlstate", "57014"),
				expired: true, wantCode: errorx.CodeDeadlineExceeded,
			},
			"request_canceled": {err: errorx.From(context.Canceled), expired: true, wantCode: errorx.CodeCanceled},
			// 锁等待超时（55P03）不是语句超时。
			"lock_not_available": {
				err:      errorx.DeadlineExceeded(errorx.ReasonTimeout, "数据库操作超时").WithMetadata("sqlstate", "55P03"),
				wantCode: errorx.CodeDeadlineExceeded,
			},
		}
		for name, tc := range cases {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				e := newDeviceEnv(t)
				ctx, cancel := context.WithCancel(adminCtx())
				defer cancel()
				e.queries.EXPECT().ListDevices(gomock.Any(), testTenant, gomock.Any()).DoAndReturn(
					func(context.Context, uuid.UUID, biz.DeviceQuery) ([]*biz.Device, error) {
						if tc.expired {
							cancel()
						}
						return nil, tc.err
					})
				_, err := e.uc.List(ctx, biz.DeviceListInput{TenantID: testTenant, Limit: 21})
				require.ErrorIs(t, err, tc.err)
				assert.NotEqual(t, "查询超时，请缩小查询条件", errorx.From(err).Message(), "不提示缩小条件")
				assert.Equal(t, tc.wantCode, errorx.CodeOf(err))
				assert.Empty(t, e.metrics.counts, "不计入语句超时")
			})
		}
	})
	t.Run("group_not_found_counted", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.rebuild(func(d *biz.DeviceDeps) { d.FilterRefs = stubRefs(t, nil, nil) })
		f, err := e.uc.ParseFilter(`group="deviceGroups/` + groupMissing + `"`)
		require.NoError(t, err)
		_, err = e.uc.List(adminCtx(), biz.DeviceListInput{TenantID: testTenant, Filter: f, Limit: 21})
		var de *dsl.Error
		require.ErrorAs(t, err, &de)
		assert.Equal(t, map[string]int{"filter:group_not_found": 1}, e.metrics.counts)
	})
	t.Run("parse_rejection_counted", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		_, err := e.uc.ParseFilter(`state=`)
		require.Error(t, err)
		assert.Equal(t, map[string]int{"filter:syntax": 1}, e.metrics.counts)
	})
}
