package biz_test

import (
	"context"
	"math"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/tag"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

var sealedSecret = biz.SealedSecret{Cipher: []byte("cipher"), KeyVersion: 1}

// expectCreated 设置一次成功写入 n 台设备的期望：产品状态行无墓碑、全部写入、用量增加 n。
func (e *deviceEnv) expectCreated(n int, events *[]biz.Event, audits *[]biz.AuditEntry) {
	e.secrets.EXPECT().Generate().Return(strings.Repeat("S", 32)).Times(n)
	e.secrets.EXPECT().Seal(gomock.Any(), testTenant, gomock.Any(), gomock.Any()).Return(sealedSecret, nil).Times(n)
	e.states.EXPECT().ShareProduct(gomock.Any(), testTenant, testProduct, "a1B2c3D4e5F").Return(false, nil)
	e.devices.EXPECT().InsertDevices(gomock.Any(), gomock.Len(n), gomock.Len(n)).DoAndReturn(
		func(_ context.Context, ds []*biz.Device, _ []biz.SealedSecret) ([]*biz.Device, error) {
			out := make([]*biz.Device, len(ds))
			for i, d := range ds {
				c := d.Clone()
				c.CreatedAt, c.UpdatedAt = testNow, testNow
				out[i] = c
			}
			return out, nil
		})
	e.captureEvents(events)
	e.captureAudit(audits)
	e.usage.EXPECT().AddDevices(gomock.Any(), testTenant, n, 100).Return(nil)
}

func createInput(name string, org uuid.UUID) biz.CreateDeviceInput {
	return biz.CreateDeviceInput{
		TenantID: testTenant, ProductID: testProduct, Name: name, Settings: biz.DeviceSettings{OrgID: org},
	}
}

func TestCreateDevice(t *testing.T) {
	t.Parallel()
	e := newDeviceEnv(t)
	e.products.EXPECT().Product(gomock.Any(), testTenant, testProduct).Return(product(biz.NodeTypeDirect), nil)
	var events []biz.Event
	var audits []biz.AuditEntry
	e.expectCreated(1, &events, &audits)

	in := createInput("dev-0001", uuid.Nil)
	in.Settings.Tags = map[string]string{"region": "sh"}
	in.Settings.Location = &biz.Location{Longitude: 120, Latitude: 30, CoordinateSystem: biz.CoordGCJ02}
	out, err := e.uc.Create(adminCtx(), in)
	require.NoError(t, err)
	assert.Equal(t, strings.Repeat("S", 32), out.Secret)
	d := out.Device
	assert.Equal(t, "a1B2c3D4e5F", d.ProductKey)
	assert.Equal(t, int64(1), d.Revision)
	assert.Equal(t, int64(1), d.CredentialRevision)
	assert.True(t, d.Enabled)
	assert.Equal(t, testUser, d.CreatedBy)
	assert.Equal(t, biz.StateInactive, d.State())
	require.Len(t, events, 1)
	changed, ok := events[0].Payload.(biz.DeviceChanged)
	require.True(t, ok)
	assert.Equal(t, biz.ChangeCreated, changed.Change)
	assert.Equal(t, int64(1), events[0].AggregateVersion)
	assert.Equal(t, []string{"device.created"}, actions(audits))
	assert.Same(t, d, audits[0].New)
	assert.Equal(t, map[string]int{"created:api": 1}, e.metrics.counts)
	assert.Equal(t, []string{"tx"}, e.txCalls)
}

// TestCreateDeviceRejected 覆盖事务之前的拒绝：必填、设备名、标签、位置、产品与节点类型（五种节点类型）。
func TestCreateDeviceRejected(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		in      func(*biz.CreateDeviceInput)
		product biz.Product
		prodErr error
		reason  string
		meta    map[string]string
	}{
		{
			name: "missing_product", in: func(in *biz.CreateDeviceInput) { in.ProductID = uuid.Nil },
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.device.product": "required"},
		},
		{
			name: "missing_name", in: func(in *biz.CreateDeviceInput) { in.Name = "" },
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.device.device_name": "required"},
		},
		{
			name: "name_too_short", in: func(in *biz.CreateDeviceInput) { in.Name = "abc" },
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.device.device_name": biz.RuleInvalidDeviceName},
		},
		{
			name: "reserved_tag", in: func(in *biz.CreateDeviceInput) { in.Settings.Tags = map[string]string{"Sys_x": "1"} },
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.device.tags.Sys_x": biz.RuleReservedKey},
		},
		{name: "location_out_of_range", in: func(in *biz.CreateDeviceInput) {
			in.Settings.Location = &biz.Location{Longitude: 181, CoordinateSystem: biz.CoordWGS84}
		}, reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.device.location": biz.RuleOutOfRange}},
		{
			name: "product_not_found", prodErr: biz.ErrProductNotInCatalog, reason: "DEVICE_PRODUCT_NOT_FOUND",
			meta: map[string]string{"product": "products/" + testProduct.String()},
		},
		{
			name: "product_unavailable", prodErr: errorx.Unavailable(errorx.ReasonUnavailable, "x"),
			reason: errorx.ReasonUnavailable,
		},
		{
			name: "edge", product: product(biz.NodeTypeEdge), reason: "DEVICE_NODE_TYPE_UNSUPPORTED",
			meta: map[string]string{"node_type": "edge"},
		},
		{
			name: "video", product: product(biz.NodeTypeVideo), reason: "DEVICE_NODE_TYPE_UNSUPPORTED",
			meta: map[string]string{"node_type": "video"},
		},
		{
			name: "department_scope_without_department", product: product(biz.NodeTypeDirect),
			reason: "DEVICE_DEPARTMENT_INVALID",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newDeviceEnv(t)
			in := createInput("dev-0001", uuid.Nil)
			if tt.in != nil {
				tt.in(&in)
			}
			if tt.product.ID != uuid.Nil || tt.prodErr != nil {
				e.products.EXPECT().Product(gomock.Any(), testTenant, testProduct).Return(tt.product, tt.prodErr)
			}
			ctx := adminCtx()
			if tt.name == "department_scope_without_department" {
				ctx = userCtx(principal.ScopeOrg, deptA)
			}
			_, err := e.uc.Create(ctx, in)
			require.Error(t, err)
			assert.Equal(t, tt.reason, reasonOf(err))
			var xe *errorx.Error
			require.ErrorAs(t, err, &xe)
			for k, v := range tt.meta {
				assert.Equal(t, v, xe.Metadata()[k], k)
			}
			assert.Empty(t, e.txCalls, "拒绝发生在事务之前")
		})
	}
}

// TestCreateDeviceNodeTypes 覆盖允许登记的三种节点类型（边缘与视频见 TestCreateDeviceRejected）。
func TestCreateDeviceNodeTypes(t *testing.T) {
	t.Parallel()
	for _, nt := range []biz.NodeType{biz.NodeTypeDirect, biz.NodeTypeGateway, biz.NodeTypeSubDevice} {
		t.Run(nt.String(), func(t *testing.T) {
			t.Parallel()
			e := newDeviceEnv(t)
			e.products.EXPECT().Product(gomock.Any(), testTenant, testProduct).Return(product(nt), nil)
			var events []biz.Event
			var audits []biz.AuditEntry
			e.expectCreated(1, &events, &audits)
			_, err := e.uc.Create(adminCtx(), createInput("dev-0001", uuid.Nil))
			require.NoError(t, err)
		})
	}
}

// TestCreateDeviceDepartmentRules 覆盖创建时的部门规则（D9）：全部与本人范围可不指定部门；部门类范围必填且须在范围内；
// 部门须存在（展开接口忽略不存在的部门）。
func TestCreateDeviceDepartmentRules(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		ctx  context.Context
		org  uuid.UUID
		ok   bool
	}{
		{"all_without_department", adminCtx(), uuid.Nil, true},
		{"self_without_department", userCtx(principal.ScopeSelf), uuid.Nil, true},
		{"self_with_department", userCtx(principal.ScopeSelf), deptB, true},
		{"org_without_department", userCtx(principal.ScopeOrg, deptA), uuid.Nil, false},
		{"org_other_department", userCtx(principal.ScopeOrg, deptA), deptB, false},
		{"org_own_department", userCtx(principal.ScopeOrg, deptA), deptA, true},
		{"org_and_below_child", userCtx(principal.ScopeOrgAndBelow, deptA), deptChild, true},
		{"org_and_below_outside", userCtx(principal.ScopeOrgAndBelow, deptA), deptB, false},
		{"custom_member", userCtx(principal.ScopeCustom, deptA, deptB), deptB, true},
		{"all_missing_department", adminCtx(), deptGone, false},
		{"unspecified_scope", userCtx(principal.ScopeUnspecified), uuid.Nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newDeviceEnv(t)
			e.products.EXPECT().Product(gomock.Any(), testTenant, testProduct).Return(product(biz.NodeTypeDirect), nil)
			var events []biz.Event
			var audits []biz.AuditEntry
			if tt.ok {
				e.expectCreated(1, &events, &audits)
			}
			out, err := e.uc.Create(tt.ctx, createInput("dev-0001", tt.org))
			if tt.ok {
				require.NoError(t, err)
				assert.Equal(t, tt.org, out.Device.OrgID)
				return
			}
			assert.Equal(t, "DEVICE_DEPARTMENT_INVALID", reasonOf(err))
		})
	}
}

func TestCreateDeviceTransactionFailures(t *testing.T) {
	t.Parallel()
	t.Run("tombstoned_product", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.products.EXPECT().Product(gomock.Any(), testTenant, testProduct).Return(product(biz.NodeTypeDirect), nil)
		e.secrets.EXPECT().Generate().Return("s")
		e.secrets.EXPECT().Seal(gomock.Any(), testTenant, gomock.Any(), "s").Return(sealedSecret, nil)
		e.states.EXPECT().ShareProduct(gomock.Any(), testTenant, testProduct, "a1B2c3D4e5F").Return(true, nil)
		_, err := e.uc.Create(adminCtx(), createInput("dev-0001", uuid.Nil))
		assert.Equal(t, "DEVICE_PRODUCT_NOT_FOUND", reasonOf(err))
		assert.Empty(t, e.metrics.counts)
	})
	t.Run("name_duplicated", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.products.EXPECT().Product(gomock.Any(), testTenant, testProduct).Return(product(biz.NodeTypeDirect), nil)
		e.secrets.EXPECT().Generate().Return("s").Times(2)
		e.secrets.EXPECT().Seal(gomock.Any(), testTenant, gomock.Any(), "s").Return(sealedSecret, nil).Times(2)
		e.states.EXPECT().ShareProduct(gomock.Any(), testTenant, testProduct, "a1B2c3D4e5F").Return(false, nil)
		// 第一台写入、第二台同名冲突：以请求顺序中第一个未写入的名字报错，整批回滚
		e.devices.EXPECT().InsertDevices(gomock.Any(), gomock.Len(2), gomock.Len(2)).DoAndReturn(
			func(_ context.Context, ds []*biz.Device, _ []biz.SealedSecret) ([]*biz.Device, error) {
				return ds[:1], nil
			})
		_, err := e.uc.BatchCreate(adminCtx(), testTenant, []biz.CreateDeviceInput{
			createInput("dev-0001", uuid.Nil), createInput("dev-0002", uuid.Nil),
		})
		assert.Equal(t, "DEVICE_NAME_DUPLICATED", reasonOf(err))
		var xe *errorx.Error
		require.ErrorAs(t, err, &xe)
		assert.Equal(t, "dev-0002", xe.Metadata()["device_name"])
		assert.Empty(t, e.metrics.counts, "整批不创建")
	})
	t.Run("quota_exceeded", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.products.EXPECT().Product(gomock.Any(), testTenant, testProduct).Return(product(biz.NodeTypeDirect), nil)
		e.secrets.EXPECT().Generate().Return("s")
		e.secrets.EXPECT().Seal(gomock.Any(), testTenant, gomock.Any(), "s").Return(sealedSecret, nil)
		e.states.EXPECT().ShareProduct(gomock.Any(), testTenant, testProduct, "a1B2c3D4e5F").Return(false, nil)
		e.devices.EXPECT().InsertDevices(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, ds []*biz.Device, _ []biz.SealedSecret) ([]*biz.Device, error) { return ds, nil })
		e.events.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil)
		e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
		e.usage.EXPECT().AddDevices(gomock.Any(), testTenant, 1, 100).
			Return(biz.QuotaExceeded(biz.QuotaDevicesPerTenant))
		_, err := e.uc.Create(adminCtx(), createInput("dev-0001", uuid.Nil))
		assert.Equal(t, errorx.ReasonQuotaExceeded, reasonOf(err))
		assert.Empty(t, e.metrics.counts)
	})
	t.Run("seal_failure", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.products.EXPECT().Product(gomock.Any(), testTenant, testProduct).Return(product(biz.NodeTypeDirect), nil)
		e.secrets.EXPECT().Generate().Return("s")
		e.secrets.EXPECT().Seal(gomock.Any(), testTenant, gomock.Any(), "s").Return(biz.SealedSecret{}, errBoom)
		_, err := e.uc.Create(adminCtx(), createInput("dev-0001", uuid.Nil))
		require.ErrorIs(t, err, errBoom)
		assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err), "KMS 不可用返回 UNAVAILABLE（第 13 节）")
		assert.Equal(t, errorx.ReasonUnavailable, reasonOf(err))
		assert.Empty(t, e.txCalls, "加密在事务之外，没有写入")
	})
}

func TestBatchCreateDevices(t *testing.T) {
	t.Parallel()
	t.Run("ok_in_request_order", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.products.EXPECT().Product(gomock.Any(), testTenant, testProduct).Return(product(biz.NodeTypeGateway), nil)
		var events []biz.Event
		var audits []biz.AuditEntry
		e.expectCreated(3, &events, &audits)
		out, err := e.uc.BatchCreate(adminCtx(), testTenant, []biz.CreateDeviceInput{
			createInput("dev-0003", uuid.Nil), createInput("dev-0001", uuid.Nil), createInput("dev-0002", uuid.Nil),
		})
		require.NoError(t, err)
		require.Len(t, out, 3)
		assert.Equal(t, []string{"dev-0003", "dev-0001", "dev-0002"},
			[]string{out[0].Device.Name, out[1].Device.Name, out[2].Device.Name})
		assert.Len(t, events, 3, "每台一条 device.changed")
		assert.Len(t, audits, 3, "每台一条审计")
		assert.Equal(t, []int{1}, e.batch.calls, "按租户限流扣 1 次")
		assert.Equal(t, map[string]int{"created:batch": 3}, e.metrics.counts)
	})
	tests := []struct {
		name  string
		items []biz.CreateDeviceInput
		limit error
		meta  map[string]string
	}{
		{"mixed_product", []biz.CreateDeviceInput{
			createInput("dev-0001", uuid.Nil), {TenantID: testTenant, ProductID: uuid.New(), Name: "dev-0002"},
		}, nil, map[string]string{"requests": biz.RuleMixedProductOrDepartment}},
		{"mixed_department", []biz.CreateDeviceInput{
			createInput("dev-0001", uuid.Nil), createInput("dev-0002", deptA),
		}, nil, map[string]string{"requests": biz.RuleMixedProductOrDepartment}},
		{"duplicate_name", []biz.CreateDeviceInput{
			createInput("dev-0001", uuid.Nil), createInput("dev-0001", uuid.Nil),
		}, nil, map[string]string{"requests": biz.RuleDuplicateDeviceName}},
		{"invalid_item", []biz.CreateDeviceInput{
			createInput("dev-0001", uuid.Nil), createInput("x", uuid.Nil),
		}, nil, map[string]string{"requests[1].device.device_name": biz.RuleInvalidDeviceName}},
		{"rate_limited", []biz.CreateDeviceInput{createInput("dev-0001", uuid.Nil)}, biz.RateLimited(0), nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newDeviceEnv(t)
			e.batch.err = tt.limit
			_, err := e.uc.BatchCreate(adminCtx(), testTenant, tt.items)
			require.Error(t, err)
			if tt.limit != nil {
				assert.Equal(t, errorx.ReasonRateLimited, reasonOf(err))
				return
			}
			assert.Equal(t, tt.meta, fieldOf(t, err))
			assert.Empty(t, e.batch.calls, "请求校验先于限流")
		})
	}
}

func TestValidateDeviceName(t *testing.T) {
	t.Parallel()
	for name, ok := range map[string]bool{
		"abcd": true, "abc": false, strings.Repeat("a", 64): true, strings.Repeat("a", 65): false,
		"A_b@c:d-9": true, "a.bcd": false, "ab cd": false, "": false, "设备名称": false,
	} {
		err := biz.ValidateDeviceName("device.device_name", name)
		assert.Equal(t, ok, err == nil, name)
	}
}

// TestValidateTags 覆盖第 5.4 节的标签规则，含合计 4096 / 4097 字节的边界与不区分大小写的保留前缀。
func TestValidateTags(t *testing.T) {
	t.Parallel()
	many := map[string]string{}
	for i := range tag.MaxTagsPerDevice + 1 {
		many["k"+strings.Repeat("x", i%10)+string(rune('a'+i%26))+strings.Repeat("y", i/26)] = "v"
	}
	// 16 个标签：键 4 字节、值 252 字节，合计 16 × 256 = 4096 字节
	exact := map[string]string{}
	for i := range 16 {
		exact["k"+string(rune('a'+i))+"xx"] = strings.Repeat("v", 252)
	}
	over := map[string]string{}
	for k, v := range exact {
		over[k] = v
	}
	over["k"] = ""
	tests := []struct {
		name  string
		tags  map[string]string
		field string
		rule  string
	}{
		{"empty", nil, "", ""},
		{"total_4096", exact, "", ""},
		{"total_4097", over, "device.tags", tag.RuleTooLarge},
		{"reserved_lower", map[string]string{"sys_a": "1"}, "device.tags.sys_a", biz.RuleReservedKey},
		{"reserved_upper", map[string]string{"SYS_a": "1"}, "device.tags.SYS_a", biz.RuleReservedKey},
		{"invalid_key", map[string]string{"1a": "1"}, "device.tags", tag.RuleInvalidKey},
		{"control_char", map[string]string{"a": "x\ny"}, "device.tags.a", tag.RuleInvalidValue},
		{"too_many", many, "device.tags", tag.RuleTooMany},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := biz.ValidateTags("device", tt.tags)
			if tt.rule == "" {
				require.NoError(t, err)
				return
			}
			assert.Equal(t, map[string]string{tt.field: tt.rule}, fieldOf(t, err))
		})
	}
	assert.Len(t, many, tag.MaxTagsPerDevice+1)
}

func TestValidateLocation(t *testing.T) {
	t.Parallel()
	loc := func(lon, lat, alt float64, cs biz.CoordinateSystem) *biz.Location {
		return &biz.Location{Longitude: lon, Latitude: lat, Altitude: alt, CoordinateSystem: cs}
	}
	tests := []struct {
		name string
		loc  *biz.Location
		rule string
	}{
		{"unset", nil, ""},
		{"bounds", loc(-180, 90, -11000, biz.CoordWGS84), ""},
		{"bounds_upper", loc(180, -90, 100000, biz.CoordBD09), ""},
		{"lon", loc(180.0001, 0, 0, biz.CoordWGS84), biz.RuleOutOfRange},
		{"lat", loc(0, -90.5, 0, biz.CoordWGS84), biz.RuleOutOfRange},
		{"alt_low", loc(0, 0, -11001, biz.CoordWGS84), biz.RuleOutOfRange},
		{"alt_high", loc(0, 0, 100001, biz.CoordWGS84), biz.RuleOutOfRange},
		{"nan", loc(math.NaN(), 0, 0, biz.CoordWGS84), biz.RuleOutOfRange},
		{"coordinate_system", loc(0, 0, 0, ""), biz.RuleInvalidCoordinateSystem},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := biz.ValidateLocation("device", tt.loc)
			if tt.rule == "" {
				require.NoError(t, err)
				return
			}
			assert.Equal(t, map[string]string{"device.location": tt.rule}, fieldOf(t, err))
		})
	}
}

func TestGetDevice(t *testing.T) {
	t.Parallel()
	id := uuid.MustParse("0193a1b2-0000-7000-8000-0000000000d1")
	tests := []struct {
		name string
		ctx  context.Context
		dev  *biz.Device
		ok   bool
	}{
		{"all", adminCtx(), device(id, deptB, otherUser), true},
		{"self_own", userCtx(principal.ScopeSelf), device(id, uuid.Nil, testUser), true},
		{"self_other", userCtx(principal.ScopeSelf), device(id, uuid.Nil, otherUser), false},
		{"org_and_below", userCtx(principal.ScopeOrgAndBelow, deptA), device(id, deptChild, otherUser), true},
		{"org_outside", userCtx(principal.ScopeOrg, deptA), device(id, deptChild, otherUser), false},
		{"org_no_department", userCtx(principal.ScopeOrg, deptA), device(id, uuid.Nil, otherUser), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newDeviceEnv(t)
			e.devices.EXPECT().GetDevice(gomock.Any(), testTenant, id, biz.LockNone).Return(tt.dev, nil)
			got, err := e.uc.Get(tt.ctx, testTenant, id)
			if tt.ok {
				require.NoError(t, err)
				assert.Same(t, tt.dev, got)
				return
			}
			assert.Equal(t, "DEVICE_NOT_FOUND", reasonOf(err))
			assert.Nil(t, got)
		})
	}
	t.Run("scope_unavailable", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.rebuild(func(d *biz.DeviceDeps) { d.Scope = fakeScope{err: biz.ErrUnavailable} })
		_, err := e.uc.Get(userCtx(principal.ScopeOrgAndBelow, deptA), testTenant, id)
		assert.Equal(t, errorx.ReasonUnavailable, reasonOf(err))
	})
}
