package service

import (
	"errors"
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/protocol/dsl"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

var (
	convNow    = time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC)
	convTenant = uuid.MustParse("0193a1b2-7a4b-7c3d-8e5f-0123456789ab")
	convID     = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000d1")
	convOrg    = uuid.MustParse("0193a1b2-0000-7000-8000-00000000000a")
)

// TestUpdateDeviceRequestsValidate 覆盖「只带单个字段的 PATCH 通过 protovalidate」：资源消息同时用于 Create 与 PATCH，
// Create 必填字段（product、device_name）带 IGNORE_IF_ZERO_VALUE（API-113）。
func TestUpdateDeviceRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	name := "devices/" + convID.String()
	for field, d := range map[string]*devicev1.Device{
		"display_name": {Name: name, DisplayName: "客厅"},
		"tags":         {Name: name, Tags: map[string]string{"region": "sh"}},
		"location":     {Name: name, Location: &commonv1.GeoLocation{Longitude: 1, Latitude: 2}},
		"department":   {Name: name, Department: "departments/" + convOrg.String()},
		"star":         {Name: name},
	} {
		req := &devicev1.UpdateDeviceRequest{Device: d, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{field}}}
		assert.NoError(t, v.Validate(req), field)
	}
	bad := &devicev1.UpdateDeviceRequest{Device: &devicev1.Device{Name: name, DeviceName: "x y"}}
	assert.Error(t, v.Validate(bad), "设备名格式仍受校验")
}

func TestDeviceUpdateFields(t *testing.T) {
	t.Parallel()
	d := &devicev1.Device{Name: "devices/" + convID.String(), DisplayName: "x", Etag: `"3"`}
	tests := []struct {
		name string
		mask []string
		want []string
		ok   bool
	}{
		{"implicit_non_zero_fields", nil, []string{"display_name"}, true},
		{"star_all_four", []string{"*"}, []string{"department", "display_name", "location", "tags"}, true},
		{"explicit", []string{"tags", "location"}, []string{"location", "tags"}, true},
		{"immutable_field", []string{"device_name"}, nil, false},
		{"sub_path", []string{"location.longitude"}, nil, false},
		{"unknown_path", []string{"nope"}, nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			req := &devicev1.UpdateDeviceRequest{Device: d}
			if tt.mask != nil {
				req.UpdateMask = &fieldmaskpb.FieldMask{Paths: tt.mask}
			}
			got, err := deviceUpdateFields(req)
			if !tt.ok {
				assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestDeviceToProto(t *testing.T) {
	t.Parallel()
	activated := convNow.Add(time.Hour)
	d := &biz.Device{
		ID: convID, TenantID: convTenant, ProductID: convOrg, ProductKey: "a1B2c3D4e5F", Name: "dev-0001",
		DeviceSettings: biz.DeviceSettings{
			DisplayName: "客厅", Tags: map[string]string{"region": "sh"}, OrgID: convOrg,
			Location: &biz.Location{Longitude: 1, Latitude: 2, Altitude: 3, CoordinateSystem: biz.CoordBD09},
		},
		Enabled: true, ActivateTime: &activated, CredentialRevision: 2, Revision: 7,
		Connectivity: &biz.Connectivity{
			State: biz.ConnSleeping, Epoch: 42, ChangeTime: convNow,
			Reason: "idle", Protocol: "lwm2m",
		},
		CreatedAt: convNow, UpdatedAt: convNow,
	}
	got := deviceToProto(d)
	assert.Equal(t, "devices/"+convID.String(), got.GetName())
	assert.Equal(t, "products/"+convOrg.String(), got.GetProduct())
	assert.Equal(t, devicev1.Device_STATE_SLEEPING, got.GetState())
	assert.Equal(t, devicev1.DeviceConnectivity_STATE_SLEEPING, got.GetConnectivity().GetState())
	assert.Equal(t, "lwm2m", got.GetConnectivity().GetProtocol())
	assert.Equal(t, int64(42), got.GetConnectivity().GetEpoch())
	assert.Equal(t, commonv1.CoordinateSystem_COORDINATE_SYSTEM_BD09, got.GetLocation().GetCoordinateSystem())
	assert.Equal(t, "departments/"+convOrg.String(), got.GetDepartment())
	assert.Equal(t, `"7"`, got.GetEtag())
	assert.Equal(t, activated, got.GetActivateTime().AsTime())

	bare := deviceToProto(&biz.Device{ID: convID, Enabled: false})
	assert.Equal(t, devicev1.Device_STATE_DISABLED, bare.GetState())
	assert.Nil(t, bare.GetConnectivity())
	assert.Nil(t, bare.GetLocation())
	assert.Empty(t, bare.GetDepartment())
	assert.Nil(t, bare.GetActivateTime())

	back, err := settingsFromProto(got)
	require.NoError(t, err)
	assert.Equal(t, d.DeviceSettings, back, "往返")
}

func TestFromProtoErrors(t *testing.T) {
	t.Parallel()
	_, err := settingsFromProto(&devicev1.Device{Department: "departments/not-a-uuid-------------------"})
	assert.Equal(t, "DEVICE_DEPARTMENT_INVALID", errorx.ReasonOf(err))
	_, err = createFromProto(convTenant, &devicev1.Device{Product: "products/------------------------------------"})
	assert.Equal(t, "DEVICE_PRODUCT_NOT_FOUND", errorx.ReasonOf(err))
	_, err = createFromProto(convTenant, &devicev1.Device{Department: "departments/x"})
	assert.Equal(t, "DEVICE_DEPARTMENT_INVALID", errorx.ReasonOf(err))
	in, err := createFromProto(convTenant, &devicev1.Device{DeviceName: "dev-0001"})
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, in.ProductID, "产品必填由 biz 判定")
	loc := locationFromProto(&commonv1.GeoLocation{CoordinateSystem: commonv1.CoordinateSystem(99)})
	assert.Equal(t, biz.CoordinateSystem(""), loc.CoordinateSystem, "未知坐标系由 biz 判定为不合法")
	_, err = deviceParseName("devices/x")
	assert.Equal(t, "DEVICE_NOT_FOUND", errorx.ReasonOf(err))
}

func TestDeviceOrderAndCursor(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]struct {
		asc   bool
		order string
	}{
		"": {false, "create_time desc"}, "create_time": {true, "create_time asc"},
		"create_time desc": {false, "create_time desc"}, "create_time ASC": {true, "create_time asc"},
	} {
		asc, order, err := deviceOrder(in)
		require.NoError(t, err, in)
		assert.Equal(t, want.asc, asc, in)
		assert.Equal(t, want.order, order, in)
	}
	for _, bad := range []string{"display_name", "create_time, create_time", "create_time up"} {
		_, _, err := deviceOrder(bad)
		assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err), bad)
	}

	d := &biz.Device{ID: convID, CreatedAt: convNow.Add(123456 * time.Nanosecond)}
	cur, err := cursorFromKeyset(keysetOf(d))
	require.NoError(t, err)
	assert.Equal(t, &biz.DeviceCursor{CreatedAt: d.CreatedAt, ID: convID}, cur)
	none, err := cursorFromKeyset(nil)
	require.NoError(t, err)
	assert.Nil(t, none)
	for _, bad := range [][]string{{"x"}, {"x", convID.String()}, {convNow.Format(time.RFC3339), "y"}} {
		_, err := cursorFromKeyset(bad)
		require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	}
}

func TestDeviceAuditCodec(t *testing.T) {
	t.Parallel()
	c := aip.NewCodec("审计值")
	RegisterDeviceAudit(c)
	m, err := c.Encode(&biz.Device{ID: convID, Name: "dev-0001"})
	require.NoError(t, err)
	assert.Equal(t, "dev-0001", m.(*devicev1.Device).GetDeviceName())
	m, err = c.Encode(&biz.DeviceSecretAudit{CredentialRevision: 3})
	require.NoError(t, err)
	assert.Equal(t, int64(3), m.(*devicev1.DeviceSecretAuditSummary).GetCredentialRevision())

	// 标签合计 4 KiB 的 PATCH：前后值只含变化的字段，远小于审计单值 32 KiB 的上限，不会被置空
	tags := map[string]string{}
	for i := range 16 {
		tags["k"+string(rune('a'+i))+"xx"] = strings.Repeat("v", 252)
	}
	m, err = c.Encode(&biz.DevicePatchAudit{
		ID: convID, Fields: []string{biz.FieldTags, biz.FieldDisplayName, biz.FieldLocation, biz.FieldDepartment},
		DeviceSettings: biz.DeviceSettings{Tags: tags, DisplayName: "x", OrgID: convOrg},
	})
	require.NoError(t, err)
	patch := m.(*devicev1.Device)
	assert.Equal(t, tags, patch.GetTags())
	assert.Equal(t, "departments/"+convOrg.String(), patch.GetDepartment())
	assert.Empty(t, patch.GetProduct(), "只含变化的字段")
	assert.Less(t, proto.Size(patch), 32<<10)
	_, err = c.Encode(&biz.DevicePatchAudit{ID: convID, Fields: []string{"product"}})
	require.Error(t, err)
}

func TestFilterError(t *testing.T) {
	t.Parallel()
	_, err := biz.ParseDeviceFilter(`name="abc"`)
	mapped := filterError(err)
	var xe *errorx.Error
	require.ErrorAs(t, mapped, &xe)
	assert.Equal(t, errorx.ReasonInvalidArgument, xe.Reason())
	assert.Equal(t, "value_invalid at 5", xe.Metadata()["field.filter"])
	assert.NotContains(t, xe.Message(), "abc", "不回显取值")

	long := filterError(&dsl.Error{Pos: 0, Rule: dsl.RuleTooLong, Message: "规范形式超过 1024 字节"})
	require.ErrorAs(t, long, &xe)
	assert.Equal(t, "too_long at 0", xe.Metadata()["field.filter"])
	assert.Contains(t, xe.Message(), "规范形式", "提示上限也约束规范形式")

	group := filterError(&dsl.Error{Pos: 3, Rule: biz.RuleGroupNotFound, Message: "分组不存在"})
	require.ErrorAs(t, group, &xe)
	assert.Equal(t, "group_not_found at 3", xe.Metadata()["field.filter"])

	other := errors.New("boom")
	assert.Same(t, other, filterError(other), "其他错误原样返回")
	assert.NoError(t, filterError(nil))
}
