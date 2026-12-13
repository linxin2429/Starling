package service

import (
	"testing"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

var convGroup = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000c1")

// TestUpdateDeviceGroupRequestsValidate 覆盖「只带单个字段的 PATCH 通过 protovalidate」：DeviceGroup 同时用于 Create 与
// PATCH，display_name、type 的必填由 biz 判定（API-113）。
func TestUpdateDeviceGroupRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	name := "deviceGroups/" + convGroup.String()
	for field, g := range map[string]*devicev1.DeviceGroup{
		"display_name": {Name: name, DisplayName: "楼层"},
		"description":  {Name: name, Description: "说明"},
		"filter":       {Name: name, Filter: "state=STATE_ONLINE"},
		"star":         {Name: name},
	} {
		req := &devicev1.UpdateDeviceGroupRequest{
			DeviceGroup: g, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{field}},
		}
		assert.NoError(t, v.Validate(req), field)
	}
	long := &devicev1.UpdateDeviceGroupRequest{DeviceGroup: &devicev1.DeviceGroup{
		Name: name, DisplayName: string(make([]rune, 65)),
	}}
	assert.Error(t, v.Validate(long), "显示名长度仍受校验")
}

func TestGroupUpdateFields(t *testing.T) {
	t.Parallel()
	g := &devicev1.DeviceGroup{Name: "deviceGroups/" + convGroup.String(), Description: "x", Type: 1}
	tests := []struct {
		name string
		mask []string
		want []string
		ok   bool
	}{
		{"omitted_takes_non_zero", nil, []string{"description"}, true},
		{"explicit", []string{"display_name", "filter"}, []string{"display_name", "filter"}, true},
		{"star", []string{"*"}, biz.GroupUpdatableFields, true},
		{"type_not_allowed", []string{"type"}, nil, false},
		{"member_count_not_allowed", []string{"member_count"}, nil, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := &devicev1.UpdateDeviceGroupRequest{DeviceGroup: g}
			if tc.mask != nil {
				req.UpdateMask = &fieldmaskpb.FieldMask{Paths: tc.mask}
			}
			got, err := groupUpdateFields(req)
			if !tc.ok {
				assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
				return
			}
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.want, got)
		})
	}
}

func TestGroupToProto(t *testing.T) {
	t.Parallel()
	g := &biz.DeviceGroup{
		ID: convGroup, TenantID: convTenant, DisplayName: "上海", Description: "d", Type: biz.GroupTypeDynamic,
		Filter: `tags.region = "sh"`, Revision: 4, CreatedAt: convNow, UpdatedAt: convNow,
	}
	pb := groupToProto(g)
	assert.Equal(t, "deviceGroups/"+convGroup.String(), pb.GetName())
	assert.Equal(t, devicev1.DeviceGroup_TYPE_DYNAMIC, pb.GetType())
	assert.Equal(t, `tags.region = "sh"`, pb.GetFilter())
	assert.Equal(t, aip.Etag(4), pb.GetEtag())
	assert.Equal(t, convNow, pb.GetCreateTime().AsTime())
	assert.Equal(t, int32(2147483647), clampInt32(1<<40), "超出 int32 时取上限")
	assert.Equal(t, int32(5), clampInt32(5))
}

func TestGroupQueryFromProto(t *testing.T) {
	t.Parallel()
	dev := uuid.MustParse("0193a1b2-0000-7000-8000-0000000000d1")
	page := listing.Page{Offset: 20, Limit: 21}
	q, err := groupQueryFromProto(`display_name = "楼层*" AND type = TYPE_STATIC AND device = "devices/`+dev.String()+`"`,
		"display_name desc", page)
	require.NoError(t, err)
	assert.Equal(t, []uuid.UUID{dev}, q.DeviceIDs)
	assert.Equal(t, []listing.FilterCondition{
		{Field: "display_name", Op: listing.OpEq, Value: "楼层", Prefix: true},
		{Field: "type", Op: listing.OpEq, Value: "TYPE_STATIC"},
	}, q.Filter)
	assert.Equal(t, []listing.OrderField{{Field: "display_name", Desc: true}}, q.OrderBy)
	assert.Equal(t, page, q.Page)

	empty, err := groupQueryFromProto("", "", page)
	require.NoError(t, err)
	assert.Empty(t, empty.Filter)
	assert.Nil(t, empty.OrderBy)

	for name, tc := range map[string]struct{ filter, order string }{
		"device_ne":         {filter: `device != "devices/` + dev.String() + `"`},
		"device_prefix":     {filter: `device = "devices/*"`},
		"device_bad_name":   {filter: `device = "deviceGroups/` + dev.String() + `"`},
		"device_bare_id":    {filter: `device = "` + dev.String() + `"`},
		"unknown_field":     {filter: `member_count = 1`},
		"type_prefix":       {filter: `type = "TYPE*"`},
		"order_by_unknown":  {order: "member_count"},
		"order_by_two_dirs": {order: "create_time asc desc"},
	} {
		_, err := groupQueryFromProto(tc.filter, tc.order, page)
		assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err), name)
	}
}

func TestGroupNamesAndDevices(t *testing.T) {
	t.Parallel()
	id, err := groupParseName("deviceGroups/" + convGroup.String())
	require.NoError(t, err)
	assert.Equal(t, convGroup, id)
	_, err = groupParseName("devices/" + convGroup.String())
	assert.Equal(t, "DEVICE_GROUP_NOT_FOUND", errorx.ReasonOf(err), "非法资源名按不存在处理")

	ids, err := groupDeviceIDs([]string{"devices/" + convID.String()})
	require.NoError(t, err)
	assert.Equal(t, []uuid.UUID{convID}, ids)
	_, err = groupDeviceIDs([]string{"devices/x"})
	assert.Equal(t, "DEVICE_NOT_FOUND", errorx.ReasonOf(err))
}

func TestGroupAuditCodec(t *testing.T) {
	t.Parallel()
	c := aip.NewCodec("审计值")
	RegisterGroupAudit(c)
	m, err := c.Encode(&biz.DeviceGroup{ID: convGroup, DisplayName: "楼层", Type: biz.GroupTypeStatic, MemberCount: 3})
	require.NoError(t, err)
	assert.Equal(t, int32(3), m.(*devicev1.DeviceGroup).GetMemberCount())
	m, err = c.Encode(&biz.GroupMembershipAudit{Devices: []uuid.UUID{convID}, MemberCount: 9})
	require.NoError(t, err)
	summary := m.(*devicev1.DeviceGroupMembershipAuditSummary)
	assert.Equal(t, []string{"devices/" + convID.String()}, summary.GetDevices())
	assert.Equal(t, int32(9), summary.GetMemberCount())
}
