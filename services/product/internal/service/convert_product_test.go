package service

import (
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

var (
	testProductID  = uuid.MustParse("0193a1b2-0000-7000-8000-000000000001")
	testCategoryID = uuid.MustParse("00000000-0000-7000-8100-000000000002")
)

func TestProductUpdateFields(t *testing.T) {
	t.Parallel()
	mask := func(paths ...string) *fieldmaskpb.FieldMask { return &fieldmaskpb.FieldMask{Paths: paths} }
	tests := []struct {
		name    string
		product *productv1.Product
		mask    *fieldmaskpb.FieldMask
		want    []string
		wantErr bool
	}{
		{
			name:    "省略掩码只带一个运行配置叶子",
			product: &productv1.Product{Name: "products/x", Etag: `"1"`, Runtime: &productv1.RuntimeConfig{DebugEnabled: true}},
			want:    []string{biz.FieldDebugEnabled},
		},
		{
			name: "省略掩码按叶子展开 access 与 dynamic_registration，零值视为未提供",
			product: &productv1.Product{
				DisplayName: "n", NodeType: productv1.NodeType_NODE_TYPE_GATEWAY,
				Access: &productv1.AccessConfig{
					AuthTypes:           []productv1.AuthType{productv1.AuthType_AUTH_TYPE_X509},
					DynamicRegistration: &productv1.DynamicRegistration{Mode: productv1.DynamicRegistration_MODE_AUTO_CREATE},
					TokenTtl:            durationpb.New(time.Hour),
				},
				Runtime: &productv1.RuntimeConfig{OfflineDebounce: durationpb.New(0)},
			},
			want: []string{
				biz.FieldAuthTypes, biz.FieldDynamicRegistrationMode, biz.FieldTokenTTL, biz.FieldDisplayName,
				biz.FieldOfflineDebounce,
			},
		},
		{
			name: "显式掩码 dynamic_registration 整体替换", product: &productv1.Product{},
			mask: mask("access.dynamic_registration"),
			want: []string{biz.FieldDynamicRegistrationEnabled, biz.FieldDynamicRegistrationMode},
		},
		{
			name: "显式掩码 runtime 与叶子去重", product: &productv1.Product{},
			mask: mask("runtime", "runtime.bool_as_int"), want: biz.SettingLeaves("runtime"),
		},
		{name: "星号", product: &productv1.Product{}, mask: mask("*"), want: allLeaves()},
		{name: "不可修改的字段", product: &productv1.Product{}, mask: mask("node_type"), wantErr: true},
		{name: "Duration 的子路径", product: &productv1.Product{}, mask: mask("access.token_ttl.seconds"), wantErr: true},
		{name: "不存在的路径", product: &productv1.Product{}, mask: mask("bogus"), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := productUpdateFields(&productv1.UpdateProductRequest{Product: tt.product, UpdateMask: tt.mask})
			if tt.wantErr {
				require.Error(t, err)
				assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
				return
			}
			require.NoError(t, err)
			assert.ElementsMatch(t, tt.want, got)
		})
	}
}

func allLeaves() []string {
	out := []string{biz.FieldDisplayName, biz.FieldDescription}
	out = append(out, biz.SettingLeaves("access")...)
	return append(out, biz.SettingLeaves("runtime")...)
}

// TestUpdateRequestsValidate 覆盖「只带单个字段的 PATCH 通过 protovalidate」（每个 Update 方法一例以上）。
func TestUpdateRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	name := ProductName(testProductID)
	reqs := map[string]proto.Message{
		"product.runtime.debug_enabled": &productv1.UpdateProductRequest{Product: &productv1.Product{
			Name: name, Runtime: &productv1.RuntimeConfig{DebugEnabled: true},
		}},
		"product.display_name": &productv1.UpdateProductRequest{Product: &productv1.Product{Name: name, DisplayName: "n"}},
		"product.access.auth_types": &productv1.UpdateProductRequest{Product: &productv1.Product{
			Name: name, Access: &productv1.AccessConfig{AuthTypes: []productv1.AuthType{productv1.AuthType_AUTH_TYPE_PSK}},
		}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"access.auth_types"}}},
		"product.runtime.offline_debounce": &productv1.UpdateProductRequest{Product: &productv1.Product{
			Name: name, Runtime: &productv1.RuntimeConfig{OfflineDebounce: durationpb.New(0)},
		}},
		"category.sort_order": &productv1.UpdateCategoryRequest{Category: &productv1.Category{
			Name: CategoryName(testCategoryID), SortOrder: 3,
		}},
		"category.description": &productv1.UpdateCategoryRequest{Category: &productv1.Category{
			Name: CategoryName(testCategoryID), Description: "d",
		}},
	}
	for n, req := range reqs {
		assert.NoError(t, v.Validate(req), n)
	}
}

func TestSettingsFromProto(t *testing.T) {
	t.Parallel()
	got := settingsFromProto(&productv1.Product{
		DisplayName: "n", Description: "d",
		Access: &productv1.AccessConfig{
			AuthTypes:   []productv1.AuthType{productv1.AuthType_AUTH_TYPE_X509, productv1.AuthType_AUTH_TYPE_PSK},
			JitpEnabled: true, PasswordMaxTtl: durationpb.New(2 * time.Hour),
		},
		Runtime: &productv1.RuntimeConfig{
			OfflineDebounce: durationpb.New(0), ValidationMode: productv1.RuntimeConfig_VALIDATION_MODE_LENIENT,
			BoolAsInt: true,
		},
	})
	assert.Equal(t, biz.ProductSettings{
		DisplayName: "n", Description: "d",
		Access: biz.AccessConfig{
			AuthTypes: []biz.AuthType{biz.AuthX509, biz.AuthPSK}, JITPEnabled: true, TokenTTL: biz.DurationUnset,
			PasswordMaxTTL: 2 * time.Hour,
		},
		Runtime: biz.RuntimeConfig{
			HeartbeatInterval: biz.DurationUnset, OfflineDebounce: 0, ValidationMode: biz.ValidationLenient,
			LateThreshold: biz.DurationUnset, BoolAsInt: true,
		},
	}, got, "未设置的 Duration 记为 DurationUnset，设置为 0 的保留 0")
}

func testProduct() *biz.Product {
	published := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	return &biz.Product{
		ID: testProductID, TenantID: uuid.New(), ProductKey: "a1B2c3D4e5F",
		ProductSettings: biz.ProductSettings{
			DisplayName: "温控器", Description: "d",
			Access: biz.AccessConfig{
				AuthTypes: []biz.AuthType{biz.AuthDeviceSecret}, TokenTTL: time.Hour, PasswordMaxTTL: 2 * time.Hour,
				DynamicRegistration: biz.DynamicRegistration{Enabled: true, Mode: biz.RegistrationAutoCreate},
			},
			Runtime: biz.RuntimeConfig{
				HeartbeatInterval: time.Minute, OfflineDebounce: 0, ValidationMode: biz.ValidationStrict,
				LateThreshold: time.Hour, DeviceLogEnabled: true, OfflineQueuePolicy: biz.QueueRejectNewest,
			},
		},
		CategoryID: testCategoryID, NodeType: biz.NodeSubDevice, DataFormat: biz.DataFormatRaw,
		State: biz.ProductPublished, ThingModelVersion: 3, PublishTime: &published, Revision: 7,
		CreatedAt: published.Add(-time.Hour), UpdatedAt: published,
	}
}

func TestProductToProto(t *testing.T) {
	t.Parallel()
	p := testProduct()
	pb := productToProto(p)
	assert.Equal(t, "products/"+testProductID.String(), pb.GetName())
	assert.Equal(t, "categories/"+testCategoryID.String(), pb.GetCategory())
	assert.Equal(t, productv1.NodeType_NODE_TYPE_SUB_DEVICE, pb.GetNodeType())
	assert.Equal(t, productv1.DataFormat_DATA_FORMAT_RAW, pb.GetDataFormat())
	assert.Equal(t, productv1.Product_STATE_PUBLISHED, pb.GetState())
	assert.Equal(t, `"7"`, pb.GetEtag())
	assert.Equal(t, *p.PublishTime, pb.GetPublishTime().AsTime())
	assert.Equal(t, int64(3), pb.GetThingModelVersion())
	// 输出后再按请求转换，得到相同的配置（每个配置项都有输出）
	assert.Equal(t, p.ProductSettings, settingsFromProto(pb))

	p.CategoryID, p.PublishTime, p.State = uuid.Nil, nil, biz.ProductDeveloping
	pb = productToProto(p)
	assert.Empty(t, pb.GetCategory())
	assert.Nil(t, pb.GetPublishTime())
	assert.Equal(t, productv1.Product_STATE_DEVELOPING, pb.GetState())

	codec := aip.NewCodec("审计值")
	RegisterProductAudit(codec)
	m, err := codec.Encode(testProduct())
	require.NoError(t, err)
	assert.Equal(t, "products/"+testProductID.String(), m.(*productv1.Product).GetName())
}

func TestProductCreateFromProto(t *testing.T) {
	t.Parallel()
	tenant := uuid.New()
	in, err := productCreateFromProto(tenant, &productv1.Product{
		DisplayName: "n", NodeType: productv1.NodeType_NODE_TYPE_EDGE, Category: CategoryName(testCategoryID),
	})
	require.NoError(t, err)
	assert.Equal(t, tenant, in.TenantID)
	assert.Equal(t, biz.NodeEdge, in.NodeType)
	assert.Equal(t, biz.DataFormat(""), in.DataFormat, "未提供时由 biz 取默认值")
	assert.Equal(t, testCategoryID, in.CategoryID)

	_, err = productCreateFromProto(tenant, &productv1.Product{Category: "categories/" + string(make([]byte, 36))})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}

func TestProductFilterFromProto(t *testing.T) {
	t.Parallel()
	conds, err := productFilterFromProto(`category = "` + CategoryName(testCategoryID) + `" AND state = STATE_PUBLISHED`)
	require.NoError(t, err)
	assert.Equal(t, []listing.FilterCondition{
		{Field: "category", Op: listing.OpEq, Value: testCategoryID.String()},
		{Field: "state", Op: listing.OpEq, Value: "STATE_PUBLISHED"},
	}, conds)
	for _, bad := range []string{`category = "x"`, `secret = "x"`, `display_name < "a"`} {
		_, err := productFilterFromProto(bad)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), bad)
	}
}

func TestTotalSize(t *testing.T) {
	t.Parallel()
	assert.Equal(t, int32(5), totalSize(5))
	assert.Equal(t, int32(2147483647), totalSize(1<<40))
}
