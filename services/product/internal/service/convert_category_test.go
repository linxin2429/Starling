package service

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

var testParentID = uuid.MustParse("00000000-0000-7000-8100-000000000001")

func testCategory(t *testing.T) *biz.Category {
	t.Helper()
	m, err := tsl.Parse([]byte(fullThingModel))
	require.NoError(t, err)
	doc, err := m.Marshal()
	require.NoError(t, err)
	now := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	return &biz.Category{
		ID: testCategoryID, Code: "temp_humidity_sensor", DisplayName: "温湿度传感器", Description: "d",
		ParentID: testParentID, SortOrder: 10, Template: &biz.ThingModelDoc{Content: doc, SHA256: tsl.Digest(doc)},
		Revision: 2, CreatedAt: now, UpdatedAt: now,
	}
}

func TestCategoryToProto(t *testing.T) {
	t.Parallel()
	c := testCategory(t)
	pb, err := categoryToProto(c)
	require.NoError(t, err)
	assert.Equal(t, CategoryName(testCategoryID), pb.GetName())
	assert.Equal(t, CategoryName(testParentID), pb.GetParent())
	assert.Equal(t, `"2"`, pb.GetEtag())
	m, err := tsl.ParseCanonical(c.Template.Content)
	require.NoError(t, err)
	assert.Empty(t, cmpDiff(ThingModelFromTSL(m), pb.GetThingModel()))

	// 审计值与列表结果不含标准模板
	codec := aip.NewCodec("审计值")
	RegisterCategoryAudit(codec)
	audit, err := codec.Encode(c)
	require.NoError(t, err)
	assert.Nil(t, audit.(*productv1.Category).GetThingModel())
	assert.Equal(t, pb.GetName(), audit.(*productv1.Category).GetName())

	// 顶级品类没有 parent；损坏的模板返回错误
	c.ParentID, c.Template = uuid.Nil, &biz.ThingModelDoc{Content: []byte(`{"schema":"x"}`)}
	_, err = categoryToProto(c)
	require.Error(t, err)
	c.Template = nil
	pb, err = categoryToProto(c)
	require.NoError(t, err)
	assert.Empty(t, pb.GetParent())
	assert.Nil(t, pb.GetThingModel())
}

func TestCategoryInputFromProto(t *testing.T) {
	t.Parallel()
	m, err := tsl.Parse([]byte(fullThingModel))
	require.NoError(t, err)
	in, err := categoryInputFromProto(&productv1.Category{
		Code: "c1", DisplayName: "c", Description: "d", Parent: CategoryName(testParentID), SortOrder: 3,
		ThingModel: ThingModelFromTSL(m),
	})
	require.NoError(t, err)
	assert.Equal(t, testParentID, in.ParentID)
	assertModelEqual(t, m, in.Template)

	in, err = categoryInputFromProto(&productv1.Category{Code: "c1"})
	require.NoError(t, err)
	assert.Nil(t, in.Template, "没有模板")
	assert.Equal(t, uuid.Nil, in.ParentID)

	_, err = categoryInputFromProto(&productv1.Category{Parent: "products/" + testParentID.String()})
	require.Error(t, err)
	assert.Contains(t, errorx.From(err).Metadata(), "field.category.parent")
}

func TestCategoryUpdateFields(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		c       *productv1.Category
		paths   []string
		want    []string
		wantErr bool
	}{
		{
			name: "省略掩码", c: &productv1.Category{DisplayName: "n", ThingModel: &productv1.ThingModel{}},
			want: []string{"display_name", "thing_model"},
		},
		{
			name: "显式掩码", c: &productv1.Category{}, paths: []string{"thing_model", "sort_order"},
			want: []string{"sort_order", "thing_model"},
		},
		{
			name: "星号", c: &productv1.Category{}, paths: []string{"*"},
			want: []string{"description", "display_name", "sort_order", "thing_model"},
		},
		{name: "编码不可修改", c: &productv1.Category{}, paths: []string{"code"}, wantErr: true},
		{name: "上级不可修改", c: &productv1.Category{}, paths: []string{"parent"}, wantErr: true},
		{name: "模板只能整体替换", c: &productv1.Category{}, paths: []string{"thing_model.properties"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			req := &productv1.UpdateCategoryRequest{Category: tt.c}
			if tt.paths != nil {
				req.UpdateMask = &fieldmaskpb.FieldMask{Paths: tt.paths}
			}
			got, err := categoryUpdateFields(req)
			if tt.wantErr {
				assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestCategoryFilterFromProto(t *testing.T) {
	t.Parallel()
	conds, err := categoryFilterFromProto(`parent = "` + CategoryName(testParentID) + `" code = "env*"`)
	require.NoError(t, err)
	assert.Equal(t, []listing.FilterCondition{
		{Field: "parent", Op: listing.OpEq, Value: testParentID.String()},
		{Field: "code", Op: listing.OpEq, Value: "env", Prefix: true},
	}, conds)
	conds, err = categoryFilterFromProto(`parent = ""`)
	require.NoError(t, err)
	assert.Equal(t, []listing.FilterCondition{{Field: "parent", Op: listing.OpEq}}, conds, "空串表示顶级品类")
	for _, bad := range []string{`parent = "x"`, `thing_model = "x"`} {
		_, err := categoryFilterFromProto(bad)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), bad)
	}
}
