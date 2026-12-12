package service

import (
	"fmt"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// categoryCollection 是品类资源名的集合段。
const categoryCollection = "categories"

// categoryUpdatableFields 是 UpdateCategory 可更新的字段（code、parent 创建后不可修改）。
var categoryUpdatableFields = []string{
	biz.CategoryFieldDisplayName, biz.CategoryFieldDescription, biz.CategoryFieldSortOrder,
	biz.CategoryFieldThingModel,
}

// categoryFilterFields 是 ListCategories 可过滤的字段。
var categoryFilterFields = map[string]listing.FilterField{
	"parent":       {},
	"code":         {Prefix: true},
	"display_name": {Prefix: true},
}

// categoryOrderFields 是 ListCategories 可排序的字段。
var categoryOrderFields = []string{"sort_order", "code", "create_time"}

// categoryParseName 解析品类资源名；非法时按「不存在」处理。
func categoryParseName(name string) (uuid.UUID, error) {
	return aip.ParseName(name, categoryCollection, biz.ErrCategoryNotFound)
}

// categoryToProto 把品类转换为 API 表示；标准模板以 ParseCanonical 解析存储的规范字节（解析失败说明数据损坏）。
func categoryToProto(c *biz.Category) (*productv1.Category, error) {
	out := categoryBaseToProto(c)
	if c.Template != nil {
		m, err := tsl.ParseCanonical(c.Template.Content)
		if err != nil {
			return nil, fmt.Errorf("解析品类 %s 的标准模板: %w", c.ID, err)
		}
		out.ThingModel = ThingModelFromTSL(m)
	}
	return out, nil
}

// categoryBaseToProto 返回不含标准模板的 API 表示（列表结果与审计值）。
func categoryBaseToProto(c *biz.Category) *productv1.Category {
	out := &productv1.Category{
		Name: CategoryName(c.ID), Code: c.Code, DisplayName: c.DisplayName, Description: c.Description,
		SortOrder: c.SortOrder, CreateTime: timestamppb.New(c.CreatedAt), UpdateTime: timestamppb.New(c.UpdatedAt),
		Etag: aip.Etag(c.Revision),
	}
	if c.ParentID != uuid.Nil {
		out.Parent = CategoryName(c.ParentID)
	}
	return out
}

// CategoryName 返回品类资源名 categories/{id}。
func CategoryName(id uuid.UUID) string { return biz.CategoryResourceName(id) }

// RegisterCategoryAudit 注册品类审计值（*biz.Category）的编码：不含标准模板（模板可达 512 KiB，超过审计单值上限，
// 模板的变化记在 changed_fields 中，D16）。
func RegisterCategoryAudit(c *aip.Codec) {
	aip.Register(c, func(v *biz.Category) (proto.Message, error) { return categoryBaseToProto(v), nil })
}

// categoryInputFromProto 把请求中的品类转换为用例输入；parent 须为品类资源名。
func categoryInputFromProto(pb *productv1.Category) (biz.CategoryInput, error) {
	in := biz.CategoryInput{
		Code: pb.GetCode(), DisplayName: pb.GetDisplayName(), Description: pb.GetDescription(),
		SortOrder: pb.GetSortOrder(),
	}
	if p := pb.GetParent(); p != "" {
		id, err := aip.ParseName(p, categoryCollection, biz.InvalidField("category.parent", "须为品类资源名"))
		if err != nil {
			return biz.CategoryInput{}, err
		}
		in.ParentID = id
	}
	if pb.GetThingModel() != nil {
		in.Template = ThingModelToTSL(pb.GetThingModel())
	}
	return in, nil
}

// categoryUpdateFields 规范化 UpdateCategory 的掩码：thing_model 只能整体替换（不支持其子路径）。
func categoryUpdateFields(req *productv1.UpdateCategoryRequest) ([]string, error) {
	paths, err := aip.ResolveMask(req.GetUpdateMask(), req.GetCategory(), categoryUpdatableFields...)
	if err != nil {
		return nil, err
	}
	for _, p := range paths {
		if strings.Contains(p, ".") {
			return nil, biz.InvalidField("update_mask", "不支持更新字段 "+p+"（thing_model 只能整体替换）")
		}
	}
	return paths, nil
}

// categoryFilterFromProto 解析品类列表的过滤条件：parent 的取值为品类资源名（空串表示顶级品类），转换为品类 ID。
func categoryFilterFromProto(filter string) ([]listing.FilterCondition, error) {
	conds, err := listing.ParseFilter(filter, categoryFilterFields)
	if err != nil {
		return nil, err
	}
	for i := range conds {
		if conds[i].Field != "parent" || conds[i].Value == "" {
			continue
		}
		id, err := aip.ParseName(conds[i].Value, categoryCollection, biz.InvalidField("filter", "parent 须为品类资源名"))
		if err != nil {
			return nil, err
		}
		conds[i].Value = id.String()
	}
	return conds, nil
}
