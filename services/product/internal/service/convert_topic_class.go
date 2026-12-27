package service

import (
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// topicClassCollection 是 Topic 类资源名的集合段（products/{product}/topicClasses/{topic_class}）。
const topicClassCollection = "topicClasses"

// topicClassUpdatableFields 是 UpdateTopicClass 可更新的字段（path 创建后不可修改）。
var topicClassUpdatableFields = []string{
	biz.TopicClassFieldAccess, biz.TopicClassFieldDescription,
	biz.TopicClassFieldScriptEnabled,
}

// topicAccessToProto 与 topicAccessFromProto 是权限的存储值与 proto 枚举的对照。
var (
	topicAccessToProto = map[biz.TopicAccess]productv1.TopicClass_Access{
		biz.TopicAccessPub: productv1.TopicClass_ACCESS_PUB,
		biz.TopicAccessSub: productv1.TopicClass_ACCESS_SUB,
		biz.TopicAccessAll: productv1.TopicClass_ACCESS_ALL,
	}
	topicAccessFromProto = map[productv1.TopicClass_Access]biz.TopicAccess{
		productv1.TopicClass_ACCESS_PUB: biz.TopicAccessPub,
		productv1.TopicClass_ACCESS_SUB: biz.TopicAccessSub,
		productv1.TopicClass_ACCESS_ALL: biz.TopicAccessAll,
	}
)

// topicClassParseName 解析 Topic 类资源名，返回产品与 Topic 类 ID；格式不符时按「不存在」处理（TOPIC_CLASS_NOT_FOUND）。
func topicClassParseName(name string) (uuid.UUID, uuid.UUID, error) {
	notFound := biz.ErrTopicClassNotFound
	pid, cid, err := aip.ParseChildName(name, productCollection, topicClassCollection, notFound)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	id, err := aip.ParseID(cid, notFound)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	return pid, id, nil
}

// TopicClassName 返回 Topic 类资源名 products/{product}/topicClasses/{topic_class}。
func TopicClassName(productID, id uuid.UUID) string { return biz.TopicClassResourceName(productID, id) }

// topicClassToProto 把 Topic 类转换为 API 表示（topic 为按 productKey 生成的模板）。
func topicClassToProto(c *biz.TopicClass) *productv1.TopicClass {
	return &productv1.TopicClass{
		Name: TopicClassName(c.ProductID, c.ID), Path: c.Path, Access: topicAccessToProto[c.Access],
		Description: c.Description, ScriptEnabled: c.ScriptEnabled, Topic: c.Template(),
		CreateTime: timestamppb.New(c.CreatedAt),
		UpdateTime: timestamppb.New(c.UpdatedAt), Etag: aip.Etag(c.Revision),
	}
}

// RegisterTopicClassAudit 注册 Topic 类审计值（*biz.TopicClass）的编码。
func RegisterTopicClassAudit(c *aip.Codec) {
	aip.Register(c, func(v *biz.TopicClass) (proto.Message, error) { return topicClassToProto(v), nil })
}

// topicClassUpdateFields 规范化 UpdateTopicClass 的掩码：只接受 access、description、script_enabled 与 "*"；省略时取请求中已设置的字段。
func topicClassUpdateFields(req *productv1.UpdateTopicClassRequest) ([]string, error) {
	return aip.ResolveMask(req.GetUpdateMask(), req.GetTopicClass(), topicClassUpdatableFields...)
}
