package service

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/emptypb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// TopicClassService 实现 iot.product.v1.TopicClassService：只做 proto 与领域对象的转换、资源名与掩码解析，
// Topic 类规则（protocol/topic）、配额与已发布产品的限制在 biz。他租户的产品统一返回 PRODUCT_NOT_FOUND。
type TopicClassService struct {
	productv1.UnimplementedTopicClassServiceServer

	uc *biz.TopicClassUsecase
}

// NewTopicClassService 创建 Topic 类服务。
func NewTopicClassService(uc *biz.TopicClassUsecase) *TopicClassService {
	return &TopicClassService{uc: uc}
}

// topicClassTarget 返回 Topic 类资源名对应的调用方租户、产品与 Topic 类 ID。
func topicClassTarget(ctx context.Context, name string) (tenantID, productID, id uuid.UUID, err error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return uuid.Nil, uuid.Nil, uuid.Nil, err
	}
	productID, id, err = topicClassParseName(name)
	if err != nil {
		return uuid.Nil, uuid.Nil, uuid.Nil, err
	}
	return caller.TenantID, productID, id, nil
}

// GetTopicClass 实现 TopicClassService。
func (s *TopicClassService) GetTopicClass(ctx context.Context, req *productv1.GetTopicClassRequest,
) (*productv1.TopicClass, error) {
	tenantID, productID, id, err := topicClassTarget(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	c, err := s.uc.Get(ctx, tenantID, productID, id)
	if err != nil {
		return nil, err
	}
	return topicClassToProto(c), nil
}

// ListTopicClasses 实现 TopicClassService（按 path 升序返回全部，不分页）。
func (s *TopicClassService) ListTopicClasses(ctx context.Context, req *productv1.ListTopicClassesRequest,
) (*productv1.ListTopicClassesResponse, error) {
	tenantID, productID, err := target(ctx, req.GetParent())
	if err != nil {
		return nil, err
	}
	list, err := s.uc.List(ctx, tenantID, productID)
	if err != nil {
		return nil, err
	}
	resp := &productv1.ListTopicClassesResponse{TopicClasses: make([]*productv1.TopicClass, 0, len(list))}
	for _, c := range list {
		resp.TopicClasses = append(resp.TopicClasses, topicClassToProto(c))
	}
	return resp, nil
}

// CreateTopicClass 实现 TopicClassService。request_id 只接受、不去重（设计第 9.1 节）。
func (s *TopicClassService) CreateTopicClass(ctx context.Context, req *productv1.CreateTopicClassRequest,
) (*productv1.TopicClass, error) {
	tenantID, productID, err := target(ctx, req.GetParent())
	if err != nil {
		return nil, err
	}
	pb := req.GetTopicClass()
	c, err := s.uc.Create(ctx, biz.TopicClassInput{
		TenantID: tenantID, ProductID: productID, Path: pb.GetPath(), Access: topicAccessFromProto[pb.GetAccess()],
		Description: pb.GetDescription(), ScriptEnabled: pb.GetScriptEnabled(),
	})
	if err != nil {
		return nil, err
	}
	return topicClassToProto(c), nil
}

// UpdateTopicClass 实现 TopicClassService：可更新 access、description 与 script_enabled，path 创建后不可修改。
func (s *TopicClassService) UpdateTopicClass(ctx context.Context, req *productv1.UpdateTopicClassRequest,
) (*productv1.TopicClass, error) {
	pb := req.GetTopicClass()
	t, err := s.writeTarget(ctx, pb.GetName(), pb.GetEtag())
	if err != nil {
		return nil, err
	}
	fields, err := topicClassUpdateFields(req)
	if err != nil {
		return nil, err
	}
	c, err := s.uc.Update(ctx, biz.TopicClassUpdate{
		TopicClassTarget: t, Fields: fields, Access: topicAccessFromProto[pb.GetAccess()],
		Description: pb.GetDescription(), ScriptEnabled: pb.GetScriptEnabled(),
	})
	if err != nil {
		return nil, err
	}
	return topicClassToProto(c), nil
}

// DeleteTopicClass 实现 TopicClassService（物理删除）。
func (s *TopicClassService) DeleteTopicClass(ctx context.Context, req *productv1.DeleteTopicClassRequest,
) (*emptypb.Empty, error) {
	t, err := s.writeTarget(ctx, req.GetName(), req.GetEtag())
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, t); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// writeTarget 返回修改 Topic 类的目标（租户、产品、Topic 类与期望的 revision）。
func (s *TopicClassService) writeTarget(ctx context.Context, name, etag string) (biz.TopicClassTarget, error) {
	tenantID, productID, id, err := topicClassTarget(ctx, name)
	if err != nil {
		return biz.TopicClassTarget{}, err
	}
	rev, err := aip.ExpectedRevision(ctx, etag)
	if err != nil {
		return biz.TopicClassTarget{}, err
	}
	return biz.TopicClassTarget{TenantID: tenantID, ProductID: productID, ID: id, ExpectedRevision: rev}, nil
}
