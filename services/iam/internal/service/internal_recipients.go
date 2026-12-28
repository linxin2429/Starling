package service

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// SetRecipients 独立限制收件人解封请求，不占用授权复核的并发名额。
func (s *InternalService) SetRecipients(r *biz.RecipientResolver, limit int) {
	s.recipients = r
	s.recipientSlots = make(chan struct{}, max(1, limit))
}

// RegisterRecipientAudit 登记最小解析摘要。收件人信息不能成为审计字段。
func RegisterRecipientAudit(c *aip.Codec) {
	aip.Register(c, func(v *biz.RecipientAudit) (proto.Message, error) {
		fields := map[string]any{
			"users": v.UserSelectors, "roles": v.RoleSelectors, "departments": v.DepartmentSelectors,
			"count": v.Count, "result": v.Result,
		}
		if v.BusinessID != uuid.Nil {
			fields["business_id"] = v.BusinessID.String()
		}
		return structpb.NewStruct(fields)
	})
}

// ResolveNotificationRecipients 只为内侧 notify 提供同租户启用用户及所需的单个地址字段。
func (s *InternalService) ResolveNotificationRecipients(ctx context.Context,
	req *iamv1.ResolveNotificationRecipientsRequest,
) (*iamv1.ResolveNotificationRecipientsResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	result := "error"
	defer func() {
		if s.grantMetrics != nil {
			s.grantMetrics.RecipientsResolved(result)
		}
	}()
	select {
	case s.recipientSlots <- struct{}{}:
		defer func() { <-s.recipientSlots }()
	default:
		return nil, errorx.ResourceExhausted(errorx.ReasonRateLimited, "收件人解析繁忙")
	}
	query, err := recipientQueryFromProto(req)
	if err != nil {
		return nil, err
	}
	out, err := s.recipients.Resolve(ctx, query)
	if err != nil {
		if code := errorx.CodeOf(err); code == errorx.CodePermissionDenied {
			result = "denied"
		} else if code == errorx.CodeResourceExhausted {
			result = "overflow"
		}
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resp := &iamv1.ResolveNotificationRecipientsResponse{
		TenantId: query.TenantID.String(), Enabled: out.Enabled, TenantEpoch: out.TenantEpoch,
		Recipients: make([]*iamv1.NotificationRecipient, len(out.Recipients)),
	}
	for i := range out.Recipients {
		r := &out.Recipients[i]
		resp.Recipients[i] = &iamv1.NotificationRecipient{
			UserId: r.UserID.String(), Revision: r.Revision, MatchedSelectorIndexes: r.Indexes,
			Available: r.Available, Email: r.Email, Phone: r.Phone,
		}
	}
	result = "resolved"
	return resp, nil
}

func recipientQueryFromProto(req *iamv1.ResolveNotificationRecipientsRequest) (biz.RecipientQuery, error) {
	q := biz.RecipientQuery{Fields: biz.RecipientFields(req.GetRequestedFields())}
	tid, err := reviewID(req.GetTenantId(), "tenant_id")
	if err != nil {
		return q, err
	}
	q.TenantID = tid
	if raw := req.GetBusinessId(); raw != "" {
		if q.BusinessID, err = reviewID(raw, "business_id"); err != nil {
			return q, err
		}
	}
	for _, in := range req.GetSelectors() {
		s := biz.RecipientSelector{IncludeDescendants: in.GetIncludeDescendants()}
		var raw string
		switch v := in.GetSelector().(type) {
		case *iamv1.RecipientSelector_UserId:
			s.Kind, raw = biz.RecipientUser, v.UserId
		case *iamv1.RecipientSelector_RoleId:
			s.Kind, raw = biz.RecipientRole, v.RoleId
		case *iamv1.RecipientSelector_DepartmentId:
			s.Kind, raw = biz.RecipientDepartment, v.DepartmentId
		default:
			return q, biz.InvalidField("selectors", "缺少收件人选择器")
		}
		if s.ID, err = reviewID(raw, "selectors"); err != nil {
			return q, err
		}
		q.Selectors = append(q.Selectors, s)
	}
	for _, raw := range req.GetOnlyUserIds() {
		id, err := reviewID(raw, "only_user_ids")
		if err != nil {
			return q, err
		}
		q.OnlyUsers = append(q.OnlyUsers, id)
	}
	return q, nil
}
