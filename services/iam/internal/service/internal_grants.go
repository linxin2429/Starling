package service

import (
	"context"
	"strconv"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// GrantMetrics 只记录固定种类的调用方与处理结果，绝不记录请求和收件人。
type GrantMetrics interface {
	GrantChecked(caller, result string)
	RecipientsResolved(result string)
}

// SetGrants 设置强复核及独立并发上限，避免大量复核耗尽身份验证连接。
func (s *InternalService) SetGrants(reviewer *biz.GrantReviewer, metrics GrantMetrics, limit int) {
	s.grants = reviewer
	s.grantSlots = make(chan struct{}, max(1, limit))
	s.grantMetrics = metrics
}

// BatchCheckGrants 用单个主库快照复核长期授权，按原顺序回传每项结论。
func (s *InternalService) BatchCheckGrants(ctx context.Context, req *iamv1.BatchCheckGrantsRequest) (
	*iamv1.BatchCheckGrantsResponse, error,
) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	result := "error"
	defer func() {
		if s.grantMetrics != nil {
			p, _ := principal.From(ctx)
			var caller string
			if p.IsService() {
				caller = p.ID
			}
			s.grantMetrics.GrantChecked(caller, result)
		}
	}()
	select {
	case s.grantSlots <- struct{}{}:
		defer func() { <-s.grantSlots }()
	default:
		return nil, errorx.ResourceExhausted(errorx.ReasonRateLimited, "授权复核繁忙")
	}
	tid, err := reviewID(req.GetTenantId(), "tenant_id")
	if err != nil {
		return nil, err
	}
	checks := make([]biz.GrantCheck, len(req.GetChecks()))
	for i, c := range req.GetChecks() {
		if checks[i], err = grantCheckFromProto(c); err != nil {
			return nil, err
		}
	}
	out, err := s.grants.Review(ctx, tid, checks)
	if err != nil {
		if errorx.CodeOf(err) == errorx.CodePermissionDenied {
			result = "denied"
		}
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result = "allowed"
	for i := range out.Results {
		if !out.Results[i].Allowed {
			result = "denied"
			break
		}
	}
	return grantReviewToProto(out), nil
}

func reviewID(raw, field string) (uuid.UUID, error) {
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil || id.String() != raw {
		return uuid.Nil, biz.InvalidField(field, "需要非零规范 UUID")
	}
	return id, nil
}

func grantCheckFromProto(in *iamv1.GrantCheck) (biz.GrantCheck, error) {
	subject, err := reviewID(in.GetAuthorizerId(), "authorizer_id")
	if err != nil {
		return biz.GrantCheck{}, err
	}
	out := biz.GrantCheck{
		ID: in.GetCheckId(), Subject: biz.GrantSubject{ID: subject},
		Purpose: biz.GrantPurpose(in.GetPurpose()), Permissions: in.GetRequiredPermissions(),
		AppRevision: in.GetAppRevision(),
	}
	switch in.GetPrincipalType() {
	case commonv1.PrincipalType_PRINCIPAL_TYPE_USER:
		out.Subject.Type = biz.SubjectUser
	case commonv1.PrincipalType_PRINCIPAL_TYPE_APP:
		out.Subject.Type = biz.SubjectApp
	default:
		return out, biz.InvalidField("principal_type", "必须为用户或应用")
	}
	if e := in.GetExpectedEpochs(); e != nil {
		out.Expected = &biz.GrantEpochs{
			Tenant: e.GetTenantEpoch(), Principal: e.GetPrincipalEpoch(), Grant: e.GetGrantEpoch(),
		}
	}
	if raw := in.GetAccessKeyRef(); raw != "" {
		out.KeyID, err = reviewID(raw, "access_key_ref")
	}
	return out, err
}

func grantReviewToProto(r *biz.GrantReview) *iamv1.BatchCheckGrantsResponse {
	out := &iamv1.BatchCheckGrantsResponse{
		TenantId: r.TenantID.String(), Enabled: r.Enabled,
		TenantEpoch: r.TenantEpoch, GrantEpoch: r.GrantEpoch, TenantRevision: r.TenantRevision, Pv: r.PermVersion,
		OrgTreeVersion: r.OrgTreeVersion, CheckTime: timestamppb.New(r.CheckedAt),
		Results: make([]*iamv1.GrantResult, len(r.Results)),
	}
	for i := range r.Results {
		item := &r.Results[i]
		v := &iamv1.GrantResult{
			CheckId: item.ID, Purpose: iamv1.GrantPurpose(item.Purpose), Allowed: item.Allowed,
			PrincipalEpoch: item.PrincipalEpoch, Scope: roleScopes[item.Scope.Scope],
			Uv: item.UserVersion, AppRevision: item.AppRevision,
		}
		for _, id := range item.Scope.Orgs {
			v.DepartmentIds = append(v.DepartmentIds, id.String())
		}
		if item.ExpireAt != nil {
			v.ExpireTime = timestamppb.New(*item.ExpireAt)
		}
		out.Results[i] = v
	}
	return out
}

// RegisterEpochAudit 单独记录授权代次及触发原因，整数以十进制字符串表示，避免结构化审计丢失 int64 精度。
func RegisterEpochAudit(c *aip.Codec) {
	aip.Register(c, func(v *biz.EpochAudit) (proto.Message, error) {
		fields := map[string]any{"kind": string(v.Kind), "value": strconv.FormatInt(v.Value, 10)}
		if v.Reason != "" {
			fields["reason"] = v.Reason
		}
		return structpb.NewStruct(fields)
	})
}
