package data

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/google/uuid"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// maxPolicyBytes 是 tenant_setting.security_policy 的大小上限（16 KiB）。
const maxPolicyBytes = 16 << 10

// PolicyReader 实现 biz.PolicyReader：tenant_setting.security_policy 存 SecurityPolicy 的 protojson（设计第 8.2 节）。
type PolicyReader struct{ d *Data }

var _ biz.PolicyReader = (*PolicyReader)(nil)

// NewPolicyReader 创建安全策略只读仓储。
func NewPolicyReader(d *Data) *PolicyReader { return &PolicyReader{d: d} }

// GetSecurityPolicy 实现 biz.PolicyReader。
func (r *PolicyReader) GetSecurityPolicy(ctx context.Context, tenantID uuid.UUID) (*biz.SecurityPolicy, error) {
	var row tenantSettingModel
	err := r.d.conn(ctx).Select("security_policy", "revision", "updated_at").Where("tenant_id = ?", tenantID).
		Take(&row).Error
	if isNotFound(err) {
		return nil, biz.ErrTenantNotFound.WithMetadata("tenant_id", tenantID.String())
	}
	if err != nil {
		return nil, wrap("读取安全策略", err)
	}
	p, err := DecodePolicy(row.SecurityPolicy)
	if err != nil {
		return nil, fmt.Errorf("租户 %s 的安全策略: %w", tenantID, err)
	}
	p.Revision, p.UpdatedAt = row.Revision, row.UpdatedAt
	return p, nil
}

// DecodePolicy 把存储的 protojson 解码为领域模型（未知字段忽略，兼容新旧版本）。
func DecodePolicy(raw []byte) (*biz.SecurityPolicy, error) {
	var pb iamv1.SecurityPolicy
	if len(raw) > 0 {
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, &pb); err != nil {
			return nil, fmt.Errorf("解码安全策略: %w", err)
		}
	}
	allow, err := biz.ParseAllowlist(pb.GetLoginIpAllowlist())
	if err != nil {
		return nil, err
	}
	pw, lo, ca, se := pb.GetPasswordPolicy(), pb.GetLockoutPolicy(), pb.GetCaptchaPolicy(), pb.GetSessionPolicy()
	return &biz.SecurityPolicy{
		Password: biz.PasswordPolicy{
			MinLength: int(pw.GetMinLength()), MinCharacterClasses: int(pw.GetMinCharacterClasses()),
			ForbidUsername: pw.GetForbidUsername(), MaxAge: duration(pw.GetMaxAge()),
			HistoryCount: int(pw.GetHistoryCount()),
		},
		Lockout: biz.LockoutPolicy{
			MaxFailures: int(lo.GetMaxFailures()), FailureWindow: duration(lo.GetFailureWindow()),
			LockDuration: duration(lo.GetLockDuration()),
		},
		Captcha: biz.CaptchaPolicy{
			Mode: biz.CaptchaMode(ca.GetMode()), FailureThreshold: int(ca.GetFailureThreshold()),
		},
		Session: biz.SessionPolicy{
			IdleTimeout: duration(se.GetIdleTimeout()), AbsoluteTimeout: duration(se.GetAbsoluteTimeout()),
			MaxSessionsPerUser: int(se.GetMaxSessionsPerUser()),
		},
		LoginIPAllowlist: allow,
	}, nil
}

// EncodePolicy 把领域模型编码为存储的 protojson（字段名为 proto 原名）。
func EncodePolicy(p *biz.SecurityPolicy) ([]byte, error) {
	allow := make([]string, 0, len(p.LoginIPAllowlist))
	for _, pfx := range p.LoginIPAllowlist {
		allow = append(allow, pfx.String())
	}
	pb := &iamv1.SecurityPolicy{
		PasswordPolicy: &iamv1.SecurityPolicy_PasswordPolicy{
			MinLength: toInt32(p.Password.MinLength), MinCharacterClasses: toInt32(p.Password.MinCharacterClasses),
			ForbidUsername: p.Password.ForbidUsername, MaxAge: durationpb.New(p.Password.MaxAge),
			HistoryCount: toInt32(p.Password.HistoryCount),
		},
		LockoutPolicy: &iamv1.SecurityPolicy_LockoutPolicy{
			MaxFailures: toInt32(p.Lockout.MaxFailures), FailureWindow: durationpb.New(p.Lockout.FailureWindow),
			LockDuration: durationpb.New(p.Lockout.LockDuration),
		},
		CaptchaPolicy: &iamv1.SecurityPolicy_CaptchaPolicy{
			Mode:             iamv1.SecurityPolicy_CaptchaPolicy_Mode(toInt32(int(p.Captcha.Mode))),
			FailureThreshold: toInt32(p.Captcha.FailureThreshold),
		},
		SessionPolicy: &iamv1.SecurityPolicy_SessionPolicy{
			IdleTimeout:        durationpb.New(p.Session.IdleTimeout),
			AbsoluteTimeout:    durationpb.New(p.Session.AbsoluteTimeout),
			MaxSessionsPerUser: toInt32(p.Session.MaxSessionsPerUser),
		},
		LoginIpAllowlist: allow,
	}
	raw, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(pb)
	if err != nil {
		return nil, fmt.Errorf("编码安全策略: %w", err)
	}
	if len(raw) > maxPolicyBytes {
		return nil, biz.ErrSecurityPolicyInvalid.WithMetadata("field", "security_policy")
	}
	return raw, nil
}

func duration(d *durationpb.Duration) time.Duration {
	if d == nil {
		return 0
	}
	return d.AsDuration()
}
