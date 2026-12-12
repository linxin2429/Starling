package service

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/netip"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// policyName 是安全策略的资源名（单例资源）。
const policyName = "securityPolicy"

// policyUpdatableFields 是 UpdateSecurityPolicy 可更新的顶层字段（子路径由 biz.PolicyLeaves 展开为叶子）。
var policyUpdatableFields = []string{
	"password_policy", "lockout_policy", "captcha_policy", "session_policy", "login_ip_allowlist",
}

// policySetLeaves 返回请求中取值非零的叶子（升序）：数值非 0、bool 为 true、Duration 已设置、枚举非 UNSPECIFIED、
// 白名单非空（隐式掩码，零值视为未提供）。
func policySetLeaves(p *iamv1.SecurityPolicy) []string {
	pw, lo, ca, se := p.GetPasswordPolicy(), p.GetLockoutPolicy(), p.GetCaptchaPolicy(), p.GetSessionPolicy()
	set := map[string]bool{
		biz.PolicyFieldMinLength:           pw.GetMinLength() != 0,
		biz.PolicyFieldMinCharacterClasses: pw.GetMinCharacterClasses() != 0,
		biz.PolicyFieldForbidUsername:      pw.GetForbidUsername(),
		biz.PolicyFieldMaxAge:              pw.GetMaxAge() != nil,
		biz.PolicyFieldHistoryCount:        pw.GetHistoryCount() != 0,
		biz.PolicyFieldMaxFailures:         lo.GetMaxFailures() != 0,
		biz.PolicyFieldFailureWindow:       lo.GetFailureWindow() != nil,
		biz.PolicyFieldLockDuration:        lo.GetLockDuration() != nil,
		biz.PolicyFieldCaptchaMode:         ca.GetMode() != iamv1.SecurityPolicy_CaptchaPolicy_MODE_UNSPECIFIED,
		biz.PolicyFieldCaptchaThreshold:    ca.GetFailureThreshold() != 0,
		biz.PolicyFieldIdleTimeout:         se.GetIdleTimeout() != nil,
		biz.PolicyFieldAbsoluteTimeout:     se.GetAbsoluteTimeout() != nil,
		biz.PolicyFieldMaxSessions:         se.GetMaxSessionsPerUser() != 0,
		biz.PolicyFieldLoginIPAllowlist:    len(p.GetLoginIpAllowlist()) > 0,
	}
	var out []string
	for _, leaf := range biz.PolicyLeafFields {
		if set[leaf] {
			out = append(out, leaf)
		}
	}
	slices.Sort(out)
	return out
}

// RegisterPolicyAudit 注册安全策略审计值（*biz.SecurityPolicy）的编码。
func RegisterPolicyAudit(c *aip.Codec) {
	aip.Register(c, func(p *biz.SecurityPolicy) (proto.Message, error) { return policyToProto(p), nil })
}

// policyToProto 把安全策略转换为 API 表示。
func policyToProto(p *biz.SecurityPolicy) *iamv1.SecurityPolicy {
	allow := make([]string, 0, len(p.LoginIPAllowlist))
	for _, pfx := range p.LoginIPAllowlist {
		allow = append(allow, pfx.String())
	}
	pw, lo, ca, se := p.Password, p.Lockout, p.Captcha, p.Session
	out := &iamv1.SecurityPolicy{
		Name: policyName,
		PasswordPolicy: &iamv1.SecurityPolicy_PasswordPolicy{
			MinLength: policyInt32(pw.MinLength), MinCharacterClasses: policyInt32(pw.MinCharacterClasses),
			ForbidUsername: pw.ForbidUsername, MaxAge: durationpb.New(pw.MaxAge),
			HistoryCount: policyInt32(pw.HistoryCount),
		},
		LockoutPolicy: &iamv1.SecurityPolicy_LockoutPolicy{
			MaxFailures: policyInt32(lo.MaxFailures), FailureWindow: durationpb.New(lo.FailureWindow),
			LockDuration: durationpb.New(lo.LockDuration),
		},
		CaptchaPolicy: &iamv1.SecurityPolicy_CaptchaPolicy{
			Mode:             iamv1.SecurityPolicy_CaptchaPolicy_Mode(policyInt32(int(ca.Mode))),
			FailureThreshold: policyInt32(ca.FailureThreshold),
		},
		SessionPolicy: &iamv1.SecurityPolicy_SessionPolicy{
			IdleTimeout: durationpb.New(se.IdleTimeout), AbsoluteTimeout: durationpb.New(se.AbsoluteTimeout),
			MaxSessionsPerUser: policyInt32(se.MaxSessionsPerUser),
		},
		LoginIpAllowlist: allow,
		Etag:             aip.Etag(p.Revision),
	}
	if !p.UpdatedAt.IsZero() {
		out.UpdateTime = timestamppb.New(p.UpdatedAt)
	}
	return out
}

// policyInt32 把策略取值转换为 int32，超出范围时取边界值（取值已由边界校验，这里只防止溢出回绕）。
func policyInt32(v int) int32 {
	switch {
	case v > math.MaxInt32:
		return math.MaxInt32
	case v < math.MinInt32:
		return math.MinInt32
	default:
		return int32(v)
	}
}

// policyValuesFromProto 把请求中的策略取值转换为领域模型（Duration 未设置按 0；白名单另行解析）。
func policyValuesFromProto(p *iamv1.SecurityPolicy) biz.SecurityPolicy {
	pw, lo, ca, se := p.GetPasswordPolicy(), p.GetLockoutPolicy(), p.GetCaptchaPolicy(), p.GetSessionPolicy()
	return biz.SecurityPolicy{
		Password: biz.PasswordPolicy{
			MinLength: int(pw.GetMinLength()), MinCharacterClasses: int(pw.GetMinCharacterClasses()),
			ForbidUsername: pw.GetForbidUsername(), MaxAge: protoDuration(pw.GetMaxAge()),
			HistoryCount: int(pw.GetHistoryCount()),
		},
		Lockout: biz.LockoutPolicy{
			MaxFailures: int(lo.GetMaxFailures()), FailureWindow: protoDuration(lo.GetFailureWindow()),
			LockDuration: protoDuration(lo.GetLockDuration()),
		},
		Captcha: biz.CaptchaPolicy{
			Mode: biz.CaptchaMode(ca.GetMode()), FailureThreshold: int(ca.GetFailureThreshold()),
		},
		Session: biz.SessionPolicy{
			IdleTimeout: protoDuration(se.GetIdleTimeout()), AbsoluteTimeout: protoDuration(se.GetAbsoluteTimeout()),
			MaxSessionsPerUser: int(se.GetMaxSessionsPerUser()),
		},
	}
}

// protoDuration 把 Duration 转换为 time.Duration；未设置为 0。
func protoDuration(d *durationpb.Duration) time.Duration {
	if d == nil {
		return 0
	}
	return d.AsDuration()
}

// policyFields 计算请求要修改的叶子（升序）：显式 update_mask 按白名单规范化后展开为叶子（顶层消息展开为全部子字段，
// "*" 展开为全部叶子）；省略 update_mask 时只取请求中的非零叶子。
func policyFields(req *iamv1.UpdateSecurityPolicyRequest) ([]string, error) {
	sp := req.GetSecurityPolicy()
	if len(req.GetUpdateMask().GetPaths()) == 0 {
		return policySetLeaves(sp), nil
	}
	paths, err := aip.ResolveMask(req.GetUpdateMask(), sp, policyUpdatableFields...)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, p := range paths {
		leaves := biz.PolicyLeaves(p)
		if len(leaves) == 0 {
			return nil, biz.InvalidField("update_mask", "不支持更新字段 "+p)
		}
		out = append(out, leaves...)
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

// policyUpdateFromProto 把 UpdateSecurityPolicyRequest 转换为用例输入：校验资源名，计算叶子集合，白名单只在被修改时解析，
// etag 取请求字段或 metadata if-match，客户端 IP 只采信可信来源（apigw 设置的 x-iot-client-ip）。
func policyUpdateFromProto(ctx context.Context, req *iamv1.UpdateSecurityPolicyRequest,
) (biz.SecurityPolicyUpdate, error) {
	sp := req.GetSecurityPolicy()
	if name := sp.GetName(); name != "" && name != policyName {
		return biz.SecurityPolicyUpdate{}, biz.InvalidField("security_policy.name", "须为 "+policyName)
	}
	fields, err := policyFields(req)
	if err != nil {
		return biz.SecurityPolicyUpdate{}, err
	}
	in := biz.SecurityPolicyUpdate{Values: policyValuesFromProto(sp), Fields: fields}
	if slices.Contains(fields, biz.PolicyFieldLoginIPAllowlist) {
		if in.Values.LoginIPAllowlist, err = biz.ParseAllowlist(sp.GetLoginIpAllowlist()); err != nil {
			return biz.SecurityPolicyUpdate{}, prefixFieldError(err, "security_policy.")
		}
	}
	if in.ExpectedRevision, err = aip.ExpectedRevision(ctx, sp.GetEtag()); err != nil {
		return biz.SecurityPolicyUpdate{}, err
	}
	if ci := grpcx.ClientInfoFrom(ctx); ci.Trusted {
		addr, err := netip.ParseAddr(ci.IP)
		if err != nil {
			return biz.SecurityPolicyUpdate{}, fmt.Errorf("可信客户端 IP %q 无法解析: %w", ci.IP, err)
		}
		in.ClientIP = addr.Unmap()
	}
	return in, nil
}

// prefixFieldError 把字段错误 metadata 的键 field.<x> 改为 field.<prefix><x>（请求中字段的完整路径），保留原错误的 cause；
// 其他错误原样返回。
func prefixFieldError(err error, prefix string) error {
	var e *errorx.Error
	if !errors.As(err, &e) {
		return err
	}
	out := errorx.New(e.Code(), e.Reason(), e.Message()).WithCause(e.Cause())
	for k, v := range e.Metadata() {
		if rest, ok := strings.CutPrefix(k, "field."); ok {
			k = "field." + prefix + rest
		}
		out = out.WithMetadata(k, v)
	}
	return out
}
