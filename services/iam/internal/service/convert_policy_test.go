package service

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

var policyTestNow = time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)

func TestPolicyToProto(t *testing.T) {
	t.Parallel()
	p := biz.DefaultSecurityPolicy()
	p.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("2001:db8::/32")}
	p.Revision, p.UpdatedAt = 7, policyTestNow
	want := &iamv1.SecurityPolicy{
		Name: "securityPolicy",
		PasswordPolicy: &iamv1.SecurityPolicy_PasswordPolicy{
			MinLength: 12, MinCharacterClasses: 3, ForbidUsername: true, MaxAge: durationpb.New(90 * 24 * time.Hour),
			HistoryCount: 5,
		},
		LockoutPolicy: &iamv1.SecurityPolicy_LockoutPolicy{
			MaxFailures: 5, FailureWindow: durationpb.New(15 * time.Minute), LockDuration: durationpb.New(15 * time.Minute),
		},
		CaptchaPolicy: &iamv1.SecurityPolicy_CaptchaPolicy{
			Mode: iamv1.SecurityPolicy_CaptchaPolicy_MODE_AFTER_FAILURES, FailureThreshold: 3,
		},
		SessionPolicy: &iamv1.SecurityPolicy_SessionPolicy{
			IdleTimeout: durationpb.New(2 * time.Hour), AbsoluteTimeout: durationpb.New(7 * 24 * time.Hour),
			MaxSessionsPerUser: 10,
		},
		LoginIpAllowlist: []string{"192.0.2.0/24", "2001:db8::/32"},
		UpdateTime:       timestamppb.New(policyTestNow),
		Etag:             `"7"`,
	}
	got := policyToProto(&p)
	assert.True(t, proto.Equal(want, got), "%v", got)
	assert.Equal(t, p.Password, policyValuesFromProto(got).Password, "取值往返一致")
	assert.Equal(t, p.Session, policyValuesFromProto(got).Session)

	assert.Nil(t, policyToProto(&biz.SecurityPolicy{}).GetUpdateTime(), "未知更新时间不输出")
	assert.Equal(t, int32(2147483647), policyInt32(1<<40))
	assert.Equal(t, int32(-2147483648), policyInt32(-1<<40))

	c := aip.NewCodec("审计值")
	RegisterPolicyAudit(c)
	m, err := c.Encode(&p)
	require.NoError(t, err)
	assert.True(t, proto.Equal(want, m))
}

func TestPolicyFields(t *testing.T) {
	t.Parallel()
	def := biz.DefaultSecurityPolicy()
	def.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}
	full := policyToProto(&def)
	tests := []struct {
		name   string
		mask   []string
		policy *iamv1.SecurityPolicy
		want   []string
		bad    bool
	}{
		{
			"显式叶子",
			[]string{"lockout_policy.max_failures"},
			&iamv1.SecurityPolicy{},
			[]string{biz.PolicyFieldMaxFailures},
			false,
		},
		{
			"显式顶层消息展开为全部子字段",
			[]string{"captcha_policy", "captcha_policy.mode"},
			&iamv1.SecurityPolicy{},
			[]string{biz.PolicyFieldCaptchaThreshold, biz.PolicyFieldCaptchaMode},
			false,
		},
		{
			"显式白名单（空值也修改）",
			[]string{"login_ip_allowlist"},
			&iamv1.SecurityPolicy{},
			[]string{biz.PolicyFieldLoginIPAllowlist},
			false,
		},
		{"星号展开为全部叶子", []string{"*"}, &iamv1.SecurityPolicy{}, sortedLeaves(), false},
		{"隐式：只取非零叶子", nil, &iamv1.SecurityPolicy{
			PasswordPolicy: &iamv1.SecurityPolicy_PasswordPolicy{MinLength: 14, ForbidUsername: false},
			LockoutPolicy:  &iamv1.SecurityPolicy_LockoutPolicy{LockDuration: durationpb.New(0)},
			CaptchaPolicy:  &iamv1.SecurityPolicy_CaptchaPolicy{Mode: iamv1.SecurityPolicy_CaptchaPolicy_MODE_ALWAYS},
			Etag:           `"3"`,
		}, []string{biz.PolicyFieldCaptchaMode, biz.PolicyFieldLockDuration, biz.PolicyFieldMinLength}, false},
		{"隐式：全部字段非零", nil, full, sortedLeaves(), false},
		{"隐式：空请求", nil, &iamv1.SecurityPolicy{}, nil, false},
		{"不可更新的字段", []string{"etag"}, &iamv1.SecurityPolicy{}, nil, true},
		{"资源名不可更新", []string{"name"}, &iamv1.SecurityPolicy{}, nil, true},
		{"不存在的子路径", []string{"lockout_policy.nope"}, &iamv1.SecurityPolicy{}, nil, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			req := &iamv1.UpdateSecurityPolicyRequest{SecurityPolicy: tt.policy}
			if tt.mask != nil {
				req.UpdateMask = &fieldmaskpb.FieldMask{Paths: tt.mask}
			}
			got, err := policyFields(req)
			if tt.bad {
				assert.Contains(t, errorx.From(err).Metadata(), "field.update_mask")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// sortedLeaves 返回按字典序排列的全部 14 个叶子。
func sortedLeaves() []string {
	return []string{
		biz.PolicyFieldCaptchaThreshold, biz.PolicyFieldCaptchaMode, biz.PolicyFieldFailureWindow,
		biz.PolicyFieldLockDuration, biz.PolicyFieldMaxFailures, biz.PolicyFieldLoginIPAllowlist,
		biz.PolicyFieldForbidUsername, biz.PolicyFieldHistoryCount, biz.PolicyFieldMaxAge,
		biz.PolicyFieldMinCharacterClasses, biz.PolicyFieldMinLength, biz.PolicyFieldAbsoluteTimeout,
		biz.PolicyFieldIdleTimeout, biz.PolicyFieldMaxSessions,
	}
}

func TestPolicyUpdateFromProto(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	req := func(p *iamv1.SecurityPolicy, mask ...string) *iamv1.UpdateSecurityPolicyRequest {
		r := &iamv1.UpdateSecurityPolicyRequest{SecurityPolicy: p}
		if mask != nil {
			r.UpdateMask = &fieldmaskpb.FieldMask{Paths: mask}
		}
		return r
	}

	in, err := policyUpdateFromProto(ctx, req(&iamv1.SecurityPolicy{
		Name: "securityPolicy", Etag: `"4"`,
		LockoutPolicy:    &iamv1.SecurityPolicy_LockoutPolicy{MaxFailures: 6, FailureWindow: durationpb.New(time.Hour)},
		LoginIpAllowlist: []string{"192.0.2.7", "10.1.0.0/16"},
	}))
	require.NoError(t, err)
	assert.Equal(t, []string{biz.PolicyFieldFailureWindow, biz.PolicyFieldMaxFailures, biz.PolicyFieldLoginIPAllowlist},
		in.Fields)
	assert.Equal(t, 6, in.Values.Lockout.MaxFailures)
	assert.Equal(t, time.Hour, in.Values.Lockout.FailureWindow)
	assert.Zero(t, in.Values.Lockout.LockDuration, "未设置的 Duration 为 0")
	assert.Equal(t, []netip.Prefix{netip.MustParsePrefix("192.0.2.7/32"), netip.MustParsePrefix("10.1.0.0/16")},
		in.Values.LoginIPAllowlist)
	assert.Equal(t, int64(4), in.ExpectedRevision)
	assert.False(t, in.ClientIP.IsValid(), "没有可信客户端 IP")

	// 白名单不在修改范围内时不解析。
	in, err = policyUpdateFromProto(ctx, req(&iamv1.SecurityPolicy{
		LoginIpAllowlist: []string{"nope"}, PasswordPolicy: &iamv1.SecurityPolicy_PasswordPolicy{MinLength: 14},
	}, "password_policy.min_length"))
	require.NoError(t, err)
	assert.Nil(t, in.Values.LoginIPAllowlist)

	// 白名单解析错误带完整字段路径。
	_, err = policyUpdateFromProto(ctx, req(&iamv1.SecurityPolicy{LoginIpAllowlist: []string{"10.0.0.0/8", "nope"}}))
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	assert.Equal(t, "须为 CIDR 或 IP 地址", errorx.From(err).Metadata()["field.security_policy.login_ip_allowlist[1]"])

	// 资源名只能为空或 securityPolicy。
	_, err = policyUpdateFromProto(ctx, req(&iamv1.SecurityPolicy{Name: "tenants/x"}))
	assert.Contains(t, errorx.From(err).Metadata(), "field.security_policy.name")

	// 非法掩码。
	_, err = policyUpdateFromProto(ctx, req(&iamv1.SecurityPolicy{}, "etag"))
	assert.Contains(t, errorx.From(err).Metadata(), "field.update_mask")

	// etag：请求字段为空时取 if-match；无法解析返回 CONFLICT。
	mdCtx := metadata.NewIncomingContext(ctx, metadata.Pairs("if-match", `"9"`))
	in, err = policyUpdateFromProto(mdCtx, req(&iamv1.SecurityPolicy{}))
	require.NoError(t, err)
	assert.Equal(t, int64(9), in.ExpectedRevision)
	_, err = policyUpdateFromProto(ctx, req(&iamv1.SecurityPolicy{Etag: "bad"}))
	require.ErrorIs(t, err, biz.ErrConflict)

	// 客户端 IP 只采信可信来源，IPv4 映射地址还原。
	for _, tc := range []struct {
		ci   grpcx.ClientInfo
		want netip.Addr
	}{
		{grpcx.ClientInfo{IP: "192.0.2.10", Trusted: true}, netip.MustParseAddr("192.0.2.10")},
		{grpcx.ClientInfo{IP: "::ffff:192.0.2.10", Trusted: true}, netip.MustParseAddr("192.0.2.10")},
		{grpcx.ClientInfo{IP: "192.0.2.10"}, netip.Addr{}},
	} {
		in, err = policyUpdateFromProto(grpcx.WithClientInfo(ctx, tc.ci), req(&iamv1.SecurityPolicy{}))
		require.NoError(t, err)
		assert.Equal(t, tc.want, in.ClientIP, "%+v", tc.ci)
	}
	_, err = policyUpdateFromProto(grpcx.WithClientInfo(ctx, grpcx.ClientInfo{IP: "bad", Trusted: true}),
		req(&iamv1.SecurityPolicy{}))
	require.Error(t, err, "可信来源的 IP 无法解析时不静默跳过自锁保护")
}

func TestPrefixFieldError(t *testing.T) {
	t.Parallel()
	plain := errors.New("x")
	assert.Same(t, plain, prefixFieldError(plain, "a."))
	err := prefixFieldError(biz.InvalidField("b", "m").WithMetadata("other", "v"), "a.")
	md := errorx.From(err).Metadata()
	assert.Equal(t, map[string]string{"field.a.b": "m", "other": "v"}, md)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	// 原错误的 cause 保留在错误链上
	cause := errors.New("cause")
	err = prefixFieldError(biz.InvalidField("b", "m").WithCause(cause), "a.")
	require.ErrorIs(t, err, cause)
	assert.Equal(t, map[string]string{"field.a.b": "m"}, errorx.From(err).Metadata())
}

// TestPolicyUpdateRequestsValidate 覆盖「只带单个字段的 PATCH 通过 protovalidate」（下界大于 0 的字段零值跳过校验）。
func TestPolicyUpdateRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	for name, p := range map[string]*iamv1.SecurityPolicy{
		"lockout_policy.max_failures": {LockoutPolicy: &iamv1.SecurityPolicy_LockoutPolicy{MaxFailures: 6}},
		"password_policy.min_length":  {PasswordPolicy: &iamv1.SecurityPolicy_PasswordPolicy{MinLength: 14}},
		"login_ip_allowlist":          {LoginIpAllowlist: []string{"192.0.2.0/24"}},
	} {
		req := &iamv1.UpdateSecurityPolicyRequest{
			SecurityPolicy: p, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{name}},
		}
		assert.NoError(t, v.Validate(req), name)
	}
}
