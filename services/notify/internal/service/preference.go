package service

import (
	"context"
	"strings"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/mapping"
)

func preferenceView(p *biz.Preference) *v1.MyPreference {
	return &v1.MyPreference{
		Name: "notificationPreferences/" + p.UserID.String(), Disabled: p.Disabled,
		Locale: p.Locale, TimeZone: p.Quiet.Zone, QuietHours: convert(p.Quiet.Windows, windowView),
		Subscriptions: convert(p.Subscriptions, func(s biz.Subscription) *v1.Subscription {
			return &v1.Subscription{
				Category:    categoryType(s.Category),
				ChannelType: channelType(s.Channel), Enabled: s.Enabled,
			}
		}),
		EmailVerified: p.EmailVerified, PhoneVerified: p.PhoneVerified,
		Revision: p.Revision, Etag: aip.Etag(p.Revision), CreateTime: mapping.Timestamp(p.CreatedAt),
		UpdateTime: mapping.Timestamp(p.UpdatedAt),
	}
}

// GetMyPreference 只读取本人偏好与经过当前地址核验的证明标记。
func (a *API) GetMyPreference(ctx context.Context, _ *v1.GetMyPreferenceRequest) (*v1.MyPreference, error) {
	user, err := biz.Direct(ctx, false)
	if err != nil {
		return nil, err
	}
	p, err := a.system.Preference(ctx, user)
	if err != nil {
		return nil, err
	}
	return preferenceView(p), nil
}

// UpdateMyPreference 按字段掩码更新本人选择。用户不能写入核验结果。
func (a *API) UpdateMyPreference(ctx context.Context, in *v1.UpdateMyPreferenceRequest) (*v1.MyPreference, error) {
	obj := in.GetMyPreference()
	call, err := a.self(ctx, obj.GetName(), v1.PreferenceService_UpdateMyPreference_FullMethodName, in)
	if err != nil {
		return nil, err
	}
	expected, err := aip.ExpectedRevision(ctx, obj.GetEtag())
	if err != nil {
		return nil, err
	}
	fields, err := aip.ResolveMask(in.GetUpdateMask(), obj, "disabled", "locale",
		"time_zone", "quiet_hours", "subscriptions")
	if err != nil {
		return nil, err
	}
	p, err := a.system.UpdatePreference(ctx, call, &biz.Preference{
		UserID: call.UserID, Disabled: obj.GetDisabled(), Locale: obj.GetLocale(),
		Quiet: biz.Schedule{Zone: obj.GetTimeZone(), Windows: convert(obj.GetQuietHours(), window)},
		Subscriptions: convert(obj.GetSubscriptions(), func(s *v1.Subscription) biz.Subscription {
			return biz.Subscription{Category: category(s.GetCategory()), Channel: channel(s.
				GetChannelType()), Enabled: s.GetEnabled()}
		}),
	}, fields, expected)
	if err != nil {
		return nil, err
	}
	return preferenceView(p), nil
}

// RequestMyAddressVerification 挑战目标只从当前用户的权威档案中获取。
func (a *API) RequestMyAddressVerification(ctx context.Context,
	in *v1.RequestMyAddressVerificationRequest,
) (*v1.AddressChallenge, error) {
	call, err := a.self(ctx, in.GetName(), v1.PreferenceService_RequestMyAddressVerification_FullMethodName, in)
	if err != nil {
		return nil, err
	}
	field := strings.TrimPrefix(in.GetAddressType().String(), "ADDRESS_TYPE_")
	c, err := a.system.RequestSelf(ctx, call, field)
	if err != nil {
		return nil, err
	}
	return challengeView(c), nil
}

// VerifyMyAddress 记录本人持有证明，不替用户开启订阅。
func (a *API) VerifyMyAddress(ctx context.Context, in *v1.VerifyMyAddressRequest) (*v1.MyPreference, error) {
	call, err := a.self(ctx, in.GetName(), v1.PreferenceService_VerifyMyAddress_FullMethodName, in)
	if err != nil {
		return nil, err
	}
	id, err := objectID(in.GetChallengeId())
	if err != nil {
		return nil, err
	}
	_, err = a.system.Verify(ctx, &biz.Verify{Call: *call, ChallengeID: id, Code: in.GetCode()})
	if err != nil {
		return nil, err
	}
	return a.GetMyPreference(ctx, nil)
}
