package service

import (
	"context"
	"log/slog"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/mapping"
)

// PreviewTemplate 在内存中按与发送相同的语法、变量约束和语言回退规则预览。
func (a *API) PreviewTemplate(ctx context.Context, in *v1.PreviewTemplateRequest) (*v1.PreviewTemplateResponse, error) {
	r, err := a.get(ctx, biz.Template, in.GetName(), 0)
	if err != nil {
		return nil, err
	}
	vars, err := parseList(in.GetVariables(), value)
	if err != nil {
		return nil, err
	}
	rendered, err := biz.Render(&r.Definition, biz.Sample{
		Channel: channel(in.GetChannelType()), Locale: in.GetLocale(), Zone: in.GetTimeZone(),
		Variables: vars, MemberCount: int(in.GetMemberCount()),
	})
	if err != nil {
		return nil, err
	}
	log.From(ctx).InfoContext(ctx, "预览通知模板", slog.String("resource", in.GetName()),
		slog.Int64("revision", r.Version), slog.Int("missing", len(rendered.Missing)))
	return &v1.PreviewTemplateResponse{
		Locale: rendered.Locale, Title: rendered.Content.Title,
		Body: rendered.Content.Text, MissingKeys: rendered.Missing,
	}, nil
}

func probeView(p *biz.Probe) *v1.ChannelTest {
	return &v1.ChannelTest{
		Name: "channelTests/" + p.ID.String(), Channel: nameOf(biz.Channel, p.Channel.ID),
		Revision: p.Channel.Version, Result: p.Result, Reason: p.Reason, CreateTime: mapping.
				Timestamp(p.CreatedAt),
		UpdateTime: mapping.Timestamp(p.UpdatedAt),
	}
}

// TestChannel 测试候选连接，超时只给出未定结果和回查名称。
func (a *API) TestChannel(ctx context.Context, in *v1.TestChannelRequest) (*v1.ChannelTest, error) {
	e, err := a.manage(ctx, biz.Channel, "test", v1.ChannelService_TestChannel_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	p, err := a.system.TestChannel(ctx, e)
	if err != nil {
		return nil, err
	}
	return probeView(p), nil
}

// GetChannelTest 回查本人发起的连接测试。
func (a *API) GetChannelTest(ctx context.Context, in *v1.GetChannelTestRequest) (*v1.ChannelTest, error) {
	actor, err := biz.Direct(ctx, true)
	if err != nil {
		return nil, err
	}
	id, err := idFromName(in.GetName(), "channelTests")
	if err != nil {
		return nil, err
	}
	p, err := a.system.Probe(ctx, actor, id)
	if err != nil {
		return nil, err
	}
	return probeView(p), nil
}

// SendChannelTest 仅向经重新验证的单个目标投递固定测试内容。
func (a *API) SendChannelTest(ctx context.Context, in *v1.SendChannelTestRequest) (*v1.Notification, error) {
	e, err := a.manage(ctx, biz.Channel, "sendTest", v1.ChannelService_SendChannelTest_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	sel, err := selector(in.GetRecipient())
	if err != nil {
		return nil, err
	}
	n, err := a.system.SendTest(ctx, e, sel, in.GetConfirmBilling())
	if err != nil {
		return nil, err
	}
	return noticeView(n), nil
}

func challengeView(c *biz.Challenge) *v1.AddressChallenge {
	out := &v1.AddressChallenge{ChallengeId: c.ID.String(), ExpireTime: mapping.Timestamp(c.ExpiresAt)}
	if c.Sequence > 0 {
		out.Etag = aip.Etag(c.Sequence)
	}
	return out
}

// RequestContactVerification 由另一位审批人发起与候选内容绑定的挑战。
func (a *API) RequestContactVerification(ctx context.Context,
	in *v1.RequestContactVerificationRequest,
) (*v1.AddressChallenge, error) {
	e, err := a.manage(ctx, biz.Contact, "requestVerification",
		v1.ContactService_RequestContactVerification_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	c, err := a.system.RequestContact(ctx, e)
	if err != nil {
		return nil, err
	}
	return challengeView(c), nil
}

// VerifyContact 核对候选内容、验证码与授权依据后发布联系人。
func (a *API) VerifyContact(ctx context.Context, in *v1.VerifyContactRequest) (*v1.Contact, error) {
	e, err := a.manage(ctx, biz.Contact, "verify", v1.ContactService_VerifyContact_FullMethodName, in, nil)
	if err != nil {
		return nil, err
	}
	id, err := objectID(in.GetChallengeId())
	if err != nil {
		return nil, err
	}
	result, err := a.system.Verify(ctx, &biz.Verify{
		Call: e.Call, Expected: e.Expected, ContactID: e.ID, ChallengeID: id, Code: in.
			GetCode(), ConsentRef: in.GetConsentRef(),
	})
	if err != nil {
		return nil, err
	}
	return contactView(result.Resource), nil
}
