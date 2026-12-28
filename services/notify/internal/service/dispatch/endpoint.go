// Package dispatch 负责通知内外进程间的工作提示、单次许可、敏感材料及有限证据转换。
package dispatch

import (
	"bytes"
	"strings"

	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/errorx"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

func channel(t notifyv1.ChannelType) biz.Channel {
	return biz.Channel(strings.TrimPrefix(t.String(), "CHANNEL_TYPE_"))
}

// Endpoint 校验并转换渠道的只写配置。不执行外部解析，不在错误中回显任何敏感输入。
func Endpoint(t notifyv1.ChannelType, p *notifyv1.DispatchEndpoint) (biz.Endpoint, error) {
	var e biz.Endpoint
	switch {
	case p.GetSmtp() != nil:
		v := p.GetSmtp()
		e.Host, e.Sender, e.Username, e.Password = v.GetHost(), v.GetSender(), v.GetUsername(), v.GetPassword()
	case p.GetAliyun() != nil:
		v := p.GetAliyun()
		e.AccountID, e.AccessKeyID, e.AccessKeySecret = v.GetAccountId(), v.GetAccessKeyId(), v.GetAccessKeySecret()
		e.SignName, e.Caller = v.GetSignName(), v.GetCaller()
	case p.GetTencent() != nil:
		v := p.GetTencent()
		e.SDKAppID, e.SecretID, e.SecretKey = v.GetSdkAppId(), v.GetSecretId(), v.GetSecretKey()
		e.Region, e.SignName = v.GetRegion(), v.GetSignName()
	case p.GetRobot() != nil:
		v := p.GetRobot()
		e.Token, e.SigningKey = v.GetToken(), []byte(v.GetSigningKey())
	case p.GetWebhook() != nil:
		v := p.GetWebhook()
		e.URL, e.QueryURL = v.GetUrl(), v.GetQueryUrl()
		e.SigningKey, e.ReceiptKey = bytes.Clone(v.GetSigningKey()), bytes.Clone(v.GetReceiptKey())
	}
	c := channel(t)
	if err := e.Validate(c); err != nil {
		return biz.Endpoint{}, err
	}
	host, _ := c.Address(e)
	if err := egress.CheckFQDN(host); err != nil {
		return biz.Endpoint{}, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "渠道目标域名不合法")
	}
	return e, nil
}
