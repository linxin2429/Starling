package dispatch

import (
	"bytes"
	"net/mail"
	"net/url"
	"path"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// Channels 返回可独立限流的八个外发类别。
func Channels() []Channel {
	return []Channel{SMTP, AliSMS, TencentSMS, AliVoice, DingTalk, Feishu, WeCom, Webhook}
}

// DeliveryCapable 只说明具备可核验的终端回证协议，不能推断本次已送达。
func (c Channel) DeliveryCapable(e Endpoint) bool {
	return c == AliSMS || c == TencentSMS || c == AliVoice || c == Webhook && e.QueryURL != "" && len(e.ReceiptKey) > 0
}

// Address 返回固定的 TLS 目标。实际连接还须通过出口许可和网络策略。
func (c Channel) Address(e Endpoint) (string, int) {
	switch c {
	case SMTP:
		return e.Host, 465
	case AliSMS:
		return "dysmsapi.aliyuncs.com", 443
	case TencentSMS:
		return "sms.tencentcloudapi.com", 443
	case AliVoice:
		return "dyvmsapi.aliyuncs.com", 443
	case DingTalk:
		return "oapi.dingtalk.com", 443
	case Feishu:
		return "open.feishu.cn", 443
	case WeCom:
		return "qyapi.weixin.qq.com", 443
	case Webhook:
		if u, err := url.Parse(e.URL); err == nil {
			return u.Hostname(), 443
		}
	}
	return "", 0
}

func invalid(msg string) error {
	return errorx.InvalidArgument(errorx.ReasonInvalidArgument, msg)
}

func matches(pattern, text string) bool {
	ok, err := regexp.MatchString(pattern, text)
	return err == nil && ok
}

func scalar(s string, maxLen int) bool {
	return s != "" && len(s) <= maxLen && utf8.ValidString(s) && !strings.ContainsFunc(s, unicode.IsControl)
}

func domain(s string) bool {
	if len(s) > 253 || strings.HasSuffix(s, ".localhost") || !strings.Contains(s, ".") || !matches(`[a-z]$`, s) {
		return false
	}
	for label := range strings.SplitSeq(s, ".") {
		if !matches(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`, label) {
			return false
		}
	}
	return true
}

// NormalizeAddress 对发送目标使用同一套规范化。未验证的号码绝不自动补区号或猜测地址。
func NormalizeAddress(c Channel, raw string) (string, error) {
	switch c {
	case SMTP:
		local, host, ok := strings.Cut(raw, "@")
		host = strings.ToLower(host)
		if ok && validMailbox(local, host) {
			return local + "@" + host, nil
		}
	case AliSMS, TencentSMS, AliVoice:
		if matches(`^\+861[3-9][0-9]{9}$`, raw) {
			return raw, nil
		}
	default:
		return "", invalid("该协议不接受指定收件地址")
	}
	return "", invalid("外发地址不合规")
}

func validMailbox(local, host string) bool {
	if !domain(host) || !scalar(local, 64) || len(local)+len(host) > 253 || !matches(`^[!-~]+$`, local) {
		return false
	}
	raw := local + "@" + host
	a, err := mail.ParseAddress(raw)
	return err == nil && a.Name == "" && a.Address == raw
}

func webhookURL(raw string) (string, bool) {
	if !strings.HasPrefix(raw, "https://") || len(raw) > 2048 || strings.ContainsAny(raw, "%?#@\\") {
		return "", false
	}
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || !domain(u.Hostname()) || u.Host != u.Hostname() && u.Host != u.Hostname()+":443" {
		return "", false
	}
	return u.Hostname(), matches(`^/[A-Za-z0-9._~/-]*$`, u.Path) && path.Clean(u.Path) == u.Path
}

func (e Endpoint) validWebhook() bool {
	host, ok := webhookURL(e.URL)
	if !ok || len(e.SigningKey) < 32 || len(e.SigningKey) > 256 {
		return false
	}
	if e.QueryURL == "" {
		return len(e.ReceiptKey) == 0
	}
	q, qok := webhookURL(e.QueryURL)
	return qok && host == q && e.QueryURL != e.URL && len(e.ReceiptKey) >= 32 &&
		len(e.ReceiptKey) <= 256 && !bytes.Equal(e.SigningKey, e.ReceiptKey)
}

func (e Endpoint) validAli(c Channel) bool {
	if !scalar(e.AccountID, 128) || !matches(`^[a-zA-Z0-9_-]{1,128}$`, e.AccessKeyID) ||
		!scalar(e.AccessKeySecret, 256) {
		return false
	}
	if c == AliVoice {
		return e.SignName == "" && (e.Caller == "" || matches(`^[A-Za-z0-9_-]{1,32}$`, e.Caller))
	}
	return e.Caller == "" && scalar(e.SignName, 128)
}

func (e Endpoint) validTencent() bool {
	return matches(`^[0-9]{1,32}$`, e.SDKAppID) && matches(`^[A-Za-z0-9_-]{1,128}$`, e.SecretID) &&
		scalar(e.SecretKey, 256) && matches(`^[a-z-]{2,32}$`, e.Region) && scalar(e.SignName, 128)
}

// Validate 校验只写候选。解析期不进行 DNS 查询、探测或外发。
func (e Endpoint) Validate(c Channel) error {
	var ok bool
	switch c {
	case SMTP:
		sender, err := NormalizeAddress(SMTP, e.Sender)
		ok = err == nil && sender == e.Sender && domain(e.Host) && scalar(e.Username, 320) && scalar(e.Password, 1024)
	case AliVoice, AliSMS:
		ok = e.validAli(c)
	case TencentSMS:
		ok = e.validTencent()
	case DingTalk, Feishu:
		ok = matches(`^[A-Za-z0-9_-]{1,512}$`, e.Token) && scalar(string(e.SigningKey), 512)
	case WeCom:
		ok = matches(`^[A-Za-z0-9_-]{1,512}$`, e.Token) && len(e.SigningKey) == 0
	case Webhook:
		ok = e.validWebhook()
	}
	if !ok || !e.singleProtocol(c) {
		return invalid("渠道类型、固定端点或凭据不合规")
	}
	return nil
}

// Identity 输出静态身份分量，仅用于租户域内计算盲索引，机器人令牌不允许落日志或明文存储。
func (e Endpoint) Identity(c Channel) string {
	parts := []string{string(c)}
	switch c {
	case SMTP:
		parts = append(parts, e.Host, e.Sender, e.Username)
	case AliSMS, AliVoice:
		parts = append(parts, e.AccountID, e.SignName, e.Caller)
	case TencentSMS:
		parts = append(parts, e.SDKAppID, e.Region, e.SignName)
	case DingTalk, Feishu, WeCom:
		parts = append(parts, e.Token)
	case Webhook:
		parts = append(parts, e.URL, e.QueryURL)
	default:
		return ""
	}
	return strings.Join(parts, "\x00")
}

// SameIdentity 轮换只允许替换同主体、同目的的密钥，不能切换账号或从普通模式切到签收。
func (e Endpoint) SameIdentity(c Channel, other Endpoint) bool {
	return e.Validate(c) == nil && other.Validate(c) == nil && e.Identity(c) == other.Identity(c)
}

// 使用反向白名单，任何意外混入的另一类凭据都不能随允许的字段下发。
func (e Endpoint) singleProtocol(c Channel) bool {
	switch c {
	case SMTP:
		e.Host, e.Sender, e.Username, e.Password = "", "", "", ""
	case AliVoice, AliSMS:
		e.AccountID, e.AccessKeyID, e.AccessKeySecret, e.SignName, e.Caller = "", "", "", "", ""
	case TencentSMS:
		e.SDKAppID, e.SecretID, e.SecretKey, e.Region, e.SignName = "", "", "", "", ""
	case DingTalk, Feishu, WeCom:
		e.Token, e.SigningKey = "", nil
	case Webhook:
		e.URL, e.QueryURL, e.SigningKey, e.ReceiptKey = "", "", nil, nil
	default:
		return false
	}
	return e.empty()
}

func (e Endpoint) empty() bool {
	for _, v := range []string{
		e.Host, e.Sender, e.Username, e.Password, e.AccountID, e.AccessKeyID, e.AccessKeySecret,
		e.SignName, e.Caller, e.SDKAppID, e.SecretID, e.SecretKey, e.Region, e.Token, e.URL, e.QueryURL,
	} {
		if v != "" {
			return false
		}
	}
	return len(e.SigningKey) == 0 && len(e.ReceiptKey) == 0
}
