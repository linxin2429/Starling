package adapter

import (
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

type robotReply struct {
	ErrCode    jsontext.Value `json:"errcode"`
	ErrMessage string         `json:"errmsg"`
	Code       jsontext.Value `json:"code"`
}

func (a *Adapter) robot(ctx context.Context, op *attempt) biz.Observation {
	request, err := robotRequest(op.Material, a.clk.Now())
	if err != nil {
		return problem(biz.NotSent, "INVALID_MATERIAL")
	}
	var reply robotReply
	if obs, ok := a.postJSON(ctx, op, request, &reply); !ok {
		return obs
	}
	return robotResult(op, &reply)
}

// 不开放自定义路径、消息结构、额外提醒对象或代理参数。
func robotRequest(m biz.Material, now time.Time) (egress.Request, error) {
	r := egress.Request{Header: mediaHeader()}
	var body any
	switch m.Channel {
	case biz.Feishu:
		r.URL = "https://open.feishu.cn/open-apis/bot/v2/hook/" + m.Endpoint.Token
		stamp := strconv.FormatInt(now.Unix(), 10)
		sign := base64.StdEncoding.EncodeToString(mac([]byte(stamp+"\n"+string(m.Endpoint.SigningKey)), ""))
		body = map[string]any{
			"timestamp": stamp,
			"sign":      sign, "msg_type": "text", "content": map[string]string{"text": m.Content.Text},
		}
	case biz.DingTalk, biz.WeCom:
		if m.Channel == biz.DingTalk {
			stamp := strconv.FormatInt(now.UnixMilli(), 10)
			sign := mac(m.Endpoint.SigningKey, stamp+"\n"+string(m.Endpoint.SigningKey))
			query := url.Values{
				"access_token": {m.Endpoint.Token},
				"timestamp":    {stamp}, "sign": {base64.StdEncoding.EncodeToString(sign)},
			}
			r.URL = "https://oapi.dingtalk.com/robot/send?" + query.Encode()
		} else {
			r.URL = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=" + url.QueryEscape(m.Endpoint.Token)
		}
		body = map[string]any{"msgtype": "text", "text": map[string]string{"content": m.Content.Text}}
	default:
		return r, egress.ErrInvalidURL
	}
	var err error
	r.Body, err = biz.Encode(body)
	return r, err
}

func robotResult(op *attempt, r *robotReply) biz.Observation {
	raw := string(r.ErrCode)
	if op.Channel == biz.Feishu {
		raw = string(r.Code)
	}
	if raw == "0" || op.Channel == biz.DingTalk && raw == `"0"` {
		return success(biz.Accepted, "BOT_ACCEPTED", "")
	}
	if _, err := strconv.ParseInt(raw, 10, 32); err != nil {
		return unconfirmed(op)
	}
	switch raw {
	case "45009", "130101", "9499", "429":
		return problem(biz.Rejected, "RATE_LIMIT")
	case "310000":
		if strings.Contains(strings.ToLower(r.ErrMessage), "keyword") || strings.Contains(r.ErrMessage, "关键词") {
			return problem(biz.Rejected, "KEYWORD")
		}
		return problem(biz.Rejected, "IDENTITY")
	case "19024":
		return problem(biz.Rejected, "KEYWORD")
	case "19021", "93000":
		return problem(biz.Rejected, "IDENTITY")
	default:
		return problem(biz.Rejected, "REQUEST")
	}
}
