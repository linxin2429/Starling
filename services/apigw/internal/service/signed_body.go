package service

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// 签名动作均以 URL 确定唯一目标，业务参数只能来自完整签名的 JSON 请求体。
type signedAction interface {
	proto.Message
	GetName() string
}

func newSignedAction(rpc string) signedAction {
	switch rpc {
	case rulev1.RuleService_TriggerRuleWebhook_FullMethodName:
		return &rulev1.TriggerRuleWebhookRequest{}
	case rulev1.SubscriptionService_IssueSubscriptionGroupTicket_FullMethodName:
		return &rulev1.IssueSubscriptionGroupTicketRequest{}
	case rulev1.SubscriptionService_PullSubscriptionMessages_FullMethodName:
		return &rulev1.PullSubscriptionMessagesRequest{}
	case rulev1.SubscriptionService_AckSubscriptionMessages_FullMethodName:
		return &rulev1.AckSubscriptionMessagesRequest{}
	case rulev1.SubscriptionService_NackSubscriptionMessages_FullMethodName:
		return &rulev1.NackSubscriptionMessagesRequest{}
	case rulev1.SubscriptionService_ExtendSubscriptionLeases_FullMethodName:
		return &rulev1.ExtendSubscriptionLeasesRequest{}
	default:
		return nil
	}
}

// checkSignedBody 在验签、限流之后和幂等占位之前拒绝多义输入。普通转码会忽略未知字段、用路径覆盖
// name 且只取第一个 JSON 值；签名动作要求原文无歧义。恢复原字节给幂等摘要和生成的转码器。
func checkSignedBody(r *http.Request, rpc, name string) error {
	action := newSignedAction(rpc)
	if action == nil {
		return nil
	}
	invalid := errorx.InvalidArgument(errorx.ReasonInvalidArgument, "签名请求的路径或正文不符合接口约定")
	if r.URL.RawQuery != "" || name == "" {
		return invalid
	}
	body, err := io.ReadAll(r.Body) // 已经过 AK/SK 限长和原文验签
	if err != nil {
		return invalid
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	if len(body) > 0 && protojson.Unmarshal(body, action) != nil {
		return invalid
	}
	if n := action.GetName(); n != "" && n != name {
		return invalid
	}
	if trigger, ok := action.(*rulev1.TriggerRuleWebhookRequest); ok && !validWebhook(trigger) {
		return invalid
	}
	return nil
}

// 只检查协议形状。业务字段、当前版本入口和授权白名单由 rule 在接受之前核对。
func validWebhook(req *rulev1.TriggerRuleWebhookRequest) bool {
	input := req.GetInputJson()
	if input == "" || len(input) > 64<<10 || !uuidV4(req.GetSourceEventId()) ||
		req.GetRequestId() != "" && !uuidV4(req.GetRequestId()) {
		return false
	}
	// jsontext 默认拒绝重复键和非法 UTF-8；只允许一个完整对象，含最外层最多 16 层。
	d := jsontext.NewDecoder(strings.NewReader(input))
	if d.PeekKind() != '{' {
		return false
	}
	for {
		if _, err := d.ReadToken(); err != nil || d.StackDepth() > 16 {
			return false
		}
		if d.StackDepth() == 0 {
			_, err := d.ReadToken()
			return errors.Is(err, io.EOF)
		}
	}
}

func uuidV4(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id.Version() == 4 && id.Variant() == uuid.RFC4122 && id.String() == s
}
