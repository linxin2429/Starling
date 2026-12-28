// Package rulecommand 为规则和指令服务提供相同的命令摘要及目标许可核对。
package rulecommand

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"slices"
	"time"
	"uuid"

	"buf.build/go/protovalidate"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
)

// encoder 固定按字段顺序写入。每个整数按 8 字节大端编码，变长字段和列表先写字节数或项数。
type encoder []byte

func (e *encoder) number(n int64) {
	*e = binary.BigEndian.AppendUint64(*e, uint64(n)) //nolint:gosec // 指定有符号整数的二进制补码，完整保留 64 位。
}

func (e *encoder) bytes(b []byte) {
	e.number(int64(len(b)))
	*e = append(*e, b...)
}

func (e *encoder) strings(fields ...string) {
	for _, f := range fields {
		e.bytes([]byte(f))
	}
}

func (e *encoder) params(msg *structpb.Struct) error {
	b, err := protojson.Marshal(msg)
	if err != nil {
		return fmt.Errorf("rulecommand: 参数不是合法 JSON 对象: %w", err)
	}
	value := jsontext.Value(b)
	if err := value.Canonicalize(); err != nil {
		return fmt.Errorf("rulecommand: 无法规范化参数: %w", err)
	}
	e.bytes(value)
	return nil
}

func (e *encoder) action(req *commandv1.IssueRuleCommandRequest) error {
	switch a := req.GetAction().(type) {
	case *commandv1.IssueRuleCommandRequest_Set:
		e.strings("set")
		e.number(int64(a.Set.GetTtl().AsDuration()))
		return e.params(a.Set.GetProperties())
	case *commandv1.IssueRuleCommandRequest_Invoke:
		if a.Invoke.GetTimeout() != nil && a.Invoke.GetTtl() != nil {
			return errors.New("rulecommand: timeout 和 ttl 不能并存")
		}
		e.strings("invoke", a.Invoke.GetServiceId())
		e.number(int64(a.Invoke.GetTimeout().AsDuration()))
		e.number(int64(a.Invoke.GetTtl().AsDuration()))
		return e.params(a.Invoke.GetParams())
	case *commandv1.IssueRuleCommandRequest_Message:
		e.strings("message", a.Message.GetPath())
		e.bytes(a.Message.GetPayload())
		qos := int64(1)
		if a.Message.Qos != nil {
			qos = int64(a.Message.GetQos())
		}
		e.number(qos)
		e.number(int64(a.Message.GetTtl().AsDuration()))
		return nil
	default:
		return errors.New("rulecommand: 未指明动作")
	}
}

func validID(raw string) bool {
	id, err := uuid.Parse(raw)
	return err == nil && id != uuid.Nil() && raw == id.String()
}

func validateIdentity(r *commandv1.IssueRuleCommandRequest) error {
	for _, raw := range []string{
		r.GetTenantId(), r.GetRuleId(), r.GetVersionId(), r.GetActionId(), r.GetRequestId(),
		r.GetDeviceId(), r.GetRootMid(), r.GetCausationMid(),
		r.GetGrant().GetAuthorizerId(), r.GetGrant().GetProductId(),
	} {
		if !validID(raw) {
			return errors.New("rulecommand: 需要标准小写的非零 UUID")
		}
	}
	request := uuid.MustParse(r.GetRequestId())
	if request[6]>>4 != 4 || request[8]>>6 != 2 {
		return errors.New("rulecommand: request_id 需要 UUIDv4")
	}
	if !slices.IsSorted(r.GetGrant().GetRequiredPermissions()) {
		return errors.New("rulecommand: 权限码必须按字典序排列")
	}
	if d := r.GetExpireTime().AsTime().Sub(r.GetIssueTime().AsTime()); d <= 0 || d > 24*time.Hour {
		return errors.New("rulecommand: 无效的动作期限")
	}
	return nil
}

// Digest 对首次确定的意图计算版本化 SHA-256 摘要。动态参数按 RFC 8785 编码，二进制报文保留原字节。
// 当前许可、指令 ID、尝试代次和传输头均不参与，不因投递或对账而改变。
func Digest(req *commandv1.IssueRuleCommandRequest) ([32]byte, error) {
	if req == nil {
		return [32]byte{}, errors.New("rulecommand: 请求为空")
	}
	if err := protovalidate.Validate(req); err != nil {
		return [32]byte{}, fmt.Errorf("rulecommand: 请求不符合指令契约: %w", err)
	}
	if err := validateIdentity(req); err != nil {
		return [32]byte{}, err
	}
	var e encoder
	e.strings("starling.rule.command.v1", req.GetTenantId(), req.GetRuleId(), req.GetVersionId(),
		req.GetActionId(), req.GetRequestId(), req.GetDeviceId())
	e.number(req.GetIssueTime().GetSeconds())
	e.number(int64(req.GetIssueTime().GetNanos()))
	e.number(req.GetExpireTime().GetSeconds())
	e.number(int64(req.GetExpireTime().GetNanos()))
	e.strings(req.GetRootMid(), req.GetCausationMid())
	e.number(int64(req.GetHop()))
	g := req.GetGrant()
	e.strings(g.GetAuthorizerId())
	e.number(g.GetTenantEpoch())
	e.number(g.GetPrincipalEpoch())
	e.number(g.GetGrantEpoch())
	e.number(int64(len(g.GetRequiredPermissions())))
	e.strings(g.GetRequiredPermissions()...)
	e.bytes(g.GetMembershipDigest())
	e.number(g.GetTargetPolicyRevision())
	e.bytes(g.GetTargetPolicyDigest())
	e.strings(g.GetProductId())
	e.number(g.GetModelVersion())
	e.number(g.GetScriptVersion())
	if err := e.action(req); err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(e), nil
}
