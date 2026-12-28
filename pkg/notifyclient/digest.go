// Package notifyclient 提供通知来源与 notify 共同使用的业务意图核对逻辑。
package notifyclient

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"unicode/utf8"
	"uuid"

	"buf.build/go/protovalidate"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
)

// Digest 按 notify-request-v1 的固定顺序计算业务意图摘要，不包含传输 mid。
// 只接受完整请求、已按键排序的变量和已知语义。摘要一致仍须按请求来源复核授权。
func Digest(req *eventv1.NotificationRequested) ([sha256.Size]byte, error) {
	b, err := encode(req)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(b), nil
}

func encode(req *eventv1.NotificationRequested) ([]byte, error) {
	if req == nil || proto.Size(req) > 8<<10 || unknown(req) ||
		unknown(req.GetOccurredAt()) || unknown(req.GetExpiresAt()) || !utf8.ValidString(req.GetBusinessKey()) {
		return nil, errors.New("notifyclient: 通知请求缺失、超限或包含未知字段")
	}
	if err := protovalidate.Validate(req); err != nil {
		return nil, fmt.Errorf("notifyclient: 校验通知请求: %w", err)
	}
	if _, err := parseID(req.GetMid()); err != nil {
		return nil, err
	}
	vars, err := variables(req.GetVariables())
	if err != nil {
		return nil, err
	}
	var out fields
	out.text("notify-request-v1")
	out.id(req.GetTenantId())
	out.id(req.GetNotificationId())
	out.number(int64(req.GetSource()))
	out.id(req.GetActionId())
	out.text(req.GetBusinessKey())
	out.id(req.GetRouteId())
	out.number(req.GetRouteRevision())
	out.instant(req.GetOccurredAt())
	out.instant(req.GetExpiresAt())
	out.add(vars)
	out.id(req.GetRootMid())
	out.id(req.GetCausationMid())
	out.number(int64(req.GetHop()))
	return out.result()
}

func variables(vars []*eventv1.NotificationVariable) ([]byte, error) {
	var out fields
	// 整个列表是单个带长度字段。内部先写项数，项数本身没有长度前缀。
	out.integer(int64(len(vars)))
	var prev string
	for _, v := range vars {
		if v == nil || v.GetKey() <= prev || unknown(v) || proto.Size(v) > 256 {
			return nil, errors.New("notifyclient: 通知变量应按键严格升序、无未知字段且不超过 256 字节")
		}
		prev = v.GetKey()
		out.text(prev)
		switch x := v.GetValue().(type) {
		case *eventv1.NotificationVariable_EnumValue:
			out.number(1)
			out.text(x.EnumValue)
		case *eventv1.NotificationVariable_IntegerValue:
			out.number(2)
			out.number(x.IntegerValue)
		case *eventv1.NotificationVariable_IdValue:
			out.number(3)
			out.text(x.IdValue)
		case *eventv1.NotificationVariable_TimeValue:
			if !x.TimeValue.IsValid() || unknown(x.TimeValue) {
				return nil, errors.New("notifyclient: 无法编码通知变量时间")
			}
			out.number(4)
			out.instant(x.TimeValue)
		default:
			return nil, errors.New("notifyclient: 未知的通知变量类型")
		}
	}
	return out.result()
}

func unknown(msg proto.Message) bool {
	return len(msg.ProtoReflect().GetUnknown()) != 0
}

func parseID(raw string) (uuid.UUID, error) {
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil() || id.String() != raw {
		return uuid.UUID{}, errors.New("notifyclient: 通知引用应为非零标准小写 UUID")
	}
	return id, nil
}

// fields 为每个字段先写 4 字节大端长度。任何编码失败均使整个结果无效。
type fields struct {
	data []byte
	err  error
}

func (f *fields) result() ([]byte, error) {
	if f.err != nil {
		return nil, fmt.Errorf("notifyclient: 编码通知请求: %w", f.err)
	}
	return f.data, nil
}

func (f *fields) add(b []byte) {
	size := len(b)
	if size > math.MaxUint32 {
		f.err = errors.New("字段长度溢出")
		return
	}
	f.data = binary.BigEndian.AppendUint32(f.data, uint32(size))
	f.data = append(f.data, b...)
}

func (f *fields) text(s string) {
	if !utf8.ValidString(s) {
		f.err = errors.New("通知文本应为 UTF-8")
		return
	}
	f.add([]byte(s))
}

func (f *fields) id(s string) {
	id, err := parseID(s)
	if err != nil {
		f.err = err
		return
	}
	f.add(id[:])
}

func (f *fields) integer(n int64) {
	if f.err == nil {
		f.data, f.err = binary.Append(f.data, binary.BigEndian, n)
	}
}

func (f *fields) number(n int64) {
	f.data = binary.BigEndian.AppendUint32(f.data, 8)
	f.integer(n)
}

func (f *fields) instant(ts *timestamppb.Timestamp) {
	f.data = binary.BigEndian.AppendUint32(f.data, 16)
	f.integer(ts.GetSeconds())
	f.integer(int64(ts.GetNanos()))
}
