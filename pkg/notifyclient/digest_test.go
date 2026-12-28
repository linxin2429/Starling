package notifyclient

import (
	"encoding/hex"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
)

// notifyVector 使用 notify 设计 §10.2 的跨语言互操作输入。
func notifyVector() *eventv1.NotificationRequested {
	const prefix = "019f0000-0000-7000-8000-00000000000"
	return &eventv1.NotificationRequested{
		Mid: prefix + "7", TenantId: prefix + "1", NotificationId: prefix + "2", ActionId: prefix + "3",
		RouteId: prefix + "4", RootMid: prefix + "5", CausationMid: prefix + "6",
		Source: eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM, BusinessKey: "storm-42",
		RouteRevision: 1, Hop: 1, OccurredAt: &timestamppb.Timestamp{Seconds: 1798329600},
		ExpiresAt: &timestamppb.Timestamp{Seconds: 1798333200},
		Variables: []*eventv1.NotificationVariable{
			{Key: "count", Value: &eventv1.NotificationVariable_IntegerValue{IntegerValue: 3}},
			{Key: "severity", Value: &eventv1.NotificationVariable_IntegerValue{IntegerValue: 2}},
		},
	}
}

func TestDigestGolden(t *testing.T) {
	for _, test := range []struct {
		name string
		vars []*eventv1.NotificationVariable
		size int
		want string
	}{
		{"设计互操作样例", notifyVector().GetVariables(), 310, "08c08270a42498edc99f1fca9807fd2e631aab1be38a25f582f816658982212f"},
		{"全类型、Unicode、补码与纳秒", []*eventv1.NotificationVariable{
			{Key: "alarm", Value: &eventv1.NotificationVariable_EnumValue{EnumValue: "RAISED"}},
			{Key: "count", Value: &eventv1.NotificationVariable_IntegerValue{IntegerValue: -128}},
			{Key: "event", Value: &eventv1.NotificationVariable_IdValue{IdValue: "开警-1"}},
			{Key: "time", Value: &eventv1.NotificationVariable_TimeValue{TimeValue: &timestamppb.Timestamp{Seconds: -1, Nanos: 123456789}}},
		}, 378, "0ccff489c4a3c5b3fd7b426a10d0f7ce11e60f12ec404aba7f6658fc0b505d5e"},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := notifyVector()
			req.Variables = test.vars
			b, err := encode(req)
			require.NoError(t, err)
			require.Len(t, b, test.size)
			sum, err := Digest(req)
			require.NoError(t, err)
			require.Equal(t, test.want, hex.EncodeToString(sum[:]))
			req.Mid = "019f0000-0000-7000-8000-000000000009"
			retry, err := Digest(req)
			require.NoError(t, err)
			require.Equal(t, sum, retry)
			req.ExpiresAt.Nanos++
			changed, err := Digest(req)
			require.NoError(t, err)
			require.NotEqual(t, sum, changed)
		})
	}
}

func TestDigestRejectsInvalidIntent(t *testing.T) {
	unknownField := func(v proto.Message) { v.ProtoReflect().SetUnknown([]byte{0xf8, 0x01, 1}) }
	tests := map[string]func(*eventv1.NotificationRequested){
		"未知字段":  func(r *eventv1.NotificationRequested) { unknownField(r) },
		"时间含未知": func(r *eventv1.NotificationRequested) { unknownField(r.OccurredAt) },
		"变量含未知": func(r *eventv1.NotificationRequested) { unknownField(r.Variables[0]) },
		"变量时间含未知": func(r *eventv1.NotificationRequested) {
			ts := &timestamppb.Timestamp{Seconds: 1}
			unknownField(ts)
			r.Variables[0].Value = &eventv1.NotificationVariable_TimeValue{TimeValue: ts}
		},
		"未知来源":    func(r *eventv1.NotificationRequested) { r.Source = 8 },
		"未指定来源":   func(r *eventv1.NotificationRequested) { r.Source = 0 },
		"无传输身份":   func(r *eventv1.NotificationRequested) { r.Mid = "" },
		"无动作身份":   func(r *eventv1.NotificationRequested) { r.ActionId = "00000000-0000-0000-0000-000000000000" },
		"大写身份":    func(r *eventv1.NotificationRequested) { r.RouteId = strings.ToUpper(r.RouteId) },
		"不确定修订":   func(r *eventv1.NotificationRequested) { r.RouteRevision = 0 },
		"超跳数":     func(r *eventv1.NotificationRequested) { r.Hop = 9 },
		"无时间":     func(r *eventv1.NotificationRequested) { r.ExpiresAt = nil },
		"期限太短":    func(r *eventv1.NotificationRequested) { r.ExpiresAt.Seconds = r.OccurredAt.Seconds + 59 },
		"期限太长":    func(r *eventv1.NotificationRequested) { r.ExpiresAt.Seconds = r.OccurredAt.Seconds + 86401 },
		"业务键越界":   func(r *eventv1.NotificationRequested) { r.BusinessKey = strings.Repeat("a", 129) },
		"非法 UTF8": func(r *eventv1.NotificationRequested) { r.BusinessKey = "\xff" },
		"变量为空":    func(r *eventv1.NotificationRequested) { r.Variables[0] = nil },
		"类型为空":    func(r *eventv1.NotificationRequested) { r.Variables[0].Value = nil },
		"变量名称重复":  func(r *eventv1.NotificationRequested) { r.Variables[1].Key = "count" },
		"变量未排序":   func(r *eventv1.NotificationRequested) { r.Variables[0].Key = "z" },
		"变量名称非法":  func(r *eventv1.NotificationRequested) { r.Variables[0].Key = "a.b" },
		"变量超限": func(r *eventv1.NotificationRequested) {
			r.Variables[0].Value = &eventv1.NotificationVariable_IdValue{IdValue: strings.Repeat("a", 256)}
		},
		"变量字符非法": func(r *eventv1.NotificationRequested) {
			r.Variables[0].Value = &eventv1.NotificationVariable_EnumValue{EnumValue: "\xff"}
		},
		"总请求超限": func(r *eventv1.NotificationRequested) {
			r.Variables[0].Value = &eventv1.NotificationVariable_IdValue{IdValue: strings.Repeat("1", 8192)}
		},
	}
	for name, alter := range tests {
		t.Run(name, func(t *testing.T) {
			req := notifyVector()
			alter(req)
			got, err := Digest(req)
			require.Error(t, err)
			require.Zero(t, got)
		})
	}
	_, err := Digest(nil)
	require.Error(t, err)
}

func FuzzDigest(f *testing.F) {
	msg, err := proto.Marshal(notifyVector())
	require.NoError(f, err)
	f.Add(msg)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) > 8192 {
			return
		}
		var req eventv1.NotificationRequested
		if err := proto.Unmarshal(b, &req); err != nil {
			return
		}
		first, err := Digest(&req)
		if err != nil {
			return
		}
		second, err := Digest(proto.CloneOf(&req))
		require.NoError(t, err)
		require.Equal(t, first, second)
	})
}
