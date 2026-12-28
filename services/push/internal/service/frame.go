package service

import (
	"encoding/json/jsontext"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"uuid"

	"buf.build/go/protovalidate"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

var requestID = regexp.MustCompile("^[A-Za-z0-9_-]{1,64}$")

func decodeClientFrame(raw []byte, limit int) (*pushv1.ClientFrame, int, error) {
	if len(raw) > limit {
		return nil, 1009, errorx.InvalidField("frame", "超过帧大小上限")
	}
	if !jsontext.Value(raw).IsValid() {
		return nil, 1007, errorx.InvalidField("frame", "不是有效的 UTF-8 JSON")
	}
	frame := &pushv1.ClientFrame{}
	if err := decode(raw, frame); err != nil {
		if !requestID.MatchString(frame.GetId()) {
			frame.Id = ""
		}
		if errorx.ReasonOf(err) == errorx.ReasonInternal {
			return frame, 1011, err
		}
		return frame, 0, err
	}
	return frame, 0, nil
}

func decodeStreamRequest(raw []byte, limit int) ([]biz.Subscription, error) {
	if len(raw) > limit {
		return nil, tooLarge(limit)
	}
	req := &pushv1.StreamRequest{}
	if err := decode(raw, req); err != nil {
		return nil, err
	}
	out := make([]biz.Subscription, 0, len(req.GetSubscriptions()))
	for _, s := range req.GetSubscriptions() {
		sub, err := subscription(s)
		if err != nil {
			return nil, err
		}
		out = append(out, sub)
	}
	return out, nil
}

func tooLarge(limit int) error {
	return errorx.InvalidArgument(errorx.ReasonRequestBodyTooLarge, "请求体超过大小上限").
		WithMetadata(httpx.MetadataLimitBytes, strconv.Itoa(limit))
}

// 解析错误不透传原始文本。protovalidate 的违例只记录字段路径和规则消息，最多 32 项。
func decode(raw []byte, dst proto.Message) error {
	opt := protojson.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: 32}
	if err := opt.Unmarshal(raw, dst); err != nil {
		return errorx.InvalidField("_", "无效的请求格式")
	}
	err := protovalidate.Validate(dst)
	if err == nil {
		return nil
	}
	violation, ok := errors.AsType[*protovalidate.ValidationError](err)
	if !ok {
		return biz.ErrInternal.WithCause(err)
	}
	var values []string
	for _, v := range violation.Violations {
		f := protovalidate.FieldPathString(v.Proto.GetField())
		if f == "" {
			f = "_"
		}
		values = append(values, grpcx.FieldViolationPrefix+f, v.Proto.GetMessage())
		if len(values) == 64 {
			break
		}
	}
	return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "请求参数校验失败").WithMetadata(values...)
}

func subscription(s *pushv1.Subscription) (biz.Subscription, error) {
	out := biz.Subscription{ID: s.GetSubscriptionId(), Devices: make([]uuid.UUID, 0, len(s.GetDevices()))}
	for _, kind := range s.GetTypes() {
		switch kind {
		case pushv1.UpdateType_UPDATE_TYPE_PROPERTY:
			out.Types |= biz.Property
		case pushv1.UpdateType_UPDATE_TYPE_STATUS:
			out.Types |= biz.Status
		case pushv1.UpdateType_UPDATE_TYPE_COMMAND:
			out.Types |= biz.Command
		case pushv1.UpdateType_UPDATE_TYPE_TASK:
			out.Types |= biz.Task
		case pushv1.UpdateType_UPDATE_TYPE_ALARM:
			out.Types |= biz.Alarm
		case pushv1.UpdateType_UPDATE_TYPE_PLATFORM_ALARM:
			out.Types |= biz.PlatformAlarm
		case pushv1.UpdateType_UPDATE_TYPE_INBOX:
			out.Types |= biz.Inbox
		case pushv1.UpdateType_UPDATE_TYPE_UNSPECIFIED:
		}
	}
	for _, device := range s.GetDevices() {
		raw, ok := strings.CutPrefix(device, "devices/")
		id, err := uuid.Parse(raw)
		if !ok || err != nil {
			return biz.Subscription{}, errorx.InvalidField("devices", "设备资源名非法")
		}
		out.Devices = append(out.Devices, id)
	}
	return out, nil
}

func typesFor(kinds biz.Kind) []pushv1.UpdateType {
	var out []pushv1.UpdateType
	for _, pair := range [...]struct {
		k   biz.Kind
		typ pushv1.UpdateType
	}{
		{biz.Property, pushv1.UpdateType_UPDATE_TYPE_PROPERTY},
		{biz.Status, pushv1.UpdateType_UPDATE_TYPE_STATUS},
		{biz.Command, pushv1.UpdateType_UPDATE_TYPE_COMMAND},
		{biz.Task, pushv1.UpdateType_UPDATE_TYPE_TASK},
		{biz.Alarm, pushv1.UpdateType_UPDATE_TYPE_ALARM},
		{biz.PlatformAlarm, pushv1.UpdateType_UPDATE_TYPE_PLATFORM_ALARM},
		{biz.Inbox, pushv1.UpdateType_UPDATE_TYPE_INBOX},
	} {
		if kinds&pair.k != 0 {
			out = append(out, pair.typ)
		}
	}
	return out
}

func sessionStatus(connection string, s *biz.SessionStatus) *pushv1.SessionStatus {
	out := &pushv1.SessionStatus{ConnectionId: connection, ExpireTime: timestamppb.New(s.Expire)}
	switch s.State {
	case "active":
		out.State = pushv1.SessionStatus_STATE_ACTIVE
	case "suspended":
		out.State = pushv1.SessionStatus_STATE_SUSPENDED
	case "reauthentication_required":
		out.State = pushv1.SessionStatus_STATE_REAUTHENTICATION_REQUIRED
		out.ReauthenticationDeadlineTime = timestamppb.New(s.Deadline)
	}
	return out
}

func subscriptionStatus(s *biz.SubscriptionStatus) *pushv1.SubscriptionStatus {
	out := &pushv1.SubscriptionStatus{
		SubscriptionId: s.ID, ActiveTypes: typesFor(s.Active),
		DeniedTypes: typesFor(s.Denied),
	}
	for _, id := range s.Unavailable {
		out.UnavailableDevices = append(out.UnavailableDevices, "devices/"+id.String())
	}
	return out
}

func dataLoss(l *biz.DataLoss) *pushv1.DataLoss {
	out := &pushv1.DataLoss{Types: typesFor(l.Types), StartTime: timestamppb.New(l.Start)}
	if l.Cause == "queue_overflow" {
		out.Cause = pushv1.DataLoss_CAUSE_QUEUE_OVERFLOW
	} else {
		out.Cause = pushv1.DataLoss_CAUSE_UPSTREAM_INTERRUPTED
	}
	return out
}

func (c codec) encode(v biz.Control) (biz.Frame, error) {
	f := &pushv1.ServerFrame{ClientFrameId: v.RequestID}
	var event string
	switch {
	case v.Err != nil:
		event = "error"
		f.Frame = &pushv1.ServerFrame_Error{Error: c.streamError(v)}
	case v.Session != nil:
		event = "session"
		f.Frame = &pushv1.ServerFrame_Session{Session: sessionStatus(v.ConnectionID, v.Session)}
	case v.Subscription != nil:
		event = "subscription"
		f.Frame = &pushv1.ServerFrame_Subscription{Subscription: subscriptionStatus(v.Subscription)}
	case v.Loss != nil:
		event = "dataLoss"
		f.Frame = &pushv1.ServerFrame_DataLoss{DataLoss: dataLoss(v.Loss)}
	default:
		event = "heartbeat"
		f.Frame = &pushv1.ServerFrame_Heartbeat{Heartbeat: &pushv1.Heartbeat{}}
	}
	raw, err := protojson.Marshal(f)
	if err != nil {
		return biz.Frame{}, err
	}
	return biz.Frame{Event: event, Data: raw}, nil
}
