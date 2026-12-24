package service

import (
	"math"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func stamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func count(n int64) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	if n < 0 {
		return 0
	}
	return int32(n)
}

func value(raw string) (*structpb.Value, error) {
	if raw == "" {
		return nil, nil
	}
	v := new(structpb.Value)
	if err := protojson.Unmarshal([]byte(raw), v); err != nil {
		return nil, errorx.Internal(errorx.ReasonInternal, "记录内容损坏").WithCause(err)
	}
	return v, nil
}

func commandResult(c biz.Command, err error) (*commandv1.Command, error) {
	if err != nil {
		return nil, err
	}
	return asCommand(&c)
}

func asCommand(c *biz.Command) (*commandv1.Command, error) {
	params, err := value(c.ParamsJSON)
	if err != nil {
		return nil, err
	}
	output, err := value(c.OutputJSON)
	if err != nil {
		return nil, err
	}
	typ := commandv1.Command_Type_value["TYPE_"+strings.ToUpper(string(c.Type))]
	mode := commandv1.Command_Mode_value["MODE_"+strings.ToUpper(string(c.Mode))]
	state := commandv1.Command_State_value["STATE_"+strings.ToUpper(string(c.State))]
	return &commandv1.Command{
		Name: c.Name(), Device: "devices/" + c.DeviceID.String(), Product: "products/" + c.ProductID.String(),
		DeviceName: c.DeviceName, Type: commandv1.Command_Type(typ), Mode: commandv1.Command_Mode(mode),
		State: commandv1.Command_State(state), Method: c.Method, Topic: c.Topic, Qos: c.QoS,
		Params: params, Output: output,
		ReplyCode: c.ReplyCode, ReplyMessage: c.ReplyMessage, ErrorReason: c.ErrorReason,
		DeliveryUnconfirmed: !c.UnconfirmedAt.IsZero(), Attempts: count(c.Attempts), Creator: c.Creator,
		CreateTime: stamp(c.CreatedAt), SentTime: stamp(c.SentAt), DeliveredTime: stamp(c.DeliveredAt),
		FinishTime: stamp(c.FinishedAt), ExpireTime: stamp(c.ExpireTime()), Revision: c.Revision,
	}, nil
}

func broadcastResult(b biz.Broadcast, err error) (*commandv1.Broadcast, error) {
	if err != nil {
		return nil, err
	}
	return asBroadcast(&b)
}

func asBroadcast(b *biz.Broadcast) (*commandv1.Broadcast, error) {
	content, err := value(b.ContentJSON)
	if err != nil {
		return nil, err
	}
	return &commandv1.Broadcast{
		Name: b.Name(), ProductKey: b.ProductKey, Product: "products/" + b.ProductID.String(),
		Path: b.Path, Qos: b.QoS, Content: content, NodeCount: count(b.Nodes), RespondedNodeCount: count(b.Responded),
		RecipientCount: b.Recipients, Creator: b.Creator,
		CreateTime: stamp(b.CreatedAt), FinishTime: stamp(b.FinishedAt),
	}, nil
}
