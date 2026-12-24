package northbound

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/dispatch"
)

// decodeStatus 只提取与判定有关的安全字段，不保留北向错误详情和可能含有凭据的原文。
func decodeStatus(code int, data []byte) statusError {
	out := statusError{code: code}
	var envelope struct {
		Reason  string `json:"reason"`
		Details []struct {
			Domain   string            `json:"domain"`
			Metadata map[string]string `json:"metadata"`
		} `json:"details"`
	}
	if json.Unmarshal(data, &envelope) != nil {
		return out
	}
	out.timeout = envelope.Reason == "TIMEOUT"
	for _, detail := range envelope.Details {
		if detail.Domain == "apigw.iot" {
			out.timeout = false
		}
		if id, err := resource(detail.Metadata["command"], "commands"); err == nil {
			out.mid = id
		}
	}
	return out
}

// Send 发出单次北向命令。明确拒绝和可能已经建立指令的未知结果分别计数。
func (c *Client) Send(ctx context.Context, r dispatch.Request) (string, string) {
	path := "devices/" + r.DeviceID
	var in proto.Message
	switch r.Kind {
	case "property_set":
		path += ":setProperties"
		in = &commandv1.SetDevicePropertiesRequest{Properties: field("v1", r.Number%500), Ttl: durationpb.New(r.TTL)}
	case "service_async", "service_sync":
		path += ":invokeService"
		invoke := &commandv1.InvokeDeviceServiceRequest{Params: field("n", r.Number)}
		if r.Kind == "service_async" {
			invoke.ServiceId = "slow"
			invoke.Ttl = durationpb.New(r.TTL)
		} else {
			invoke.ServiceId = "echo"
			invoke.Timeout = durationpb.New(r.SyncTimeout)
		}
		in = invoke
	default:
		return "", "failed"
	}
	var out commandv1.Command
	if err := c.call(ctx, r.TenantID, http.MethodPost, path, in, &out); err != nil {
		return result(err, r.Kind)
	}
	id, err := resource(out.GetName(), "commands")
	if err != nil || out.GetDevice() != "devices/"+r.DeviceID {
		return "", "unknown"
	}
	switch out.GetState() {
	case commandv1.Command_STATE_TIMEOUT:
		return id, "timeout"
	case commandv1.Command_STATE_FAILED, commandv1.Command_STATE_CANCELED, commandv1.Command_STATE_EXPIRED:
		return id, "failed"
	default:
		return id, "ok"
	}
}

func field(k string, n int64) *structpb.Struct {
	return &structpb.Struct{Fields: map[string]*structpb.Value{k: structpb.NewNumberValue(float64(n))}}
}

func result(err error, kind string) (string, string) {
	s, ok := errors.AsType[statusError](err)
	switch {
	case !ok:
		return "", "unknown"
	case s.code == http.StatusTooManyRequests:
		return s.mid, "rate_limited"
	case s.timeout && kind == "service_sync":
		return s.mid, "timeout"
	case s.code >= 500:
		return s.mid, "unknown"
	default:
		return s.mid, "failed"
	}
}
