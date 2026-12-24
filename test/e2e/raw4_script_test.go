//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/apps/simulator/assets"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// 经管理 API 调用 product 的脚本试运行，只有 script-runner 执行这份源码。
func TestRaw4ScriptVectors(t *testing.T) {
	_, owner := newGateway(t).tenantAdmin(t)
	p := owner.createProduct(t, &productv1.Product{DisplayName: "透传编解码向量", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, DataFormat: productv1.DataFormat_DATA_FORMAT_RAW})
	path := "/api/v1/" + p.GetName() + "/scriptDraft"
	var draft productv1.ScriptDraft
	owner.compute(t, http.MethodPatch, path+"?updateMask=source", &productv1.ScriptDraft{Source: assets.RawScript()}).decode(t, &draft)
	vectors := assets.Vectors()
	require.NotEmpty(t, vectors)
	for _, v := range vectors {
		t.Run(v.Name, func(t *testing.T) {
			req := &productv1.RunScriptDraftRequest{Data: v.Input, Etag: draft.GetEtag()}
			switch v.Function {
			case "rawDataToProtocol":
				req.ScriptFunction = productv1.ScriptFunction_SCRIPT_FUNCTION_RAW_TO_PROTOCOL
			case "protocolToRawData":
				req.ScriptFunction = productv1.ScriptFunction_SCRIPT_FUNCTION_PROTOCOL_TO_RAW
			default:
				t.Fatalf("向量入口 %s 未知", v.Function)
			}
			var reply productv1.RunScriptDraftResponse
			owner.compute(t, http.MethodPost, path+":run", req).decode(t, &reply)
			require.Equal(t, draft.GetSourceSha256(), reply.GetSourceSha256())
			if v.Invalid {
				require.Equal(t, productv1.RunScriptDraftResponse_OUTCOME_EXCEPTION, reply.GetOutcome())
			} else {
				require.Equal(t, productv1.RunScriptDraftResponse_OUTCOME_OK, reply.GetOutcome(), reply.GetErrorMessage())
				if v.Function == "rawDataToProtocol" {
					require.JSONEq(t, string(v.Output), string(reply.GetData()))
				} else {
					require.Equal(t, v.Output, reply.GetData())
				}
			}
		})
	}
}

func TestRaw4SDK(t *testing.T) {
	_, owner := newGateway(t).tenantAdmin(t)
	s := sdkProduct(t, owner, true)
	d, cfg := s.device(t, "sdk-raw")
	c, err := device.New(cfg)
	require.NoError(t, err)
	replies := make(chan []byte, 4)
	require.NoError(t, c.HandleRawReply(func(_ context.Context, payload []byte) { replies <- payload }))
	require.NoError(t, c.HandleRaw(raw4Echo, device.WithRawID(raw4ID)))
	sdkRun(t, c)
	s.state(t, d, devicev1.Device_STATE_ONLINE)
	var frame []byte
	for _, v := range assets.Vectors() {
		if v.Name == "property" {
			frame = bytes.Clone(v.Input)
			break
		}
	}
	id, ok := raw4ID(frame)
	require.True(t, ok)
	binary.BigEndian.PutUint64(frame[4+len(id):], uint64(time.Now().UnixMilli()))
	ctx, cancel := context.WithTimeout(t.Context(), sdkWait)
	defer cancel()
	receipt, err := c.PublishRaw(ctx, frame, device.WithPublicationID(id))
	require.NoError(t, err)
	require.True(t, receipt.Committed)
	payload := sdkNext(t, replies)
	actual, ok := raw4ID(payload)
	require.True(t, ok, "透传上行未收到二进制应答")
	require.Equal(t, id, actual)
	require.Len(t, payload, len(id)+14)
	require.Equal(t, byte(6), payload[1])
	require.EqualValues(t, 200, binary.BigEndian.Uint16(payload[len(payload)-2:]))
	s.latest(t, d, 12.5)
	command := s.invoke(t, d, "echo", map[string]any{"n": 23})
	s.success(t, command)
	require.Equal(t, commandv1.Command_MODE_SYNC, command.GetMode())
	require.Equal(t, float64(23), command.GetOutput().GetStructValue().GetFields()["n"].GetNumberValue())
}

func raw4ID(frame []byte) (string, bool) {
	if len(frame) < 4 || frame[0] != 1 || frame[3] == 0 || frame[3] > 64 || len(frame) < 12+int(frame[3]) {
		return "", false
	}
	return string(frame[4 : 4+int(frame[3])]), true
}

func raw4Echo(_ context.Context, frame []byte) ([]byte, error) {
	id, ok := raw4ID(frame)
	end := 12 + len(id)
	if !ok || frame[1] != 4 || len(frame) <= end+2 || frame[end] != 3 || frame[end+1] != 1 {
		return nil, errors.New("raw4 下行不是 echo 请求")
	}
	reply := bytes.Clone(frame[:end+2])
	reply[1], reply[2] = 5, 0
	reply = binary.BigEndian.AppendUint16(reply, 200)
	return append(reply, frame[end+2:]...), nil
}
