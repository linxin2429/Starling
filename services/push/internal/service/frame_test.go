package service

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

const (
	knownDevice = "devices/0190f3c2-7a4b-7c3d-8e5f-0123456789ab"
	withUnknown = "{\"subscriptionId\":\"detail\",\"devices\":[\"" + knownDevice + "\"]," +
		"\"types\":[\"UPDATE_TYPE_PROPERTY\",\"UPDATE_TYPE_FUTURE\",\"UPDATE_TYPE_STATUS\"],\"future\":1}"
	onlyUnknown = "{\"subscriptionId\":\"new\",\"types\":[\"UPDATE_TYPE_FUTURE\"]}"
	clientStart = "{\"id\":\"1\",\"subscribe\":"
	streamStart = "{\"subscriptions\":["
	maxRequest  = 65536
)

func TestFrameCompatibility(t *testing.T) {
	subs, err := decodeStreamRequest([]byte(streamStart+withUnknown+"]}"), maxRequest)
	require.NoError(t, err)
	require.Equal(t, biz.Property|biz.Status, subs[0].Types)
	require.Equal(t, []uuid.UUID{uuid.MustParse(knownDevice[8:])}, subs[0].Devices)
	for _, raw := range []string{onlyUnknown, "{\"subscriptionId\":\"v\",\"types\":[999]}", "{}"} {
		_, code, err := decodeClientFrame([]byte(clientStart+raw+"}"), maxRequest)
		require.Zero(t, code)
		require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	}
	_, err = decodeStreamRequest([]byte(streamStart+withUnknown+","+withUnknown+"]}"), maxRequest)
	require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	_, err = decodeStreamRequest(make([]byte, maxRequest+1), maxRequest)
	require.Equal(t, errorx.ReasonRequestBodyTooLarge, errorx.ReasonOf(err))
}

func TestControlFrame(t *testing.T) {
	r := httptest.NewRequestWithContext(t.Context(), "GET", WebSocketPath, http.NoBody)
	r.Header.Set("Accept-Language", "en")
	c := codecFor(r, ErrorWriter().Catalog)
	at := time.Date(2026, time.December, 22, 8, 15, 0, 0, time.UTC)
	const id = "0193f1c2-7b5e-7c3a-9f10-2b6d8e4a1c55"
	out, err := c.encode(biz.Control{ConnectionID: id, RequestID: "1", Session: &biz.SessionStatus{State: "active", Expire: at}})
	require.NoError(t, err)
	require.JSONEq(t, `{"clientFrameId":"1","session":{"state":"STATE_ACTIVE","connectionId":"0193f1c2-7b5e-7c3a-9f10-2b6d8e4a1c55","expireTime":"2026-12-22T08:15:00Z"}}`, string(out.Data))
	out, err = c.encode(biz.Control{ConnectionID: id, RequestID: "2", Subscription: &biz.SubscriptionStatus{
		ID: "detail", Active: biz.Property | biz.Status,
	}})
	require.NoError(t, err)
	require.JSONEq(t, `{"clientFrameId":"2","subscription":{"subscriptionId":"detail","activeTypes":["UPDATE_TYPE_PROPERTY","UPDATE_TYPE_STATUS"]}}`, string(out.Data))
	for _, state := range []string{"suspended", "reauthentication_required"} {
		out, err = c.encode(biz.Control{ConnectionID: id, Session: &biz.SessionStatus{State: state, Expire: at, Deadline: at}})
		require.NoError(t, err)
		require.Contains(t, string(out.Data), "STATE_")
	}
	for _, cause := range []string{"queue_overflow", "upstream_interrupted"} {
		out, err = c.encode(biz.Control{Loss: &biz.DataLoss{Start: at, Types: biz.Task | biz.Command, Cause: cause}})
		require.NoError(t, err)
		require.Equal(t, "dataLoss", out.Event)
	}
	out, err = c.encode(biz.Control{ConnectionID: id, Closing: true, Err: biz.ErrRevoked})
	require.NoError(t, err)
	require.Contains(t, string(out.Data), "Session has been revoked")
	out, err = c.encode(biz.Control{Err: errorx.Internal(errorx.ReasonInternal, "不应透传的诊断信息")})
	require.NoError(t, err)
	require.NotContains(t, string(out.Data), "不应透传")
}

func FuzzClientFrame(f *testing.F) {
	for _, raw := range []string{
		clientStart + withUnknown + "}", clientStart + onlyUnknown + "}", "{", "null", "[]", "\xff",
		`{"id":"1","authenticate":{"accessToken":"value"},"unknown":2}`,
		`{"id":"1","unsubscribe":{"subscriptionId":"watch"}}`,
	} {
		f.Add([]byte(raw))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		frame, code, err := decodeClientFrame(raw, maxRequest)
		if len(raw) > maxRequest {
			require.Equal(t, 1009, code)
			require.Error(t, err)
		}
		if err != nil {
			return
		}
		encoded, err := protojson.Marshal(frame)
		require.NoError(t, err)
		other, _, err := decodeClientFrame(encoded, max(len(encoded), maxRequest))
		require.NoError(t, err)
		require.True(t, proto.Equal(frame, other))
		if sub := other.GetSubscribe(); sub != nil {
			_, err = subscription(sub)
			require.NoError(t, err)
		}
	})
}

func FuzzStreamRequest(f *testing.F) {
	for _, raw := range []string{streamStart + withUnknown + "]}", streamStart + onlyUnknown + "]}", "null", "{}", "\xff"} {
		f.Add([]byte(raw))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		subs, err := decodeStreamRequest(raw, maxRequest)
		if len(raw) > maxRequest {
			require.Error(t, err)
		}
		if err != nil {
			return
		}
		req := &pushv1.StreamRequest{}
		require.NoError(t, decode(raw, req))
		encoded, err := protojson.Marshal(req)
		require.NoError(t, err)
		other, err := decodeStreamRequest(encoded, max(len(encoded), maxRequest))
		require.NoError(t, err)
		require.Equal(t, subs, other)
	})
}
