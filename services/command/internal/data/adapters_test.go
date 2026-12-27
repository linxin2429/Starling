package data

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func TestDeliveryAdapter(t *testing.T) {
	for _, tc := range []struct {
		result eventv1.DeliveryResult
		detail string
		want   biz.Result
	}{
		{eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, "qos0_or_downgraded", biz.Written},
		{eventv1.DeliveryResult_DELIVERY_RESULT_NOT_SUBSCRIBED, "", biz.NotSubscribed},
		{eventv1.DeliveryResult_DELIVERY_RESULT_RATE_LIMITED, "", biz.RateLimitedAck},
		{eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION, "", biz.NoSession},
		{eventv1.DeliveryResult_DELIVERY_RESULT_EXPIRED, "", biz.ExpiredAck},
		{eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, "send_quota_exhausted", biz.Transient},
		{eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, "publish_failed", biz.Transient},
		{eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, "node_draining", biz.Draining},
		{eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, "topic_not_allowed", biz.Rejected},
		{eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, "request_invalid", biz.Rejected},
		{0, "", biz.Unknown},
	} {
		t.Run(tc.result.String()+"/"+tc.detail, func(t *testing.T) {
			got := acknowledge(&eventv1.DeliveryAck{Result: tc.result, Detail: tc.detail})
			require.Equal(t, biz.Outcome{Result: tc.want, Detail: tc.detail}, got)
		})
	}
}

func TestScriptAdapter(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code int32
		want biz.Outcome
	}{
		{"invalid", scriptclient.ErrInvalidArgument, 0, biz.Outcome{Result: biz.ScriptRejected, ScriptCode: 6801, Attempted: true}},
		{"source mismatch", fmt.Errorf("source_mismatch: %w", scriptclient.ErrScriptCorrupted), 0, biz.Outcome{Result: biz.ScriptRejected, ScriptCode: 6801, Attempted: true}},
		{"execution budget", scriptclient.ErrNotSent, 0, biz.Outcome{Result: biz.ScriptUnavailable}},
		{"tenant busy", scriptclient.ErrTenantOverloaded, 0, biz.Outcome{Result: biz.ScriptUnavailable}},
		{"internal", scriptclient.ErrPoolUnavailable, 0, biz.Outcome{Result: biz.ScriptUnavailable, Attempted: true}},
		{"missing response", nil, 0, biz.Outcome{Result: biz.ScriptUnavailable, Attempted: true}},
		{"6800", nil, 6800, biz.Outcome{Result: biz.ScriptError, ScriptCode: 6800, Attempted: true}},
		{"6801", nil, 6801, biz.Outcome{Result: biz.ScriptError, ScriptCode: 6801, Attempted: true}},
		{"6802", nil, 6802, biz.Outcome{Result: biz.ScriptError, ScriptCode: 6802, Attempted: true}},
		{"encoded", nil, 200, biz.Outcome{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := []byte{0xff, 0x20}
			var response []scriptclient.Output
			if tc.code != 0 {
				response = []scriptclient.Output{{DeviceCode: tc.code, Data: payload}}
			}
			got, out := encoded(response, tc.err)
			require.Equal(t, tc.want, out)
			if tc.code == 200 {
				require.Equal(t, payload, got)
			} else {
				require.Empty(t, got)
			}
		})
	}
}

func TestTimerAdapter(t *testing.T) {
	for _, field := range []string{"timers[3].fire_time", "timers[3].key"} {
		err := schedulerError(errorx.InvalidField(field, "无效"))
		var bad *biz.InvalidTimer
		require.ErrorAs(t, err, &bad)
		require.Equal(t, 3, bad.Index)
	}
	for _, field := range []string{"timers", "timers[", "timers[-1].key", "timers[wrong].fire_time"} {
		require.ErrorIs(t, schedulerError(errorx.InvalidField(field, "无效")), biz.ErrUnavailable)
	}
	require.ErrorIs(t, schedulerError(context.DeadlineExceeded), biz.ErrUnavailable)
}
