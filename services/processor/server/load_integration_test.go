//go:build integration

package server

import (
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/protocol/alink"
)

// TestLargeScriptOverload 将总容量缩至 1 MiB。64 KiB 报文配合每条 45 ms 的解码时延，
// 一半的转存配额很快会用尽。另一租户仍可正常处理，同期池故障也有保留的转存空间。
func TestLargeScriptOverload(t *testing.T) {
	const capacity = 1 << 20
	f := startFlow(t, func(f *flow) bool {
		f.config.Script.Pools["p1"] = f.config.Script.Pools["p0"]
		f.config.Script.Dedicated = map[uuid.UUID]string{f.otherTenant: "p1"}
		stream := mq.ScriptRetryStream(mq.StreamOptions{MaxBytes: capacity})
		_, err := f.conn.JetStream().UpdateStream(t.Context(), stream)
		require.NoError(t, err)
		return true
	})
	ids := make([]string, 96)
	for i := range ids {
		e := f.newMessage("model/up_raw", "")
		e.Payload = make([]byte, 64<<10)
		binary.LittleEndian.PutUint64(e.Payload, uint64(i))
		ids[i] = e.Mid
		f.send(t, e, false)
	}
	require.Eventually(t, func() bool {
		return f.metric("iot_processor_script_overload_rejected_total", "p0") > 0
	}, 5*time.Second, 25*time.Millisecond)
	used, err := f.conn.StreamUsage(t.Context(), mq.StreamScriptRetry)
	require.NoError(t, err)
	require.EqualValues(t, capacity, used.MaxBytes)
	require.LessOrEqual(t, used.Bytes, uint64(capacity/2))
	f.circuit(t, "script_retry", false)
	f.checkOtherTenant(t)
	var failed int
	for _, id := range ids {
		trace := f.rejected(t, id)
		if trace == nil {
			continue
		}
		require.EqualValues(t, 6801, trace.Code)
		require.Equal(t, "script_tenant_busy", trace.Reason)
		failed++
	}
	require.Positive(t, failed)
	require.Equal(t, float64(failed), f.metric("iot_processor_script_overload_rejected_total", "p0"))
	f.checkOverloadReplies(t, len(ids), failed)
	// 补处理可能已在 StreamUsage 取样前排空。再从订阅端累加这轮突发上报实际转存的正文。
	transferred := f.transferred("p0")
	require.Positive(t, transferred)
	require.LessOrEqual(t, transferred, capacity/2)
	f.circuit(t, "script_retry", false)
	f.verifyEmptyDLQ(t)
	t.Logf("SCRIPT_RETRY 采样 %d / %d 字节，累计转存正文 %d 字节，%d 条按租户配额降级",
		used.Bytes, used.MaxBytes, transferred, failed)
}

// rejected 等待透传报文处理完毕。成功的产出属性事件，返回 nil；没有产出事件的必有追踪，返回该追踪。
func (f *flow) rejected(t *testing.T, mid string) *eventv1.MessageTrace {
	t.Helper()
	part := mq.Partition(f.device, 2)
	subject := mq.EventSubject(part, mq.EventTypeProp, f.tenant, f.product)
	var tr *eventv1.MessageTrace
	require.Eventually(t, func() bool {
		if f.find(subject, mid, 1) != nil {
			return true
		}
		if m := f.find(mq.TraceSubject(part), mid, 1); m != nil {
			tr = traced(m, mid)
		}
		return tr != nil
	}, 15*time.Second, 25*time.Millisecond, "%s 既没有事件也没有追踪", mid)
	return tr
}

func (f *flow) transferred(pool string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	subject := mq.ScriptRetrySubject(pool, false)
	total := 0
	for _, m := range f.messages {
		if m.Subject == subject {
			total += len(m.Data)
		}
	}
	return total
}

func (f *flow) checkOverloadReplies(t *testing.T, total, failed int) {
	t.Helper()
	f.wait(t, mq.DownSubject("connector-1"), "", total+2)
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, msg := range f.messages {
		if msg.Subject != mq.DownSubject("connector-1") {
			continue
		}
		var reply eventv1.DownlinkMessage
		require.NoError(t, msg.Unmarshal(&reply))
		if reply.TenantId != f.tenant.String() || string(reply.Payload) == "binary-ack" {
			continue
		}
		response, err := alink.ParseReply(reply.Payload)
		require.NoError(t, err)
		if response.Code == alink.CodeOK {
			continue // 旁路期间已完成解码的报文仍以 JSON 回复首次判定。
		}
		require.Equal(t, alink.CodeScriptFailed, response.Code)
		n++
	}
	require.Equal(t, failed, n)
}

func (f *flow) checkOtherTenant(t *testing.T) {
	t.Helper()
	other := idgen.New()
	part := mq.Partition(other, 2)
	send := func(path, body string) string {
		e := f.newMessage(path, body)
		e.TenantId, e.ProductId, e.DeviceId = f.otherTenant.String(), f.otherProduct.String(), other.String()
		e.ProductKey = "OtherProduct"
		e.Topic = strings.Replace(e.Topic, "Product1", e.ProductKey, 1)
		f.sendAs(t, e, mq.UplinkSubject(part), f.otherTenant)
		return e.Mid
	}
	subject := mq.EventSubject(part, mq.EventTypeProp, f.otherTenant, f.otherProduct)
	plain := send("property/post", postBody)
	require.Eventually(t, func() bool {
		return f.find(subject, plain, 1) != nil
	}, 2*time.Second, 25*time.Millisecond)
	f.otherDown.Store(true)
	raw := send("model/up_raw", "pool-unavailable")
	f.wait(t, mq.ScriptRetrySubject("p1", false), raw, 1)
	f.otherDown.Store(false)
	f.wait(t, subject, raw, 1)
}
