package mq

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	tenantA  = uuid.MustParse("0190f3c2-0000-7000-8000-00000000b9c0")
	productA = uuid.MustParse("0190f3c3-0000-7000-8000-000000003d4e")
)

const (
	tenantHex  = "0190f3c200007000800000000000b9c0"
	productHex = "0190f3c3000070008000000000003d4e"
)

func TestSubjectBuilders(t *testing.T) {
	t.Parallel()
	mid := uuid.MustParse("0190f3f0-0000-7000-8000-00000000a1b2")
	tests := []struct {
		name string
		got  string
		want string
	}{
		{"uplink", UplinkSubject(3), "iot.up.3"},
		{"sim", UplinkSimSubject(1), "iot.up.1.sim"},
		{"timer", TimerSubject("processor", "offline"), "timer.processor.offline"},
		{"script", ScriptRetrySubject("pool1", false), "iot.scriptretry.pool1"},
		{"script sim", ScriptRetrySubject("pool2", true), "iot.scriptretry.pool2.sim"},
		{"realtime filter", RealtimeFilter(tenantA), "rt." + tenantHex + ".>"},
		{"task type", TaskUpdatedType("data", "dlq_replay"), "iot.data.dlq_replay.task_updated.v1"},
		{
			"event", EventSubject(3, EventTypeProp, tenantA, productA),
			"iot.evt.3.prop." + tenantHex + "." + productHex,
		},
		{"event filter", EventTypeFilter(EventTypeStatus), "iot.evt.*.status.>"},
		{"trace", TraceSubject(1), "iot.trace.1"},
		{"domain", DomainSubject("device", "device", "deleted"), "dom.device.device.deleted"},
		{"task", TaskSubject("data", "export"), "task.data.export"},
		{"notify", NotifySubject(tenantA, "sms"), "notify." + tenantHex + ".sms"},
		{"audit", AuditSubject("iam", "user", "updated"), "audit.iam.user.updated"},
		{
			"sink", SinkSubject(tenantA, productA),
			"sink." + tenantHex + "." + productHex,
		},
		{
			"sub", SubSubject(tenantA, productA),
			"sub." + tenantHex + "." + productHex,
		},
		{"dlq", DLQSubject("data", "data-writer-tdengine"), "dlq.data.data-writer-tdengine"},
		{"down", DownSubject("mqtt-7"), "iot.down.mqtt-7"},
		{"node ctl", NodeControlSubject("mqtt-7"), "iot.node.mqtt-7.ctl"},
		{"rpc reply", RPCReplySubject(mid), "iot.rpc.reply.0190f3f000007000800000000000a1b2"},
		{"realtime", RealtimeSubject(tenantA, "prop"), "rt." + tenantHex + ".prop"},
		{
			"request type", EventSubject(0, RequestEventType("ntp"), tenantA, productA),
			"iot.evt.0.req.ntp." + tenantHex + "." + productHex,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, tt.got)
			if tt.name != "event filter" && tt.name != "realtime filter" {
				assert.NoError(t, ValidateSubject(tt.got))
			}
		})
	}
}

func TestValidateSubjectAndFilter(t *testing.T) {
	t.Parallel()
	tests := []struct {
		subject   string
		subjectOK bool
		filterOK  bool
	}{
		{"dom.device.device.deleted", true, true},
		{"iot.evt.*.status.>", false, true},
		{"iot.evt.>", false, true},
		{"iot.>.x", false, false},
		{"", false, false},
		{"Dom.device", false, false},
		{"dom..x", false, false},
		{"dom.dev ice", false, false},
		{"dom.a*b", false, false},
		{"sink.a_b-c.1", true, true},
	}
	for _, tt := range tests {
		t.Run(tt.subject, func(t *testing.T) {
			t.Parallel()
			err := ValidateSubject(tt.subject)
			if tt.subjectOK {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrInvalidSubject)
			}
			ferr := ValidateFilter(tt.subject)
			if tt.filterOK {
				require.NoError(t, ferr)
			} else {
				require.ErrorIs(t, ferr, ErrInvalidSubject)
			}
		})
	}
}

func TestValidEventType(t *testing.T) {
	t.Parallel()
	for typ, ok := range map[string]bool{
		"delivery": true, "prop": true, "geofence": true, "req.ntp": true, "req.": false, "req.A": false, "unknown": false, "": false,
	} {
		assert.Equal(t, ok, ValidEventType(typ), typ)
	}
}

func TestPartition(t *testing.T) {
	t.Parallel()
	// 算法上线后不得更改（MQ-16）：固定样例锁定 fnv-1a 的结果。
	id := uuid.MustParse("0190f3c2-0000-7000-8000-00000000b9c0")
	assert.Equal(t, 0, Partition(id, 1))
	assert.Equal(t, 0, Partition(id, 0))
	got := Partition(id, 8)
	assert.Equal(t, got, Partition(id, 8), "同一设备必须稳定落在同一分区")
	assert.Equal(t, 4, got) // 独立计算：fnv1a32(16 字节) = 4114241444，% 8 = 4

	counts := make([]int, 8)
	for i := range 8000 {
		var u uuid.UUID
		u[0], u[1], u[15] = byte(i>>8), byte(i), byte(i*7)
		p := Partition(u, 8)
		require.GreaterOrEqual(t, p, 0)
		require.Less(t, p, 8)
		counts[p]++
	}
	for p, n := range counts {
		assert.Greater(t, n, 700, "分区 %d 分布过于不均：%d", p, n)
	}
}

func TestStreamFamily(t *testing.T) {
	t.Parallel()
	for subject, want := range map[string]string{
		"timer.svc.kind": "TIMERS", "iot.scriptretry.foo": "SCRIPT_RETRY",
		"iot.up.1": "UPLINK", "iot.evt.1.prop.a.b": "EVENTS", "iot.trace.0": "TRACE",
		"dom.a.b.c": "DOMAIN", "task.a.b": "TASKS", "notify.a.b": "NOTIFY", "audit.a.b.c": "AUDIT",
		"sink.a.b": "SINK", "sub.a.b": "SUB", "dlq.a.b": "DLQ", "iot.down.n": "core",
		"rt.a.b": "core", "iot.rpc.reply.x": "core", "iot.node.n.ctl": "core", "x.y": "other",
	} {
		assert.Equal(t, want, streamFamily(subject), subject)
	}
}

func TestP3ConsumerFilters(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ got, want string }{
		{NotifyRequestFilter(), "notify.*.request"},
		{EventsFilter(), "iot.evt.*.>"},
		{RuleExecFilter(), "rule.exec.*"},
		{IngestReceiptFilter(), "ingest.receipt.*"},
		{SinkFilter(), "sink.>"},
		{SubFilter(), "sub.>"},
	} {
		require.Equal(t, tc.want, tc.got)
		require.NoError(t, ValidateFilter(tc.got))
	}
}
