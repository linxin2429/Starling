package dlq

import (
	"math"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// 规范中的 Rule、OTA、Notify 消费者属于后续阶段，尚无这些服务的发布账号。
func TestReplayRegistryMatchesNATS(t *testing.T) {
	content, err := os.ReadFile("../../../../../docs/standards/messaging-nats.md")
	require.NoError(t, err)
	_, table, ok := strings.Cut(string(content), "| 服务（部署单元） | durable | Stream | 过滤 subject |")
	require.True(t, ok)
	table, _, _ = strings.Cut(table, "\n\n")
	tokens := regexp.MustCompile("\x60([^\x60]+)\x60")
	expected := map[Consumer][]string{}
	for line := range strings.SplitSeq(table, "\n") {
		fields := strings.Split(line, "|")
		if len(fields) < 6 {
			continue
		}
		svc, _, _ := strings.Cut(strings.TrimSpace(fields[1]), "（")
		switch svc {
		case "rule", "ota", "notify", "各服务":
			continue
		case "data-api":
			svc = "data"
		}
		durables := tokens.FindAllStringSubmatch(fields[2], -1)
		filters := tokens.FindAllStringSubmatch(fields[4], -1)
		for i, d := range durables {
			name := Consumer(svc + "." + d[1])
			if len(durables) > 1 {
				require.Len(t, filters, len(durables))
				expected[name] = []string{filters[i][1]}
				continue
			}
			for _, filter := range filters {
				expected[name] = append(expected[name], filter[1])
				if d[1] == "processor-uplink" {
					break
				}
			}
		}
	}
	actual := map[Consumer][]string{}
	for _, entry := range registry {
		actual[entry.consumer] = entry.filters
	}
	require.Equal(t, expected, actual)
	require.Len(t, MetricConsumers(), len(expected))
}

func TestReplayPolicy(t *testing.T) {
	const pool = Consumer("processor.processor-script-0-a")
	for _, tt := range []struct {
		c             Consumer
		subject, rule string
	}{
		{"device.device-status", "iot.evt.2.status.t.p", ""},
		{"device.device-status", "iot.evt.2.status", "subject_mismatch"},
		{"device.device-status", "iot.evt.2.prop.t.p", "subject_mismatch"},
		{"device.device-status", "iot.evt.*.status.t.p", "headers_invalid"},
		{"device.device-status", "", "headers_invalid"},
		{"device.device-status", "iot.evt..status", "headers_invalid"},
		{"device.device-status", "iot.evt.2.status.x\n", "headers_invalid"},
		{"device.iam-audit", "audit.device.user.created", "consumer_unregistered"},
		{"iam.iam-audit", "audit.device.user.created", ""},
		{"data.data-task-dlq-replay", "task.data.dlq_replay", "subject_denied"},
		{"processor.processor-uplink", "iot.up.3.sim", ""},
		{"processor.processor-uplink", "iot.up.3.invalid", "subject_denied"},
		{pool, "iot.scriptretry.0-a.sim", ""},
		{pool, "iot.scriptretry.0-a", ""},
		{pool, "iot.scriptretry.b", "subject_mismatch"},
		{"processor.processor-script--z", "iot.scriptretry.-z", "consumer_unregistered"},
		{"processor.processor-script-" + Consumer(strings.Repeat("z", 33)), "iot.scriptretry.0", "consumer_unregistered"},
		{"processor.processor-script-{pool}", "iot.scriptretry.0", "consumer_unregistered"},
		{"apigw.apigw-dom-token", "dom.iam.permission.changed", "subject_denied"},
		{"apigw.apigw-dom-token", "dom.iam.app.changed", "subject_denied"},
		{"data.data-dom-tsl", "dom.product.product.changed", "subject_denied"},
		{"connector.connector-dom-device", "dom.device.device.changed", "subject_denied"},
	} {
		t.Run(string(tt.c)+"/"+tt.subject, func(t *testing.T) {
			m := &Message{Metadata: Metadata{Consumer: tt.c, Subject: tt.subject}}
			err := m.CheckReplay()
			if tt.rule == "" {
				require.NoError(t, err)
				require.NoError(t, tt.c.CheckReplay())
				return
			}
			require.ErrorIs(t, err, biz.ErrDLQMessageNotReplayable)
			require.Equal(t, tt.rule, errorx.From(err).Metadata()["rule"])
		})
	}
	require.Error(t, Consumer("data.data-writer-trace").CheckReplay())
	require.Error(t, Consumer("x.y").CheckReplay())
	m := &Message{Metadata: Metadata{Consumer: pool, Subject: "iot.scriptretry.0-a", ReplayCount: math.MaxInt32}}
	require.ErrorIs(t, m.CheckReplay(), biz.ErrDLQMessageNotReplayable)
	valid := idgen.New().String()
	const typ = "iot.iam.tenant.disabled.v1"
	const src = "/iot/iam"
	const from = Consumer("apigw.apigw-dom-tenant")
	require.True(t, ValidHeaders(valid, typ, src, from, "apigw-dom-tenant"))
	require.False(t, ValidHeaders(valid, typ, src, from, "apigw-dom-token"))
	require.False(t, ValidHeaders(valid, typ, "iam", from, "apigw-dom-tenant"))
	require.False(t, ValidHeaders(valid, "iot.fake", src, from, "apigw-dom-tenant"))
	require.False(t, ValidHeaders("invalid", typ, src, from, "apigw-dom-tenant"))
	for _, bad := range []string{"dlqConsumers/*", "dlqConsumers/data.>", "data.data-dom-tsl", "dlqConsumers/data.x.y"} {
		_, ok := ParseConsumer(bad)
		require.False(t, ok)
	}
	got, ok := ParseConsumer(pool.Name())
	require.True(t, ok)
	require.Equal(t, pool, got)
}

func TestExpectedDeliveries(t *testing.T) {
	for subject, want := range map[string][]string{
		"iot.evt.0.status.t.p":          {"data-writer-tdengine", "device-status", "command-status"},
		"iot.evt.0.prop.t.p":            {"data-writer-tdengine", "data-writer-latest"},
		"iot.up.0":                      {"processor-uplink", "processor-script"},
		"iot.up.0.sim":                  {"processor-uplink", "processor-script"},
		"iot.scriptretry.p2":            {"processor-script"},
		"iot.scriptretry.p2.sim":        {"processor-script"},
		"dom.iam.tenant.disabled":       {"apigw-dom-tenant", "connector-dom-tenant"},
		"dom.iam.tenant.created":        {"apigw-dom-tenant", "data-dom-tenant"},
		"audit.data.dlq_message.viewed": {"iam-audit"},
	} {
		require.ElementsMatch(t, want, Recipients(subject), subject)
	}
}
