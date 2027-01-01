package dlq

import (
	"math"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// addTelemetry 解析遥测日志的两张登记表。三个读者沿用 EVENTS 消费者的名称，不另外登记。
func addTelemetry(t *testing.T, content string, tokens *regexp.Regexp, expected map[Consumer][]string, streams map[Consumer]string) {
	t.Helper()
	_, section, ok := strings.Cut(content, "**遥测日志消费登记。**")
	require.True(t, ok)
	added := 0
	section, _, ok = strings.Cut(section, "```")
	require.True(t, ok)
	for line := range strings.SplitSeq(section, "\n") {
		fields := strings.Split(line, "|")
		if len(fields) < 6 || !strings.Contains(fields[1], "\x60") {
			continue
		}
		svc, _, _ := strings.Cut(strings.Split(strings.TrimSpace(fields[2]), "（")[0], "-")
		name := Consumer(svc + "." + tokens.FindStringSubmatch(fields[1])[1])
		source := tokens.FindAllStringSubmatch(fields[3], -1)
		switch {
		case strings.HasSuffix(string(name), "-retry"):
			require.Len(t, source, 2)
			expected[name] = []string{source[1][1]}
		case strings.Contains(fields[5], "重放到 \x60iot.up.{p}\x60"):
			expected[name] = []string{"iot.up.>"}
		default:
			require.Contains(t, expected, name)
			require.Equal(t, "TELEMETRY_{p}", source[0][1])
			continue
		}
		streams[name] = source[0][1]
		added++
	}
	require.Equal(t, 4, added)
}

// 同时解析 MQ-45 的基础表、增量表和遥测日志登记表，逐项核对服务、消费名、物理流和过滤集合。
func TestReplayRegistryMatchesNATS(t *testing.T) {
	content, err := os.ReadFile("../../../../../docs/standards/messaging-nats.md")
	require.NoError(t, err)
	tables := strings.Split(string(content), "| 服务（部署单元） | durable | Stream | 过滤 subject |")[1:]
	require.Len(t, tables, 2)
	tokens := regexp.MustCompile("\x60([^\x60]+)\x60")
	expected := map[Consumer][]string{}
	streams := map[Consumer]string{}
	for _, section := range tables {
		table, _, _ := strings.Cut(section, "\n\n")
		for line := range strings.SplitSeq(table, "\n") {
			fields := strings.Split(line, "|")
			if len(fields) < 6 {
				continue
			}
			svc, _, _ := strings.Cut(strings.TrimSpace(fields[1]), "（")
			switch svc {
			case "ota", "各服务": // P4 与占位模板。
				continue
			case "data-api", "data-writer":
				svc = "data"
			}
			durables := tokens.FindAllStringSubmatch(fields[2], -1)
			filters := tokens.FindAllStringSubmatch(fields[4], -1)
			for i, d := range durables {
				name := Consumer(svc + "." + d[1])
				require.NotContains(t, expected, name)
				streams[name] = tokens.FindStringSubmatch(fields[3])[1]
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
	}
	addTelemetry(t, string(content), tokens, expected, streams)
	const td Consumer = "data.data-writer-tdengine"
	require.Equal(t, []string{"iot.evt.*.prop.>", "iot.evt.*.event.>", "iot.evt.*.status.>"}, expected[td])
	require.Contains(t, string(content), "原 \x60data-writer-tdengine\x60 扩为 \x60iot.evt.*.>\x60")
	expected[td] = []string{"iot.evt.*.>"}
	actual := map[Consumer][]string{}
	for _, entry := range registry {
		require.Equal(t, streams[entry.consumer], entry.stream, string(entry.consumer))
		actual[entry.consumer] = entry.filters
	}
	require.Equal(t, expected, actual)
	require.Len(t, registry, len(expected))
	labels := map[string]bool{}
	for _, key := range MetricConsumers() {
		labels[key] = true
	}
	require.Len(t, labels, len(expected))
}

func TestP3Policy(t *testing.T) {
	// 登记消费和允许重放分别校验。新增业务只有以下入口可受控重放。
	allowed := map[Consumer]ReplayMode{
		"rule.rule-eval": ReplayDevice, "rule.rule-timer": ReplayTimer,
		"alarm.alarm-timer": ReplayTimer, "data.data-timer": ReplayTimer,
		"device.device-shadow": ReplayDevice, "device.device-request": ReplayDevice,
	}
	restricted := 0
	for _, entry := range registry {
		c := entry.consumer
		switch string(c) {
		case string(poolConsumer):
			c = "processor.processor-script-p0"
		case string(sinkConsumer):
			c = "rule.rule-sink-broker"
		}
		if !c.Restricted() {
			continue
		}
		restricted++
		require.Equal(t, allowed[c], c.ReplayMode(), string(c))
		if allowed[c] == ReplayForbidden {
			require.ErrorIs(t, c.CheckReplay(), biz.ErrDLQMessageNotReplayable)
		} else {
			require.NoError(t, c.CheckReplay())
		}
	}
	require.Equal(t, 24, restricted)
	require.Equal(t, "SINK_broker", Consumer("rule.rule-sink-broker").OriginStream(0))
	require.Equal(t, "EVENTS_3", Consumer("rule.rule-eval").OriginStream(3))
	for _, unknown := range []Consumer{"rule.rule-sink-app", "rule.rule-sink-confirmed", "rule.rule-sink--", "other.other-reader"} {
		require.Empty(t, unknown.OriginStream(0))
		require.True(t, unknown.Restricted())
		require.ErrorIs(t, unknown.CheckReplay(), biz.ErrDLQMessageNotReplayable)
	}
	for _, kind := range []string{"prop", "event", "status", "raw", "cmd", "delivery", "reply", "ota", "log", "job", "req.job", "unknown"} {
		m := &Message{Metadata: Metadata{Consumer: "rule.rule-eval", Subject: "iot.evt.0." + kind + ".t.p"}}
		require.ErrorIs(t, m.CheckReplay(), biz.ErrDLQMessageNotReplayable)
		m.Verified = true
		archive := kind == "ota" || kind == "log" || kind == "job"
		require.Equal(t, !archive && kind != "unknown" && kind != "req.job", m.CheckReplay() == nil, kind)
		m.Consumer = "data.data-writer-tdengine"
		require.Equal(t, kind == "prop" || kind == "event" || kind == "status" || archive, m.CheckReplay() == nil, kind)
		if archive {
			m.Verified = false
			require.ErrorIs(t, m.CheckReplay(), biz.ErrDLQMessageNotReplayable)
		}
	}
	for c, kinds := range map[Consumer][]string{
		"rule.rule-timer": {"wait", "delay", "cron"}, "alarm.alarm-timer": {"escalation", "storm"}, "data.data-timer": {"cron"},
		"notify.notify-timer": {},
	} {
		owner, _ := c.Parts()
		for _, kind := range append(kinds, "orphan_check", "unknown") {
			m := &Message{Metadata: Metadata{Consumer: c, Subject: "timer." + owner + "." + kind}}
			require.ErrorIs(t, m.CheckReplay(), biz.ErrDLQMessageNotReplayable)
			m.Verified = true
			require.Equal(t, kind != "orphan_check" && kind != "unknown", m.CheckReplay() == nil, m.Subject)
		}
	}
}

func TestRequestReplayPolicy(t *testing.T) {
	t.Parallel()
	for c, kinds := range map[Consumer][]string{
		"device.device-shadow":  {"shadow"},
		"device.device-request": {"tag", "config", "topo"},
		"device.device-file":    {},
	} {
		require.True(t, c.Restricted())
		for _, kind := range []string{"shadow", "config", "tag", "topo", "file", "job", "firmware"} {
			m := &Message{Metadata: Metadata{Consumer: c, Subject: "iot.evt.0.req." + kind + ".t.p"}}
			require.ErrorIs(t, m.CheckReplay(), biz.ErrDLQMessageNotReplayable)
			m.Verified = true
			require.Equal(t, slices.Contains(kinds, kind), m.CheckReplay() == nil, "%s %s", c, kind)
		}
	}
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
		{"connector.connector-dom-pki", "dom.pki.tenant_ca.changed", "subject_denied"},
		{"data.data-dom-tsl", "dom.device.device.purge_requested", "subject_denied"},
		{"data.data-dom-tsl", "dom.product.product.purge_requested", "subject_denied"},
		{"data.data-dom-tenant", "dom.iam.tenant.purge_requested", "subject_denied"},
		{"apigw.apigw-dom-token", "dom.iam.user.credential_changed", "subject_denied"},
		{"data.data-dom-tenant", "dom.data.security.sampled", "subject_denied"},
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
		"iot.evt.0.status.t.p":          {"data-writer-tdengine", "device-status", "command-status", "rule-eval"},
		"iot.evt.0.prop.t.p":            {"data-writer-tdengine", "data-writer-latest", "rule-eval"},
		"iot.evt.1.raw.t.p":             {"data-writer-tdengine", "rule-eval"},
		"sink.broker.t.s":               {"rule-sink"},
		"timer.data.cron":               {"data-timer"},
		"dom.notify.delivery.changed":   {"rule-notify", "alarm-notify"},
		"dom.data.security.sampled":     {"rule-security"},
		"ingest.receipt.1":              {"data-ingest-receipt"},
		"rule.exec.t":                   {"data-rule-exec"},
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
