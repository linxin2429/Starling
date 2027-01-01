// Package dlq 实现平台运维的死信查看、重放、丢弃和分步重放策略。
package dlq

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// Consumer 是从 dlq.{service}.{durable} 取得的来源，不使用可伪造的消息头确定来源。
type Consumer string

// Parts 返回服务和 durable 名。
func (c Consumer) Parts() (string, string) {
	service, durable, _ := strings.Cut(string(c), ".")
	return service, durable
}

// Name 返回来源的 API 资源名。
func (c Consumer) Name() string { return "dlqConsumers/" + string(c) }

// ParseConsumer 校验 API 资源名，不允许把通配符带入死信列表过滤条件。
func ParseConsumer(name string) (Consumer, bool) {
	value, ok := strings.CutPrefix(name, "dlqConsumers/")
	if !ok || !consumerPattern.MatchString(value) {
		return "", false
	}
	return Consumer(value), true
}

// ReplayMode 是原消费者登记的重放边界。特别是接收整条流不等于有权重放全部类型。
type ReplayMode uint8

const (
	// ReplayForbidden 只准审计处置，补偿交回原服务。未登记的来源也落入此类。
	ReplayForbidden ReplayMode = iota
	// ReplayLegacy 沿用原领域、审计和一次性定时器的发布范围。
	ReplayLegacy
	// ReplayDevice 复核设备事件的类别与实际发布凭据。
	ReplayDevice
	// ReplayTimer 只接受登记的业务到期，拒绝巡检。
	ReplayTimer
	// ReplayUplink 必须核实原始来源并保留首次 UPLINK 的位置。
	ReplayUplink
)

type registration struct {
	consumer Consumer
	stream   string
	mode     ReplayMode
	filters  []string
}

// 每池与每个外发隔离组各有一个实际 durable。指标按角色汇总，不使用部署字符串作标签。
const (
	poolConsumer Consumer = "processor.processor-script-{pool}"
	poolLabel    string   = "processor-script"
	sinkConsumer Consumer = "rule.rule-sink-<group>"
	sinkLabel    string   = "rule-sink"
	// telemetryConsumer 是处理器在遥测日志中隔离的信封，没有对应的 durable。
	telemetryConsumer Consumer = "processor.processor-telemetry"
)

var (
	consumerPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}\.[a-z][a-z0-9-]{0,63}$`)
	poolPattern     = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)
	groupPattern    = regexp.MustCompile(`^[a-z]([a-z0-9-]{0,29}[a-z0-9])?$`)
	// 对应 MQ-45 的登记表。data-writer-tdengine 原位扩宽，仅补全处理序号。遥测日志的三个读者沿用原消费者名，
	// 死信来自哪条链路由来源流名区分。
	registry = []registration{
		{"processor.processor-uplink", "UPLINK_{p}", ReplayUplink, []string{"iot.up.>"}},
		{telemetryConsumer, "TELEMETRY_RAW_{p}", ReplayUplink, []string{"iot.up.>"}},
		{poolConsumer, "SCRIPT_RETRY", ReplayUplink, []string{"iot.scriptretry.{pool}", "iot.scriptretry.{pool}.sim"}},
		{"processor.processor-timer", "TIMERS", ReplayLegacy, []string{"timer.processor.>"}},
		{
			"data.data-writer-tdengine-retry", "TELEMETRY_RETRY", ReplayForbidden,
			[]string{"iot.telretry.data-writer-tdengine.*"},
		},
		{
			"data.data-writer-latest-retry", "TELEMETRY_RETRY", ReplayForbidden,
			[]string{"iot.telretry.data-writer-latest.*"},
		},
		{"rule.rule-eval-retry", "TELEMETRY_RETRY", ReplayForbidden, []string{"iot.telretry.rule-eval.*"}},
		{"data.data-writer-tdengine", "EVENTS_{p}", ReplayDevice, []string{"iot.evt.*.>"}},
		{"data.data-writer-cmdlog", "EVENTS_{p}", ReplayDevice, []string{"iot.evt.*.cmd.>"}},
		{"data.data-writer-latest", "EVENTS_{p}", ReplayDevice, []string{"iot.evt.*.prop.>"}},
		{"data.data-writer-trace", "TRACE_{p}", ReplayForbidden, []string{"iot.trace.*"}},
		{"device.device-status", "EVENTS_{p}", ReplayDevice, []string{"iot.evt.*.status.>"}},
		{"device.device-shadow", "EVENTS_{p}", ReplayDevice, []string{"iot.evt.*.req.shadow.>"}},
		{"device.device-request", "EVENTS_{p}", ReplayDevice, []string{
			"iot.evt.*.req.config.>", "iot.evt.*.req.tag.>", "iot.evt.*.req.topo.>",
		}},
		{"device.device-file", "EVENTS_{p}", ReplayForbidden, []string{"iot.evt.*.req.file.>"}},
		{"command.command-reply", "EVENTS_{p}", ReplayDevice, []string{"iot.evt.*.reply.>"}},
		{"command.command-delivery", "EVENTS_{p}", ReplayDevice, []string{"iot.evt.*.delivery.>"}},
		{"command.command-status", "EVENTS_{p}", ReplayDevice, []string{"iot.evt.*.status.>"}},
		{"command.command-timer", "TIMERS", ReplayLegacy, []string{"timer.command.>"}},
		{"data.data-task-dlq-replay", "TASKS", ReplayForbidden, []string{"task.data.dlq_replay"}},
		{"iam.iam-audit", "AUDIT", ReplayLegacy, []string{"audit.>"}},
		{"apigw.apigw-dom-token", "DOMAIN", ReplayLegacy, []string{"dom.iam.token.revoked"}},
		{"apigw.apigw-dom-tenant", "DOMAIN", ReplayLegacy, []string{
			"dom.iam.tenant.created", "dom.iam.tenant.disabled", "dom.iam.tenant.enabled",
		}},
		{"data.data-dom-tenant", "DOMAIN", ReplayLegacy, []string{"dom.iam.tenant.created", "dom.iam.tenant.updated"}},
		{"data.data-dom-tsl", "DOMAIN", ReplayLegacy, []string{"dom.product.tsl.published"}},
		{"device.device-dom-product", "DOMAIN", ReplayLegacy, []string{"dom.product.product.deleted"}},
		{"device.device-task-import", "TASKS", ReplayForbidden, []string{"task.device.import"}},
		{"device.device-task-export", "TASKS", ReplayForbidden, []string{"task.device.export"}},
		{"connector.connector-dom-device", "DOMAIN", ReplayLegacy, []string{"dom.device.device.access_revoked"}},
		{"connector.connector-dom-pki", "DOMAIN", ReplayLegacy, []string{"dom.pki.certificate.revoked"}},
		{"connector.connector-dom-tenant", "DOMAIN", ReplayLegacy, []string{
			"dom.iam.tenant.disabled", "dom.iam.tenant.enabled",
		}},
		{"rule.rule-eval", "EVENTS_{p}", ReplayDevice, []string{"iot.evt.*.>"}},
		{sinkConsumer, "SINK_{group}", ReplayForbidden, []string{"sink.>"}},
		{"notify.notify-send", "NOTIFY", ReplayForbidden, []string{"notify.*.request"}},
		{"rule.rule-timer", "TIMERS", ReplayTimer, []string{"timer.rule.>"}},
		{"rule.rule-alarm", "DOMAIN", ReplayForbidden, []string{"dom.alarm.instance.changed"}},
		{"rule.rule-security", "DOMAIN", ReplayForbidden, []string{
			"dom.iam.security.sampled", "dom.device.security.sampled",
			"dom.pki.security.sampled", "dom.data.security.sampled",
		}},
		{"rule.rule-notify", "DOMAIN", ReplayForbidden, []string{"dom.notify.delivery.changed"}},
		{"rule.rule-task-publish", "TASKS", ReplayForbidden, []string{"task.rule.publish"}},
		{"rule.rule-task-recompute", "TASKS", ReplayForbidden, []string{"task.rule.recompute"}},
		{"rule.rule-sub-index", "SUB", ReplayForbidden, []string{"sub.>"}},
		{"alarm.alarm-timer", "TIMERS", ReplayTimer, []string{"timer.alarm.>"}},
		{"alarm.alarm-notify", "DOMAIN", ReplayForbidden, []string{"dom.notify.delivery.changed"}},
		{"alarm.alarm-task-export", "TASKS", ReplayForbidden, []string{"task.alarm.export"}},
		{"notify.notify-timer", "TIMERS", ReplayForbidden, []string{"timer.notify.orphan_check"}},
		{"data.data-rule-exec", "RULE_EXEC", ReplayForbidden, []string{"rule.exec.*"}},
		{"data.data-ingest-receipt", "INGEST_RECEIPTS", ReplayForbidden, []string{"ingest.receipt.*"}},
		{"data.data-timer", "TIMERS", ReplayTimer, []string{"timer.data.>"}},
		{"data.data-task-export", "TASKS", ReplayForbidden, []string{"task.data.export"}},
	}
)

func (c Consumer) registered() registration {
	for _, r := range registry {
		switch r.consumer {
		case poolConsumer:
			pool, ok := strings.CutPrefix(string(c), "processor.processor-script-")
			if ok && poolPattern.MatchString(pool) {
				r.filters = []string{
					strings.Replace(r.filters[0], "{pool}", pool, 1), strings.Replace(r.filters[1], "{pool}", pool, 1),
				}
				return r
			}
		case sinkConsumer:
			group, ok := strings.CutPrefix(string(c), "rule.rule-sink-")
			if ok && group != "app" && group != "confirmed" && groupPattern.MatchString(group) {
				r.stream = "SINK_" + group
				return r
			}
		default:
			if r.consumer == c {
				return r
			}
		}
	}
	return registration{}
}

// ReplayMode 返回受控的校验方式。消息是否可操作另按原始头、路由和正文核实。
func (c Consumer) ReplayMode() ReplayMode { return c.registered().mode }

// OriginStream 按登记的流模板还原物理流，不采用调用方指定的流名。
func (c Consumer) OriginStream(partition int) string {
	return strings.Replace(c.registered().stream, "{p}", strconv.Itoa(partition), 1)
}

// Restricted 把新业务和未登记消费者限制为脱敏摘要，不能从不可信类型头选择旧解码器。
func (c Consumer) Restricted() bool {
	service, durable := c.Parts()
	switch durable {
	case "device-shadow", "device-request", "device-file", "pki-request", "command-job", "ota-report", "ota-firmware":
		return true
	}
	if service == "rule" || service == "alarm" || service == "notify" {
		return true
	}
	switch string(c) {
	case "data.data-rule-exec", "data.data-ingest-receipt", "data.data-timer", "data.data-task-export",
		"data.data-writer-tdengine-retry", "data.data-writer-latest-retry":
		return true
	}
	return c.registered().consumer == ""
}

// CheckReplay 校验来源是否登记且有可以发布的目标。单条消息还需通过 Message.CheckReplay。
func (c Consumer) CheckReplay() error {
	r := c.registered()
	if len(r.filters) == 0 {
		return denied("consumer_unregistered")
	}
	if r.mode != ReplayForbidden {
		for _, f := range r.filters {
			if allowed(f) {
				return nil
			}
		}
	}
	return denied("subject_denied")
}

func denied(rule string) *errorx.Error {
	return biz.ErrDLQMessageNotReplayable.WithMetadata("rule", rule)
}

// allowed 与 data-api 的发布权限取交集，广播和不可重放的管理事件均拒绝。
func allowed(subject string) bool {
	switch subject {
	case "dom.iam.permission.changed", "dom.iam.app.changed",
		"dom.product.product.changed", "dom.device.device.changed", "dom.pki.tenant_ca.changed",
		"dom.device.device.purge_requested", "dom.product.product.purge_requested", "dom.iam.tenant.purge_requested",
		"dom.iam.user.credential_changed", "dom.data.security.sampled":
		return false
	}
	return matches(subject, "dom.>", "audit.>", "iot.evt.>", "iot.up.*", "iot.up.*.sim", "iot.scriptretry.>", "timer.>")
}

func matches(subject string, filters ...string) bool {
	for _, f := range filters {
		if match(subject, f) {
			return true
		}
	}
	return false
}

// NATS 的 * 只匹配一个 token，末尾的 > 至少匹配一个 token。
func match(subject, filter string) bool {
	for subject != "" && filter != "" {
		s, tail, _ := strings.Cut(subject, ".")
		f, rest, _ := strings.Cut(filter, ".")
		if f == ">" {
			return true
		}
		if f != "*" && s != f {
			return false
		}
		subject, filter = tail, rest
	}
	return subject == "" && filter == ""
}

// MetricConsumers 列出指标的全部低基数标签，启动时预置 0。
func MetricConsumers() []string {
	out := make([]string, 0, len(registry))
	for _, r := range registry {
		_, durable := r.consumer.Parts()
		switch string(r.consumer) {
		case string(poolConsumer):
			durable = poolLabel
		case string(sinkConsumer):
			durable = sinkLabel
		}
		out = append(out, durable)
	}
	return out
}

// Recipients 返回将收到一次重放的所有 durable 的指标标签。重放上行也可能转存到脚本池。
func Recipients(subject string) []string {
	var out []string
	for _, r := range registry {
		if r.consumer == telemetryConsumer {
			continue // 隔离的信封重放到 UPLINK，由 processor-uplink 处理，不回到原始日志。
		}
		if r.consumer == poolConsumer {
			if matches(subject, "iot.scriptretry.*", "iot.scriptretry.*.sim", "iot.up.*", "iot.up.*.sim") {
				out = append(out, poolLabel)
			}
		} else if matches(subject, r.filters...) {
			_, durable := r.consumer.Parts()
			if r.consumer == sinkConsumer {
				durable = sinkLabel
			}
			out = append(out, durable)
		}
	}
	return out
}
