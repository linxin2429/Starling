// Package dlq 实现平台运维的死信查看、重放、丢弃和分步重放策略。
package dlq

import (
	"regexp"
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

type registration struct {
	consumer Consumer
	filters  []string
}

// 池名由部署决定，只有这个模式可以由实际的 durable 派生过滤条件。
const (
	poolConsumer Consumer = "processor.processor-script-{pool}"
	poolLabel    string   = "processor-script"
)

var (
	consumerPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}\.[a-z][a-z0-9-]{0,63}$`)
	poolPattern     = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)
	// P1、P2 的 durable，逐项与 messaging-nats.md 的消费者登记表对照。
	registry = []registration{
		{"processor.processor-uplink", []string{"iot.up.>"}},
		{poolConsumer, []string{"iot.scriptretry.{pool}", "iot.scriptretry.{pool}.sim"}},
		{"processor.processor-timer", []string{"timer.processor.>"}},
		{"data.data-writer-tdengine", []string{"iot.evt.*.prop.>", "iot.evt.*.event.>", "iot.evt.*.status.>"}},
		{"data.data-writer-cmdlog", []string{"iot.evt.*.cmd.>"}},
		{"data.data-writer-latest", []string{"iot.evt.*.prop.>"}},
		{"data.data-writer-trace", []string{"iot.trace.*"}},
		{"device.device-status", []string{"iot.evt.*.status.>"}},
		{"command.command-reply", []string{"iot.evt.*.reply.>"}},
		{"command.command-delivery", []string{"iot.evt.*.delivery.>"}},
		{"command.command-status", []string{"iot.evt.*.status.>"}},
		{"command.command-timer", []string{"timer.command.>"}},
		{"data.data-task-dlq-replay", []string{"task.data.dlq_replay"}},
		{"iam.iam-audit", []string{"audit.>"}},
		{"apigw.apigw-dom-token", []string{"dom.iam.token.revoked"}},
		{"apigw.apigw-dom-tenant", []string{
			"dom.iam.tenant.created", "dom.iam.tenant.disabled", "dom.iam.tenant.enabled",
		}},
		{"data.data-dom-tenant", []string{"dom.iam.tenant.created", "dom.iam.tenant.updated"}},
		{"data.data-dom-tsl", []string{"dom.product.tsl.published"}},
		{"device.device-dom-product", []string{"dom.product.product.deleted"}},
		{"device.device-task-import", []string{"task.device.import"}},
		{"device.device-task-export", []string{"task.device.export"}},
		{"connector.connector-dom-device", []string{"dom.device.device.access_revoked"}},
		{"connector.connector-dom-pki", []string{"dom.pki.certificate.revoked"}},
		{"connector.connector-dom-tenant", []string{"dom.iam.tenant.disabled", "dom.iam.tenant.enabled"}},
	}
)

func (c Consumer) filters() []string {
	for _, r := range registry {
		if r.consumer == poolConsumer {
			pool, ok := strings.CutPrefix(string(c), "processor.processor-script-")
			if ok && poolPattern.MatchString(pool) {
				return []string{
					strings.Replace(r.filters[0], "{pool}", pool, 1),
					strings.Replace(r.filters[1], "{pool}", pool, 1),
				}
			}
		} else if c == r.consumer {
			return r.filters
		}
	}
	return nil
}

// CheckReplay 校验来源是否登记且有可以发布的目标。单条消息还需通过 Message.CheckReplay。
func (c Consumer) CheckReplay() error {
	filters := c.filters()
	if len(filters) == 0 {
		return denied("consumer_unregistered")
	}
	for _, f := range filters {
		if allowed(f) {
			return nil
		}
	}
	return denied("subject_denied")
}

func denied(rule string) *errorx.Error {
	return biz.ErrDLQMessageNotReplayable.WithMetadata("rule", rule)
}

// allowed 与 data-api 的发布权限取交集。前四项广播没有 durable，明确拒绝。
func allowed(subject string) bool {
	switch subject {
	case "dom.iam.permission.changed", "dom.iam.app.changed",
		"dom.product.product.changed", "dom.device.device.changed":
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
		if r.consumer == poolConsumer {
			durable = poolLabel
		}
		out = append(out, durable)
	}
	return out
}

// Recipients 返回将收到一次重放的所有 durable 的指标标签。重放上行也可能转存到脚本池。
func Recipients(subject string) []string {
	var out []string
	for _, r := range registry {
		if r.consumer == poolConsumer {
			if matches(subject, "iot.scriptretry.*", "iot.scriptretry.*.sim", "iot.up.*", "iot.up.*.sim") {
				out = append(out, poolLabel)
			}
		} else if matches(subject, r.filters...) {
			_, durable := r.consumer.Parts()
			out = append(out, durable)
		}
	}
	return out
}
