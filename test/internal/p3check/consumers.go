// Package p3check 从验收设计独立构造期望，不通过被测服务的配置反推允许结果。
package p3check

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// Consumer 描述业务 durable 应有的过滤器。P3 还固定起点、确认时限和背压预算。
type Consumer struct {
	Filters       []string
	AckWait       time.Duration
	MaxDeliver    int
	MaxAckPending int
}

// ErrConsumerDrift 表示有消费者遗漏、越界或配置与契约不符。
var ErrConsumerDrift = errors.New("JetStream 消费登记不符")

// Consumers 返回每个流上独立的期望集合。过滤器、池和组均从验收侧取值。
func Consumers(partitions int, pools, groups []string) map[string]map[string]Consumer {
	byStream := map[string]map[string]Consumer{
		"AUDIT":        {"iam-audit": {}},
		"SCRIPT_RETRY": {},
		"DOMAIN":       domain(),
		"TASKS": {
			"device-task-import":   existing("task.device.import"),
			"device-task-export":   existing("task.device.export"),
			"data-task-dlq-replay": existing("task.data.dlq_replay"),
			"rule-task-publish":    managed(30, 5, 512, "task.rule.publish"),
			"rule-task-recompute":  managed(30, 5, 512, "task.rule.recompute"),
			"alarm-task-export":    managed(180, 5, 32, "task.alarm.export"),
			"data-task-export":     managed(180, 5, 32, "task.data.export"),
		},
		"TIMERS": {
			"processor-timer": existing("timer.processor.>"),
			"command-timer":   existing("timer.command.>"),
			"rule-timer":      managed(30, 5, 4096, "timer.rule.>"),
			"alarm-timer":     managed(30, 5, 1024, "timer.alarm.>"),
			"data-timer":      managed(30, 5, 128, "timer.data.>"),
			"notify-timer":    managed(30, 5, 32, "timer.notify.orphan_check"),
		},
		"NOTIFY":          {"notify-send": managed(30, 5, 1024, "notify.*.request")},
		"SUB":             {"rule-sub-index": managed(30, 5, 4096, "sub.>")},
		"RULE_EXEC":       {"data-rule-exec": managed(60, 8, 8192, "rule.exec.*")},
		"INGEST_RECEIPTS": {"data-ingest-receipt": managed(30, 8, 2048, "ingest.receipt.*")},
		"PROC_GUARD":      {},
		"DLQ":             {},
	}
	for p := range partitions {
		s := "_" + strconv.Itoa(p)
		byStream["UPLINK"+s] = map[string]Consumer{"processor-uplink": existing("iot.up.>")}
		byStream["TRACE"+s] = map[string]Consumer{"data-writer-trace": existing("iot.trace.*")}
		byStream["PROC_PLAN"+s] = map[string]Consumer{}
		byStream["EVENTS"+s] = map[string]Consumer{
			"command-reply":        existing("iot.evt.*.reply.>"),
			"command-delivery":     existing("iot.evt.*.delivery.>"),
			"command-status":       existing("iot.evt.*.status.>"),
			"device-status":        existing("iot.evt.*.status.>"),
			"device-shadow":        existing("iot.evt.*.req.shadow.>"),
			"device-request":       existing("iot.evt.*.req.config.>", "iot.evt.*.req.tag.>", "iot.evt.*.req.topo.>"),
			"device-file":          existing("iot.evt.*.req.file.>"),
			"data-writer-cmdlog":   existing("iot.evt.*.cmd.>"),
			"data-writer-latest":   managed(30, 8, 2560, "iot.evt.*.prop.>"),
			"data-writer-tdengine": managed(60, 8, 6512, "iot.evt.*.>"),
			"rule-eval":            managed(30, 5, 4096, "iot.evt.*.>"),
		}
	}
	for _, pool := range pools {
		filter := "iot.scriptretry." + pool
		byStream["SCRIPT_RETRY"]["processor-script-"+pool] = existing(filter, filter+".sim")
	}
	for _, group := range groups {
		byStream["SINK_"+group] = map[string]Consumer{"rule-sink-" + group: managed(30, 5, 4096, "sink.>")}
	}
	return byStream
}

func domain() map[string]Consumer {
	return map[string]Consumer{
		"apigw-dom-token":      existing("dom.iam.token.revoked"),
		"apigw-dom-tenant":     existing("dom.iam.tenant.created", "dom.iam.tenant.enabled", "dom.iam.tenant.disabled"),
		"device-dom-product":   existing("dom.product.product.deleted"),
		"connector-dom-device": existing("dom.device.device.access_revoked"),
		"connector-dom-pki":    existing("dom.pki.certificate.revoked"),
		"connector-dom-tenant": existing("dom.iam.tenant.disabled", "dom.iam.tenant.enabled"),
		"data-dom-tsl":         existing("dom.product.tsl.published"),
		"data-dom-tenant":      existing("dom.iam.tenant.created", "dom.iam.tenant.updated"),
		"rule-alarm":           managed(30, 5, 1024, "dom.alarm.instance.changed"),
		"rule-security": managed(30, 5, 1024,
			"dom.iam.security.sampled", "dom.device.security.sampled",
			"dom.pki.security.sampled", "dom.data.security.sampled"),
		"rule-notify":  managed(30, 5, 1024, "dom.notify.delivery.changed"),
		"alarm-notify": managed(30, 5, 1024, "dom.notify.delivery.changed"),
	}
}

func existing(filters ...string) Consumer { return Consumer{Filters: filters} }

func managed(wait time.Duration, deliver, pending int, filters ...string) Consumer {
	return Consumer{filters, wait * time.Second, deliver, pending}
}

// Check 对比单项配置。不会改动注册表，也不把扩大过滤器解释成扩大补偿权限。
func (c Consumer) Check(cfg jetstream.ConsumerConfig) error {
	got := slices.Clone(cfg.FilterSubjects)
	if cfg.FilterSubject != "" {
		got = append(got, cfg.FilterSubject)
	}
	slices.Sort(got)
	if cfg.AckPolicy != jetstream.AckExplicitPolicy || cfg.DeliverSubject != "" ||
		!slices.Equal(got, slices.Sorted(slices.Values(c.Filters))) {
		return fmt.Errorf("%w，要求显式确认、拉取模式、过滤 %v，实际 %v", ErrConsumerDrift, c.Filters, got)
	}
	if c.AckWait > 0 && (cfg.DeliverPolicy != jetstream.DeliverAllPolicy || cfg.AckWait != c.AckWait ||
		cfg.MaxDeliver != c.MaxDeliver || cfg.MaxAckPending != c.MaxAckPending) {
		return fmt.Errorf("%w，起点、AckWait、MaxDeliver、MaxAckPending 实际为 %v/%v/%d/%d", ErrConsumerDrift,
			cfg.DeliverPolicy, cfg.AckWait, cfg.MaxDeliver, cfg.MaxAckPending)
	}
	return nil
}

// VerifyConsumers 仅读服务端配置，不消费业务消息。每一轮都从完整的独立清单重新对比。
func VerifyConsumers(ctx context.Context, js jetstream.JetStream, plan map[string]map[string]Consumer) error {
	for _, name := range slices.Sorted(maps.Keys(plan)) {
		if err := verifyStream(ctx, js, name, maps.Clone(plan[name])); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

func verifyStream(ctx context.Context, js jetstream.JetStream, name string, want map[string]Consumer) error {
	s, err := js.Stream(ctx, name)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	list := s.ListConsumers(ctx)
	for info := range list.Info() {
		cfg := info.Config
		if cfg.Durable == "" {
			continue // 临时只读观察者不替代业务 durable。
		}
		spec, ok := want[cfg.Durable]
		if !ok {
			return fmt.Errorf("%w，未登记 %s", ErrConsumerDrift, cfg.Durable)
		}
		if err := spec.Check(cfg); err != nil {
			return fmt.Errorf("%s: %w", cfg.Durable, err)
		}
		delete(want, cfg.Durable)
	}
	if err := list.Err(); err != nil {
		return err
	}
	if len(want) > 0 {
		return fmt.Errorf("%w，缺少 %v", ErrConsumerDrift, slices.Sorted(maps.Keys(want)))
	}
	return nil
}
