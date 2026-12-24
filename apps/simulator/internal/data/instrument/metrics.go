// Package instrument 将运行时指标接入 app 的专属注册表。
package instrument

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
)

// Metrics 仅使用经过场景校验的分组名和固定枚举作标签。
type Metrics struct {
	online, queue                                                *prometheus.GaugeVec
	connects, disconnects, uplinks, resends, downlinks, commands *prometheus.CounterVec
	commit, reply                                                *prometheus.HistogramVec
	lag                                                          prometheus.Histogram
}

// New 在给定注册表中安装模拟器指标。
func New(reg prometheus.Registerer) *Metrics {
	const ns = "iot_simulator_"
	gauge := func(name, help string) *prometheus.GaugeVec {
		return prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: ns + name, Help: help}, []string{"group"})
	}
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Name: ns + name, Help: help}, labels)
	}
	hist := func(name, help string, buckets []float64) *prometheus.HistogramVec {
		return prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: ns + name, Help: help, Buckets: buckets},
			[]string{"group"})
	}
	m := &Metrics{
		online:      gauge("connections", "当前在线设备数"),
		queue:       gauge("outbox_messages", "SDK 未完成的上行报文数"),
		connects:    counter("connects_total", "连接尝试", "group", "result"),
		disconnects: counter("disconnects_total", "连接关闭", "group", "by"),
		uplinks:     counter("uplink_messages_total", "上行最终结果", "group", "kind", "result"),
		resends:     counter("uplink_resends_total", "上行重发", "cause"),
		downlinks:   counter("downlink_messages_total", "下行处理结果", "group", "result"),
		commands:    counter("commands_total", "北向下发结果", "kind", "result"),
		commit:      hist("uplink_commit_duration_seconds", "写出到 PUBACK 耗时", metrics.DurationBuckets),
		reply: hist("uplink_reply_duration_seconds", "写出到应答耗时",
			[]float64{
				.001, .0025, .005, .01, .02, .05, .1, .2, .4, .6, .8, .9, .95,
				1, 1.05, 1.1, 1.2, 1.5, 2, 3, 5, 10, 30, 60,
			}),
		lag: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: ns + "schedule_lag_seconds", Help: "时间片调度延迟",
			Buckets: []float64{.0001, .0005, .001, .002, .005, .01, .02, .05, .08, .1, .2, .5, 1, 2, 5},
		}),
	}
	reg.MustRegister(m.online, m.queue, m.connects, m.disconnects, m.uplinks, m.resends, m.downlinks,
		m.commands, m.commit, m.reply, m.lag)
	return m
}

// Connect 记录单次连接尝试。
func (m *Metrics) Connect(group, result string) { m.connects.WithLabelValues(group, result).Inc() }

// Online 累计在线数变动。
func (m *Metrics) Online(group string, delta int) {
	m.online.WithLabelValues(group).Add(float64(delta))
}

// Disconnect 记录连接关闭原因。
func (m *Metrics) Disconnect(group, by string) { m.disconnects.WithLabelValues(group, by).Inc() }

// Queue 累计待发队列深度变动。
func (m *Metrics) Queue(group string, delta int) { m.queue.WithLabelValues(group).Add(float64(delta)) }

// Uplink 记录上行最终结果。
func (m *Metrics) Uplink(group, kind, result string) {
	m.uplinks.WithLabelValues(group, kind, result).Inc()
}

// Resend 区分 SDK 重发与场景主动重发。
func (m *Metrics) Resend(cause string, count int) {
	m.resends.WithLabelValues(cause).Add(float64(count))
}

// Commit 记录写出到 PUBACK 的时间。
func (m *Metrics) Commit(group string, d time.Duration) {
	m.commit.WithLabelValues(group).Observe(d.Seconds())
}

// Reply 记录应用应答时延。
func (m *Metrics) Reply(group string, d time.Duration) {
	m.reply.WithLabelValues(group).Observe(d.Seconds())
}

// Lag 记录时间片调度延迟。
func (m *Metrics) Lag(d time.Duration) { m.lag.Observe(d.Seconds()) }

// Downlink 记录 SDK 的下行执行状态。
func (m *Metrics) Downlink(group, result string) { m.downlinks.WithLabelValues(group, result).Inc() }

// Command 记录北向下发结果。
func (m *Metrics) Command(kind, result string) { m.commands.WithLabelValues(kind, result).Inc() }
