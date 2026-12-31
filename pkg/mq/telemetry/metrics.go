package telemetry

import (
	"errors"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
)

const subsystem = "telemetry"

// Metrics 汇总遥测日志的指标，全名为 iot_telemetry_<名称>。标签只含读者、日志类别与分区，不含租户、设备和 mid。
type Metrics struct {
	frameRecords, frameBytes *prometheus.HistogramVec
	lagFrames, lagSeconds    *prometheus.GaugeVec
	held                     *prometheus.GaugeVec
	conflicts                *prometheus.CounterVec
	diverted, exhausted      *prometheus.CounterVec
	gaps                     *prometheus.CounterVec
	openRecords, openAge     *prometheus.GaugeVec
	buffer                   *prometheus.GaugeVec
	trimmed                  prometheus.Gauge
	stalled                  *prometheus.GaugeVec
}

// NewMetrics 创建并注册指标，重复创建时复用已有收集器。reg 为 nil 时只创建不注册。
func NewMetrics(reg prometheus.Registerer) *Metrics {
	gauge := func(name, help string, labels ...string) *prometheus.GaugeVec {
		return prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: name, Help: help,
		}, labels)
	}
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: name, Help: help,
		}, labels)
	}
	histogram := func(name, help string, buckets []float64) *prometheus.HistogramVec {
		return prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: name, Help: help, Buckets: buckets,
		}, []string{"writer"})
	}
	m := &Metrics{
		frameRecords: histogram("frame_records", "每帧的上报条数。", prometheus.ExponentialBuckets(1, 2, 11)),
		frameBytes:   histogram("frame_bytes", "每帧压缩后的字节数。", prometheus.ExponentialBuckets(256, 4, 7)),
		lagFrames:    gauge("reader_lag_frames", "读者尚未处理的帧数。", "reader", "partition"),
		lagSeconds:   gauge("reader_lag_seconds", "读者正在处理的帧距写入的时长，没有积压时为 0。", "reader", "partition"),
		held:         gauge("partition_held", "本副本是否持有分区。", "reader", "partition"),
		stalled: gauge("partition_stalled", "本副本持有的分区是否因身份矛盾或依赖故障停止前进。",
			"reader", "partition"),
		conflicts:   counter("commit_conflicts_total", "写入标准化日志时末尾序号不符的次数。", "partition"),
		diverted:    counter("diverted_total", "转存到重试流的记录数。", "reader"),
		exhausted:   counter("exhausted_total", "用尽重试次数后转入死信的记录数。", "reader"),
		gaps:        counter("gaps_total", "确认丢失的帧数。", "reader"),
		openRecords: gauge("open_records", "没有结论的未决数。", "reader"),
		openAge:     gauge("open_oldest_seconds", "最早一条未决的时长。", "reader"),
		buffer:      gauge("buffer_seconds", "剩余容量按当前写入速率可以维持的秒数。", "kind", "partition"),
		trimmed: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "last_trim_timestamp_seconds",
			Help: "最近一次完整裁剪检查的时间。",
		}),
	}
	m.frameRecords = register(reg, m.frameRecords)
	m.frameBytes = register(reg, m.frameBytes)
	for _, v := range []**prometheus.GaugeVec{
		&m.lagFrames, &m.lagSeconds, &m.held, &m.stalled, &m.openRecords, &m.openAge, &m.buffer,
	} {
		*v = register(reg, *v)
	}
	for _, v := range []**prometheus.CounterVec{&m.conflicts, &m.diverted, &m.exhausted, &m.gaps} {
		*v = register(reg, *v)
	}
	m.trimmed = register(reg, m.trimmed)
	return m
}

func register[T prometheus.Collector](reg prometheus.Registerer, c T) T {
	if reg == nil {
		return c
	}
	if err := reg.Register(c); err != nil {
		if exists, ok := errors.AsType[prometheus.AlreadyRegisteredError](err); ok {
			if old, ok := exists.ExistingCollector.(T); ok {
				return old
			}
		}
		panic(err)
	}
	return c
}

// Frame 记录一帧的条数与压缩后的字节数。
func (m *Metrics) Frame(writer string, records, bytes int) {
	m.frameRecords.WithLabelValues(writer).Observe(float64(records))
	m.frameBytes.WithLabelValues(writer).Observe(float64(bytes))
}

// Open 更新一个读者的未决数和最早一条的时长，没有未决时 oldest 为零值。
func (m *Metrics) Open(reader string, count int64, oldest, now time.Time) {
	age := 0.0
	if !oldest.IsZero() {
		age = max(0, now.Sub(oldest).Seconds())
	}
	m.openRecords.WithLabelValues(reader).Set(float64(count))
	m.openAge.WithLabelValues(reader).Set(age)
}

// WriterName 是处理器在归属、停止前进和帧指标中使用的名称。
const WriterName = "processor"

// Held 记录本副本是否持有处理器分区。
func (m *Metrics) Held(p int, on bool) {
	m.held.WithLabelValues(WriterName, strconv.Itoa(p)).Set(flag(on))
	if !on {
		m.Stalled(p, false)
		// 分区由其他副本接管后，本副本不能继续报告旧的落后量。
		m.lagFrames.DeleteLabelValues(WriterName, strconv.Itoa(p))
		m.lagSeconds.DeleteLabelValues(WriterName, strconv.Itoa(p))
	}
}

// Stalled 记录处理器分区是否因依赖故障或身份矛盾停止前进。
func (m *Metrics) Stalled(p int, on bool) {
	m.stalled.WithLabelValues(WriterName, strconv.Itoa(p)).Set(flag(on))
}

// Lag 记录处理器在一个分区上尚未处理的原始帧数，以及正在处理的帧距写入的时长。没有积压时两者都为 0。
func (m *Metrics) Lag(p int, frames uint64, age time.Duration) {
	if frames == 0 {
		age = 0
	}
	label := []string{WriterName, strconv.Itoa(p)}
	m.lagFrames.WithLabelValues(label...).Set(float64(frames))
	m.lagSeconds.WithLabelValues(label...).Set(max(0, age.Seconds()))
}

// Conflict 记录一次末尾序号不符。
func (m *Metrics) Conflict(p int) { m.conflicts.WithLabelValues(strconv.Itoa(p)).Inc() }

func flag(on bool) float64 {
	if on {
		return 1
	}
	return 0
}
