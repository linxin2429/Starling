package data

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 导入导出任务（T5）的业务指标（设计第 15 节）：任务结果、耗时与写入 iot-exports 的结果文件字节数。标签有界，预置固定组合。

// 预置的标签取值。
var (
	taskKinds   = []string{string(biz.TaskKindImport), string(biz.TaskKindExport)}
	taskResults = []string{string(biz.TaskSucceeded), string(biz.TaskFailed), string(biz.TaskCanceled)}
	// taskDurationBuckets 覆盖秒级的小任务到 stuck_after（1 小时）。
	taskDurationBuckets = []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800, 3600}
)

// TaskMetrics 是任务指标。方法对 nil 接收者安全。
type TaskMetrics struct {
	tasks     *prometheus.CounterVec
	duration  *prometheus.HistogramVec
	fileBytes *prometheus.CounterVec
}

// NewTaskMetrics 创建并注册任务指标（reg 为 nil 时只创建不注册），预置 {kind,result} 的全部组合与两类任务各自的文件。
func NewTaskMetrics(reg prometheus.Registerer) (*TaskMetrics, error) {
	m := &TaskMetrics{
		tasks: newCounterVec("tasks_total", "结束的导入导出任务数，kind 为 import / export，result 为 succeeded / failed / canceled。",
			"kind", "result"),
		duration: newHistogramVec("task_duration_seconds", "导入导出任务从开始到结束的耗时（秒）。", taskDurationBuckets,
			"kind"),
		fileBytes: newCounterVec("task_file_bytes_total",
			"写入 iot-exports 的结果文件字节数，kind 为 import / export，file 为 failures / result / devices。", "kind", "file"),
	}
	if err := registerCollectors(reg, m.tasks, m.duration, m.fileBytes); err != nil {
		return nil, err
	}
	preinit(m.tasks, taskKinds, taskResults)
	preinit(m.fileBytes, []string{string(biz.TaskKindImport)},
		[]string{string(biz.TaskFileFailures), string(biz.TaskFileResult)})
	preinit(m.fileBytes, []string{string(biz.TaskKindExport)}, []string{string(biz.TaskFileDevices)})
	return m, nil
}

// Finished 记录一个进入终态的任务（排队中直接结束的任务没有开始时间，不记录耗时）。
func (m *TaskMetrics) Finished(kind, result string, start, end *time.Time) {
	if m == nil {
		return
	}
	m.tasks.WithLabelValues(kind, result).Inc()
	if start != nil && end != nil {
		m.duration.WithLabelValues(kind).Observe(max(end.Sub(*start).Seconds(), 0))
	}
}

// FileBytes 记录写入的结果文件字节数。
func (m *TaskMetrics) FileBytes(kind, file string, n int64) {
	if m != nil && n > 0 {
		m.fileBytes.WithLabelValues(kind, file).Add(float64(n))
	}
}
