package tdx

import (
	"errors"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/metrics"
)

const subsystem = "tdx"

// clientMetrics 是 TD-62 规定的应用侧指标。标签只用低基数取值：
// db 为库名（档位库数量有限），stable_kind 为超级表类别（prop、event 等），禁止使用 prop_{pid} 实际表名。
type clientMetrics struct {
	writeDuration *prometheus.HistogramVec
	writeRows     *prometheus.CounterVec
	writeErrors   *prometheus.CounterVec
	batchRows     *prometheus.HistogramVec
	queryDuration *prometheus.HistogramVec
	schemaDDL     *prometheus.CounterVec
	stmtCache     *prometheus.CounterVec
	stmtPrepare   *prometheus.CounterVec
}

func newClientMetrics(reg prometheus.Registerer) (*clientMetrics, error) {
	m := &clientMetrics{
		writeDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "write_duration_seconds",
			Help:    "单批写入 TDengine 的耗时（含重试；成功与失败的批次都计入，全部行被过滤的批次不计）。",
			Buckets: metrics.DurationBuckets,
		}, []string{"db", "stable_kind"}),
		writeRows: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "write_rows_total",
			Help: "成功写入 TDengine 的行数。",
		}, []string{"db", "stable_kind"}),
		writeErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "write_errors_total",
			Help: "写入 TDengine 失败的次数，kind 取 transient、schema、invalid、expired、canceled、internal；" +
				"invalid、expired 按行计，其余按批计（重试成功的瞬时错误不计）。",
		}, []string{"db", "kind"}),
		batchRows: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "batch_rows",
			Help:    "每批写入的行数。",
			Buckets: []float64{1, 10, 50, 100, 250, 500, 1000, 2500, 5000, 10000},
		}, []string{"stable_kind"}),
		queryDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "query_duration_seconds",
			Help:    "TDengine 查询耗时（含结果读取），query_kind 取 raw、agg、state、interp、meta。",
			Buckets: metrics.DurationBuckets,
		}, []string{"query_kind"}),
		stmtCache: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "stmt_cache_total",
			Help: "STMT2 写入语句缓存查找次数，result 取 hit、miss。",
		}, []string{"db", "result"}),
		stmtPrepare: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "stmt_prepare_total",
			Help: "STMT2 prepare 次数，reason 取 miss、refresh。",
		}, []string{"db", "reason"}),
		schemaDDL: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "schema_ddl_total",
			Help: "执行 DDL 的次数，op 取 create、add_column、modify_column、drop，result 取 ok、error。",
		}, []string{"op", "result"}),
	}
	if reg == nil {
		return m, nil
	}
	for _, c := range []prometheus.Collector{
		m.writeDuration, m.writeRows, m.writeErrors, m.batchRows, m.queryDuration, m.schemaDDL,
		m.stmtCache, m.stmtPrepare,
	} {
		if err := register(reg, c); err != nil {
			return nil, err
		}
	}
	return m, nil
}

// register 注册指标；同一注册表上重复创建客户端时复用已注册的指标会导致计数分裂，因此直接报错。
func register(reg prometheus.Registerer, c prometheus.Collector) error {
	if err := reg.Register(c); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			return fmt.Errorf("tdx: 指标已注册，同一注册表只能创建一个 tdx 客户端: %w", err)
		}
		return fmt.Errorf("tdx: 注册指标失败: %w", err)
	}
	return nil
}

// ddlResult 返回 DDL 指标的 result 标签值。
func ddlResult(err error) string {
	if err != nil {
		return "error"
	}
	return "ok"
}
