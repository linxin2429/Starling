package db

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/metrics"
)

// 分区维护的默认值与约束（PG-59、PG-60）。
const (
	// DefaultPremakeMonths 为默认预建的未来月份数（不含当前月）。
	DefaultPremakeMonths = 3
	// maxPremakeMonths 为预建月份数上限，防止误配置建出大量空分区。
	maxPremakeMonths = 24
	// partitionSuffixLayout 为分区名后缀的时间格式（<表>_pYYYYMM）。
	partitionSuffixLayout = "200601"
	// boundLayout 为分区边界字面量的时间格式（UTC 月初）。
	boundLayout = "2006-01-02 15:04:05+00"
)

// PartitionSpec 描述一张按月 RANGE 分区的表。父表须已由迁移创建（PARTITION BY RANGE (<时间列>)），
// 分区键为 timestamptz。partman 不创建 DEFAULT 分区（PG-59）。
type PartitionSpec struct {
	// Table 为分区父表，可带 schema 前缀（如 audit_log 或 public.audit_log）。
	Table string
	// PremakeMonths 为预建的未来月份数（不含当前月），取值 3～24，0 表示默认值 3。
	PremakeMonths int
	// Retention 为保留期：分区上界早于「当前时间 − 保留期」时先 DETACH 再 DROP；0 表示永久保留。
	Retention time.Duration
	// RLS 非 nil 时，新建分区同步启用与父表相同形态的 RLS 策略：直接访问分区时同样受租户隔离约束。
	RLS *RLSOptions
	// BeforeDetach 在开始分离前按 UTC 左闭右开分区范围复核依赖。返回 false 时保持挂载至下一轮，
	// 返回错误时还会报告维护失败。调用方应确保已到期分区不可能再产生依赖。已分离或待 FINALIZE
	// 的分区已不保证可经父表读取，只执行原有的 BeforeDrop。
	BeforeDetach func(ctx context.Context, start, end time.Time) (bool, error)
	// BeforeDrop 在删除已分离的分区前调用（例如导出到 S3 iot-archive）；返回错误时保留该分区，下一轮重试。
	BeforeDrop func(ctx context.Context, partition string) error
	// Grants 为新建分区时在同一请求中执行的权限语句（N-3）。新分区经默认权限获得 DML，直接对分区执行的
	// UPDATE / DELETE 不受父表 REVOKE 约束；只追加的表（审计、登录日志）在此撤销应用账号的 UPDATE、DELETE、TRUNCATE。
	Grants []PartitionGrant
}

// PartitionGrant 是对新建分区执行的一条 GRANT 或 REVOKE。
type PartitionGrant struct {
	// Revoke 为 true 时生成 REVOKE … FROM，否则 GRANT … TO。
	Revoke bool
	// Privileges 为表权限：SELECT、INSERT、UPDATE、DELETE、TRUNCATE、REFERENCES、TRIGGER（大小写不敏感）。
	Privileges []string
	// Role 为角色名（小写标识符）。
	Role string
}

// tablePrivileges 是 PartitionGrant 允许的表权限。
var tablePrivileges = []string{"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"}

// sql 生成对 table 的权限语句；权限或角色非法时返回错误。
func (g PartitionGrant) sql(table string) (string, error) {
	if err := ValidateIdentifier(g.Role); err != nil {
		return "", err
	}
	if len(g.Privileges) == 0 {
		return "", errors.New("db: 分区权限语句至少需要一项权限")
	}
	privs := make([]string, 0, len(g.Privileges))
	for _, p := range g.Privileges {
		up := strings.ToUpper(strings.TrimSpace(p))
		if !slices.Contains(tablePrivileges, up) {
			return "", fmt.Errorf("db: 不支持的表权限 %q", p)
		}
		privs = append(privs, up)
	}
	if g.Revoke {
		return fmt.Sprintf("REVOKE %s ON %s FROM %s;\n", strings.Join(privs, ", "), table, g.Role), nil
	}
	return fmt.Sprintf("GRANT %s ON %s TO %s;\n", strings.Join(privs, ", "), table, g.Role), nil
}

// TableReport 是单张表一轮维护的结果。
type TableReport struct {
	// Table 为父表名。
	Table string
	// Created 为本轮新建的分区。
	Created []string
	// Dropped 为本轮删除的分区。
	Dropped []string
	// FuturePartitions 为维护后已挂载的未来分区数（不含当前月），少于 2 时应告警（PG-59）。
	FuturePartitions int
}

// Partman 维护按月分区：预建当前月及未来分区、分离并删除过期分区。
//
// 创建与分离分区需要父表 owner 权限，因此 Partman 应使用迁移账号的连接（直连主库），
// 通常在 migrate 子命令末尾调用一次 Maintain，并由 Maintainer 组件周期性运行。
type Partman struct {
	db      *DB
	clock   clock.Clock
	specs   []PartitionSpec
	metrics *partmanMetrics
}

// PartmanOption 定制 Partman。
type PartmanOption func(*Partman)

// WithPartmanClock 注入时钟（测试用）。
func WithPartmanClock(c clock.Clock) PartmanOption { return func(p *Partman) { p.clock = c } }

// NewPartman 创建分区维护器。db 通常为以迁移账号打开的 *DB（不在事务中调用，DETACH CONCURRENTLY 不能在事务块内执行）。
func NewPartman(db *DB, specs []PartitionSpec, opts ...PartmanOption) (*Partman, error) {
	if db == nil {
		return nil, errors.New("db: partman 需要数据库连接")
	}
	if len(specs) == 0 {
		return nil, errors.New("db: partman 至少需要一张分区表")
	}
	p := &Partman{db: db, clock: clock.Real(), metrics: newPartmanMetrics()}
	for _, o := range opts {
		o(p)
	}
	seen := make(map[string]bool, len(specs))
	for _, s := range specs {
		if _, _, err := splitTable(s.Table); err != nil {
			return nil, err
		}
		if seen[s.Table] {
			return nil, fmt.Errorf("db: partman 分区表重复：%s", s.Table)
		}
		seen[s.Table] = true
		if s.PremakeMonths == 0 {
			s.PremakeMonths = DefaultPremakeMonths
		}
		if s.PremakeMonths < DefaultPremakeMonths || s.PremakeMonths > maxPremakeMonths {
			return nil, fmt.Errorf("db: %s 的 premake_months 取值 %d～%d", s.Table, DefaultPremakeMonths, maxPremakeMonths)
		}
		if s.Retention < 0 {
			return nil, fmt.Errorf("db: %s 的 retention 不能为负", s.Table)
		}
		for _, g := range s.Grants {
			if _, err := g.sql(s.Table); err != nil {
				return nil, fmt.Errorf("db: %s 的分区权限: %w", s.Table, err)
			}
		}
		p.specs = append(p.specs, s)
	}
	return p, nil
}

// Register 把 partman 指标注册到 reg。
func (p *Partman) Register(reg prometheus.Registerer) error {
	if err := registerAll(reg, p.metrics.runs, p.metrics.created, p.metrics.dropped, p.metrics.future); err != nil {
		return fmt.Errorf("db: 注册 partman 指标: %w", err)
	}
	return nil
}

// Maintain 对全部分区表执行一轮维护；单表失败不影响其他表，返回全部错误的合集。
func (p *Partman) Maintain(ctx context.Context) ([]TableReport, error) {
	reports := make([]TableReport, 0, len(p.specs))
	var errs []error
	for _, s := range p.specs {
		rep, err := p.maintainTable(ctx, s)
		reports = append(reports, rep)
		result := "ok"
		if err != nil {
			result = "error"
			errs = append(errs, fmt.Errorf("db: 维护分区表 %s: %w", s.Table, err))
		}
		p.metrics.runs.WithLabelValues(s.Table, result).Inc()
	}
	return reports, errors.Join(errs...)
}

// partition 是一个已存在的分区（或已分离但尚未删除的分区表）。
type partition struct {
	name          string
	month         time.Time
	attached      bool
	detachPending bool
}

func (p *Partman) maintainTable(ctx context.Context, s PartitionSpec) (TableReport, error) {
	rep := TableReport{Table: s.Table}
	schema, table, _ := splitTable(s.Table) // 已在 NewPartman 中校验
	parts, err := p.list(ctx, schema, table, s.Table)
	if err != nil {
		return rep, err
	}
	now := p.clock.Now().UTC()
	cur := monthStart(now)
	parts, errs := p.premake(ctx, s, schema, table, cur, parts, &rep)
	if s.Retention > 0 {
		errs = append(errs, p.expire(ctx, s, schema, now.Add(-s.Retention), parts, &rep)...)
	}
	for _, pt := range parts {
		if pt.attached && pt.month.After(cur) && !slices.Contains(rep.Dropped, pt.name) {
			rep.FuturePartitions++
		}
	}
	p.metrics.future.WithLabelValues(s.Table).Set(float64(rep.FuturePartitions))
	return rep, errors.Join(errs...)
}

// premake 创建当前月及未来 PremakeMonths 个月中缺失的分区，返回补充后的分区列表。
func (p *Partman) premake(
	ctx context.Context, s PartitionSpec, schema, table string, cur time.Time, parts []partition, rep *TableReport,
) ([]partition, []error) {
	exists := make(map[string]bool, len(parts))
	for _, pt := range parts {
		exists[pt.name] = true
	}
	var errs []error
	for i := 0; i <= s.PremakeMonths; i++ {
		month := cur.AddDate(0, i, 0)
		name := partitionName(table, month)
		if exists[name] {
			continue
		}
		created, err := p.create(ctx, s, schema, name, month)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if created {
			rep.Created = append(rep.Created, name)
			p.metrics.created.WithLabelValues(s.Table).Inc()
		}
		parts = append(parts, partition{name: name, month: month, attached: true})
	}
	return parts, errs
}

// expire 删除上界不晚于 cutoff 的分区（PG-60）。
func (p *Partman) expire(
	ctx context.Context, s PartitionSpec, schema string, cutoff time.Time, parts []partition, rep *TableReport,
) []error {
	var errs []error
	for _, pt := range parts {
		if pt.month.AddDate(0, 1, 0).After(cutoff) {
			continue
		}
		if s.BeforeDetach != nil && pt.attached && !pt.detachPending {
			ready, err := s.BeforeDetach(ctx, pt.month, pt.month.AddDate(0, 1, 0))
			if err != nil {
				errs = append(errs, fmt.Errorf("分离分区 %s 前复核依赖: %w", pt.name, err))
				continue
			}
			if !ready {
				continue
			}
		}
		if err := p.drop(ctx, s, schema, pt); err != nil {
			errs = append(errs, err)
			continue
		}
		rep.Dropped = append(rep.Dropped, pt.name)
		p.metrics.dropped.WithLabelValues(s.Table).Inc()
	}
	return errs
}

// listPartitionsSQL 列出命名符合 <表>_pYYYYMM 的分区与已分离的残留分区表。
// 参数依次为：父表（可带 schema）、schema（空串表示 current_schema()）、分区名模式。
const listPartitionsSQL = `SELECT c.relname, i.inhrelid IS NOT NULL AS attached, COALESCE(i.inhdetachpending, false)
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_catalog.pg_inherits i ON i.inhrelid = c.oid AND i.inhparent = CAST(? AS regclass)
WHERE n.nspname = COALESCE(NULLIF(?, ''), current_schema())
  AND c.relkind IN ('r', 'p')
  AND c.relname ~ ?
ORDER BY c.relname`

func (p *Partman) list(ctx context.Context, schema, table, qualified string) ([]partition, error) {
	rows, err := p.db.Conn(ctx).Raw(listPartitionsSQL, qualified, schema, "^"+table+`_p[0-9]{6}$`).Rows()
	if err != nil {
		return nil, fmt.Errorf("列出分区: %w", MapError(err))
	}
	defer rows.Close()
	var parts []partition
	for rows.Next() {
		var pt partition
		if err := rows.Scan(&pt.name, &pt.attached, &pt.detachPending); err != nil {
			return nil, fmt.Errorf("读取分区: %w", err)
		}
		month, err := time.Parse(partitionSuffixLayout, strings.TrimPrefix(pt.name, table+"_p"))
		if err != nil {
			continue // 名称形如 _p999999 但不是合法月份，不属于 partman 管理
		}
		pt.month = month.UTC()
		parts = append(parts, pt)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("列出分区: %w", MapError(err))
	}
	return parts, nil
}

// create 创建一个月分区（及其 RLS 策略与权限语句），在同一条多语句请求中原子执行。
// 分区已被其他实例创建时返回 created=false 且不报错。
func (p *Partman) create(ctx context.Context, s PartitionSpec, schema, name string, month time.Time) (bool, error) {
	qualified := qualify(schema, name)
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE %s PARTITION OF %s FOR VALUES FROM ('%s') TO ('%s');\n",
		qualified, s.Table, month.Format(boundLayout), month.AddDate(0, 1, 0).Format(boundLayout))
	if s.RLS != nil {
		rls, err := EnableRLS(qualified, *s.RLS)
		if err != nil {
			return false, err
		}
		b.WriteString(rls)
	}
	for _, g := range s.Grants {
		stmt, err := g.sql(qualified)
		if err != nil {
			return false, err
		}
		b.WriteString(stmt)
	}
	// 无参数的 Exec 走简单查询协议：多条语句在同一个隐式事务中执行。
	if err := p.db.Conn(ctx).Exec(b.String()).Error; err != nil {
		if SQLState(err) == SQLStateDuplicateTable {
			return false, nil
		}
		return false, fmt.Errorf("创建分区 %s: %w", name, MapError(err))
	}
	return true, nil
}

// drop 分离（如仍挂载）并删除过期分区（PG-60）。
func (p *Partman) drop(ctx context.Context, s PartitionSpec, schema string, pt partition) error {
	qualified := qualify(schema, pt.name)
	if pt.attached {
		mode := "CONCURRENTLY"
		if pt.detachPending {
			mode = "FINALIZE" // 上次 DETACH CONCURRENTLY 被中断，需要完成分离
		}
		stmt := fmt.Sprintf("ALTER TABLE %s DETACH PARTITION %s %s", s.Table, qualified, mode)
		if err := p.db.Conn(ctx).Exec(stmt).Error; err != nil {
			return fmt.Errorf("分离分区 %s: %w", pt.name, MapError(err))
		}
	}
	if s.BeforeDrop != nil {
		if err := s.BeforeDrop(ctx, qualified); err != nil {
			return fmt.Errorf("删除分区 %s 前的回调失败（已分离，下一轮重试）: %w", pt.name, err)
		}
	}
	if err := p.db.Conn(ctx).Exec("DROP TABLE IF EXISTS " + qualified).Error; err != nil {
		return fmt.Errorf("删除分区 %s: %w", pt.name, MapError(err))
	}
	return nil
}

// partitionName 返回月分区名 <表>_pYYYYMM（PG-58）。
func partitionName(table string, month time.Time) string {
	return table + "_p" + month.UTC().Format(partitionSuffixLayout)
}

// PartitionName 返回 t 所在月份的分区名（UTC），table 不含 schema。
func PartitionName(table string, t time.Time) string {
	return partitionName(table, monthStart(t))
}

// monthStart 返回 t 所在月份的 UTC 月初。
func monthStart(t time.Time) time.Time {
	u := t.UTC()
	return time.Date(u.Year(), u.Month(), 1, 0, 0, 0, 0, time.UTC)
}

func qualify(schema, name string) string {
	if schema == "" {
		return name
	}
	return schema + "." + name
}

// partmanMetrics 是 iot_db_partman_* 指标，标签 table 为分区父表（数量有限）。
type partmanMetrics struct {
	runs    *prometheus.CounterVec
	created *prometheus.CounterVec
	dropped *prometheus.CounterVec
	future  *prometheus.GaugeVec
}

func newPartmanMetrics() *partmanMetrics {
	return &partmanMetrics{
		runs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "partman_runs_total",
			Help: "分区维护轮次，result 为 ok 或 error。",
		}, []string{"table", "result"}),
		created: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "partman_created_total",
			Help: "partman 新建的分区数。",
		}, []string{"table"}),
		dropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "partman_dropped_total",
			Help: "partman 删除的过期分区数。",
		}, []string{"table"}),
		future: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Subsystem: subsystem, Name: "partman_future_partitions",
			Help: "已挂载的未来分区数（不含当前月），少于 2 时告警（PG-59）。",
		}, []string{"table"}),
	}
}

// Maintainer 是周期运行 Partman 的长期组件，实现 app.Component（Name / Run）。
type Maintainer struct {
	pm       *Partman
	interval time.Duration
	logger   *slog.Logger
	isLeader func(ctx context.Context) bool
}

// MaintainerOption 定制 Maintainer。
type MaintainerOption func(*Maintainer)

// WithLeaderCheck 指定选主判断（由 pkg/leader 提供）：返回 false 的实例跳过本轮维护，
// 避免多个实例同时执行 DDL。未指定时每个实例都执行（DDL 本身幂等，并发冲突在下一轮自愈）。
func WithLeaderCheck(fn func(ctx context.Context) bool) MaintainerOption {
	return func(m *Maintainer) { m.isLeader = fn }
}

// NewMaintainer 创建维护组件：启动时立即维护一次，之后每隔 interval 维护一次。
// 维护失败只记录日志与指标，不会导致进程退出。
func NewMaintainer(
	pm *Partman, interval time.Duration, logger *slog.Logger, opts ...MaintainerOption,
) (*Maintainer, error) {
	if pm == nil || logger == nil {
		return nil, errors.New("db: partman 与 logger 不能为空")
	}
	if interval <= 0 {
		return nil, errors.New("db: partman 维护周期必须大于 0")
	}
	m := &Maintainer{pm: pm, interval: interval, logger: logger}
	for _, o := range opts {
		o(m)
	}
	return m, nil
}

// Name 实现 app.Component。
func (m *Maintainer) Name() string { return "db-partman" }

// Run 实现 app.Component：阻塞运行直到 ctx 取消。
func (m *Maintainer) Run(ctx context.Context) error {
	t := m.pm.clock.NewTicker(m.interval)
	defer t.Stop()
	m.runOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C():
			m.runOnce(ctx)
		}
	}
}

func (m *Maintainer) runOnce(ctx context.Context) {
	if m.isLeader != nil && !m.isLeader(ctx) {
		return
	}
	reports, err := m.pm.Maintain(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return // 正在退出
		}
		m.logger.ErrorContext(ctx, "分区维护失败", log.Err(err))
	}
	for _, r := range reports {
		if len(r.Created) > 0 || len(r.Dropped) > 0 {
			m.logger.InfoContext(ctx, "分区维护完成", "table", r.Table, "created", r.Created,
				"dropped", r.Dropped, "future_partitions", r.FuturePartitions)
		}
	}
}
