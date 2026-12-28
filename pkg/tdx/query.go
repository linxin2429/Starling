package tdx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/metrics"
)

// QueryKind 是查询类别，作为 iot_tdx_query_duration_seconds 的 query_kind 标签（TD-62）。
type QueryKind string

// 查询类别。
const (
	QueryRaw    QueryKind = "raw"
	QueryAgg    QueryKind = "agg"
	QueryState  QueryKind = "state"
	QueryInterp QueryKind = "interp"
	// QueryMeta 是本包内部的元数据查询（DESCRIBE、information_schema）。
	QueryMeta QueryKind = "meta"
)

// 标签列名（TD-21）。
const (
	TagTenantID = "tenant_id"
	TagDeviceID = "device_id"
)

// AggFunc 是允许在查询中使用的聚合 / 选择函数（白名单）。
type AggFunc string

// 允许的函数。
const (
	AggAvg     AggFunc = "AVG"
	AggMax     AggFunc = "MAX"
	AggMin     AggFunc = "MIN"
	AggSum     AggFunc = "SUM"
	AggCount   AggFunc = "COUNT"
	AggFirst   AggFunc = "FIRST"
	AggLast    AggFunc = "LAST"
	AggLastRow AggFunc = "LAST_ROW"
	AggSpread  AggFunc = "SPREAD"
	AggTWA     AggFunc = "TWA"
	AggStddev  AggFunc = "STDDEV"
)

var aggFuncs = map[AggFunc]bool{
	AggAvg: true, AggMax: true, AggMin: true, AggSum: true, AggCount: true, AggFirst: true,
	AggLast: true, AggLastRow: true, AggSpread: true, AggTWA: true, AggStddev: true,
}

// Fill 是窗口无数据时的填充方式。
type Fill string

// 填充方式。
const (
	FillNone   Fill = "NONE"
	FillNull   Fill = "NULL"
	FillPrev   Fill = "PREV"
	FillNext   Fill = "NEXT"
	FillLinear Fill = "LINEAR"
)

var fills = map[Fill]bool{FillNone: true, FillNull: true, FillPrev: true, FillNext: true, FillLinear: true}

// Order 是 ts 排序方向。
type Order int

// 排序方向；原始数据默认按 ts 倒序（TD-43）。
const (
	OrderDesc Order = iota
	OrderAsc
)

// Op 是过滤条件的比较运算符。
type Op string

// 比较运算符。
const (
	OpEq Op = "="
	OpNe Op = "!="
	OpLt Op = "<"
	OpLe Op = "<="
	OpGt Op = ">"
	OpGe Op = ">="
)

var ops = map[Op]bool{OpEq: true, OpNe: true, OpLt: true, OpLe: true, OpGt: true, OpGe: true}

// Expr 是 SELECT 列表中的一项，只能由本包的构造函数生成，从而杜绝客户端传入的表达式（TD-41）。
type Expr struct {
	sql   string
	agg   bool
	inter bool
	err   error
}

// Col 返回列引用。
func Col(name string) Expr {
	return Expr{sql: quoteIdent(name), err: ValidateIdent(name)}
}

// Agg 返回聚合 / 选择函数，例如 Agg(AggAvg, "c_temperature") 生成 AVG(`c_temperature`)。
// COUNT 的 col 为空时生成 COUNT(*)。
func Agg(fn AggFunc, col string) Expr {
	if !aggFuncs[fn] {
		return Expr{err: ErrInvalidQuery.WithMessage("不允许的函数").WithMetadata("func", truncate(string(fn), 20))}
	}
	if fn == AggCount && col == "" {
		return Expr{sql: "COUNT(*)", agg: true}
	}
	return Expr{sql: string(fn) + "(" + quoteIdent(col) + ")", agg: true, err: ValidateIdent(col)}
}

// LastWithTime 选择列的最后一个非空值与该值的采样时间，timeAlias 是采样时间的别名（TD-59）。
// 每列独立取时，避免多列分别上报时误用整表的最新时间。
func LastWithTime(col, timeAlias string) []Expr {
	last := Agg(AggLast, col)
	alias := Col(TSColumn).As(timeAlias)
	return []Expr{last, {
		sql: "COLS(" + last.sql + ", " + alias.sql + ")",
		agg: true,
		err: errors.Join(last.err, alias.err),
	}}
}

// SumDouble 按双精度累加列值，避免 BIGINT 直接求和溢出且无报错。超过 2^53 时整数和可能失去精度。
func SumDouble(col string) Expr {
	return Expr{sql: "SUM(CAST(" + quoteIdent(col) + " AS DOUBLE))", agg: true, err: ValidateIdent(col)}
}

// Elapsed 返回 ELAPSED(ts, unit)，用于计算状态持续时长（TD-46）。
func Elapsed(unit time.Duration) Expr {
	if unit < time.Millisecond {
		return Expr{err: ErrInvalidQuery.WithMessage("ELAPSED 的单位至少为 1ms")}
	}
	return Expr{sql: "ELAPSED(" + quoteIdent(TSColumn) + ", " + durationLiteral(unit) + ")", agg: true}
}

// Interp 返回 INTERP(col)，与 Query.Interp 配合使用（TD-46）。
func Interp(col string) Expr {
	return Expr{sql: "INTERP(" + quoteIdent(col) + ")", inter: true, err: ValidateIdent(col)}
}

// WStart 返回窗口起始时间伪列 _wstart。
func WStart() Expr { return Expr{sql: "_wstart"} }

// WEnd 返回窗口结束时间伪列 _wend。
func WEnd() Expr { return Expr{sql: "_wend"} }

// IRowTS 返回插值时间伪列 _irowts。
func IRowTS() Expr { return Expr{sql: "_irowts"} }

// TbName 返回子表名伪列 tbname。
func TbName() Expr { return Expr{sql: "tbname"} }

// TimeBucket 返回截断到 every 的 ts，与 GroupByTbname 配合使用。
func TimeBucket(every time.Duration) Expr {
	unit, ok := buckets[every]
	if !ok {
		return Expr{err: ErrInvalidQuery.WithMessage("时间截断只支持秒、分钟与小时")}
	}
	return Expr{sql: "TIMETRUNCATE(" + quoteIdent(TSColumn) + ", " + unit + ")"}
}

// 天的边界取决于时区，按日统计使用 Interval 的 offset（TD-45）。
var buckets = map[time.Duration]string{time.Second: "1s", time.Minute: "1m", time.Hour: "1h"}

// As 为表达式设置别名。
func (e Expr) As(alias string) Expr {
	if err := ValidateIdent(alias); err != nil && e.err == nil {
		e.err = err
	}
	e.sql += " AS " + quoteIdent(alias)
	return e
}

// Cursor 是 ts 游标分页的位置（TD-43）：取上一页最后一行的 ts，复合主键表同时取主键列值。
//
// 只按 ts 翻页（KeyColumn 为空）时，查询必须用 Devices 恰好限定一个设备：多个设备可能在同一 ts 都有数据，
// 一页截断在同一 ts 的一组行中间时，下一页的 ts 条件会跳过该 ts 剩余的行。多设备翻页只能用于复合主键表
// （按 (ts, 主键) 排序与比较，实测 TDengine 3.4.3.9 的排序与该条件一致），否则按设备分别查询。
type Cursor struct {
	// TS 是上一页最后一行的时间戳。
	TS time.Time
	// KeyColumn 是复合主键列名（如 mid）；为空表示只按 ts 翻页。
	KeyColumn string
	// Key 是上一页最后一行的主键值。
	Key string
}

type filter struct {
	col string
	op  Op
	val any
}

type inFilter struct {
	col    string
	values []string
}

type window struct {
	every, offset time.Duration
	fill          Fill
}

// Query 是受限查询构造器（TD-40 至 TD-44）：Build 时强制时间范围、tenant_id 与 LIMIT，
// 分组查询强制 SLIMIT；标识符经校验并加反引号，字面量由构造器生成。
type Query struct {
	db, table  string
	selects    []Expr
	tenantID   string
	devices    []string
	from, to   time.Time
	filters    []filter
	inFilters  []inFilter
	notNull    [][]string
	sourceCuts [][]int64
	grid       *gridRange
	orderKey   *string
	partition  bool
	bucket     *Expr
	interval   *window
	stateCol   string
	interp     *window
	cursor     *Cursor
	order      Order
	limit      int
	slimit     int
}

// NewQuery 创建针对 db.table 的查询；table 为超级表或（已经过 BOLA 校验的设备生成的）子表（TD-42）。
func NewQuery(db, table string) *Query {
	return &Query{db: db, table: table}
}

// Select 设置查询列，不允许 SELECT *（TD-41）。
func (q *Query) Select(exprs ...Expr) *Query {
	q.selects = append(q.selects, exprs...)
	return q
}

// Tenant 设置租户（必填），tenantID 为 32 位十六进制。
func (q *Query) Tenant(tenantID string) *Query {
	q.tenantID = tenantID
	return q
}

// Devices 限定设备（32 位十六进制）。
func (q *Query) Devices(deviceIDs ...string) *Query {
	q.devices = append(q.devices, deviceIDs...)
	return q
}

// TimeRange 设置时间范围 [from, to)（必填）。
func (q *Query) TimeRange(from, to time.Time) *Query {
	q.from, q.to = from, to
	return q
}

// Where 追加过滤条件；值支持整数、浮点、bool、string、time.Time。
func (q *Query) Where(col string, op Op, val any) *Query {
	q.filters = append(q.filters, filter{col: col, op: op, val: val})
	return q
}

// WhereIn 要求字符串列为给定取值之一。空集合拒绝生成 SQL，避免意外放宽查询范围。
func (q *Query) WhereIn(col string, values ...string) *Query {
	q.inFilters = append(q.inFilters, inFilter{col: col, values: slices.Clone(values)})
	return q
}

// WhereAnyNotNull 要求给定的列中至少一列有值。多次调用时各组之间以 AND 连接。
func (q *Query) WhereAnyNotNull(cols ...string) *Query {
	q.notNull = append(q.notNull, slices.Clone(cols))
	return q
}

// PartitionByTbname 按子表分组（多设备查询，TD-44），需同时设置 SLimit。
func (q *Query) PartitionByTbname() *Query {
	q.partition = true
	return q
}

// GroupByTbname 按子表与 TimeBucket(every) 分组，按文件顺序扫描一次，用于统计大量子表（TD-44）。
// 结果无序且不含空窗口，Limit 限制总行数。
func (q *Query) GroupByTbname(every time.Duration) *Query {
	q.bucket = new(TimeBucket(every))
	return q
}

// Interval 设置时间窗口聚合 INTERVAL(every[, offset]) FILL(fill)。按租户时区对齐日界时，
// offset =（24h − 租户时区的 UTC 偏移）mod 24h，例如 UTC+8 为 16h（TD-45）。
func (q *Query) Interval(every, offset time.Duration, fill Fill) *Query {
	q.interval = &window{every: every, offset: offset, fill: fill}
	return q
}

// StateWindow 设置状态窗口 STATE_WINDOW(col)（TD-46）。
func (q *Query) StateWindow(col string) *Query {
	q.stateCol = col
	return q
}

// Interp 设置插值查询：RANGE(from, to) EVERY(every) FILL(fill)，SELECT 列表使用 Interp 与 IRowTS。
func (q *Query) Interp(every time.Duration, fill Fill) *Query {
	q.interp = &window{every: every, fill: fill}
	return q
}

// After 设置游标，返回游标之后（按排序方向）的数据；只用于原始数据查询。只按 ts 翻页时须用 Devices
// 恰好限定一个设备（子表查询同样要求），限制见 Cursor。
func (q *Query) After(c Cursor) *Query {
	q.cursor = &c
	return q
}

// OrderBy 设置原始数据按 ts 的排序方向。
func (q *Query) OrderBy(o Order) *Query {
	q.order = o
	return q
}

// OrderByKey 从第一页开始按 (ts, keyColumn) 排序；后续页的游标必须使用相同的主键列。
func (q *Query) OrderByKey(o Order, keyColumn string) *Query {
	q.order, q.orderKey = o, new(keyColumn)
	return q
}

// Limit 设置返回行数（分组查询时为每组行数），必填。
func (q *Query) Limit(n int) *Query {
	q.limit = n
	return q
}

// SLimit 设置分组数上限，分组查询必填。
func (q *Query) SLimit(n int) *Query {
	q.slimit = n
	return q
}

// Kind 返回查询类别。
func (q *Query) Kind() QueryKind {
	switch {
	case q.interp != nil:
		return QueryInterp
	case q.stateCol != "":
		return QueryState
	case q.interval != nil, q.bucket != nil:
		return QueryAgg
	}
	for _, e := range q.selects {
		if e.agg {
			return QueryAgg
		}
	}
	return QueryRaw
}

// Build 生成 SQL；缺少三要素或参数非法时返回 ErrInvalidQuery（TD-40）。
func (q *Query) Build() (string, error) {
	if err := q.validate(); err != nil {
		return "", err
	}
	var sb strings.Builder
	sb.WriteString("SELECT ")
	for i, e := range q.selects {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(e.sql)
	}
	sb.WriteString(" FROM " + qualified(q.db, q.table) + " WHERE ")
	where, err := q.whereClause()
	if err != nil {
		return "", err
	}
	sb.WriteString(where)
	if q.partition {
		sb.WriteString(" PARTITION BY tbname")
	}
	q.writeWindow(&sb)
	if q.Kind() == QueryRaw {
		sb.WriteString(" ORDER BY " + quoteIdent(TSColumn) + " " + q.direction())
		if key := q.keyColumn(); key != "" {
			sb.WriteString(", " + quoteIdent(key) + " " + q.direction())
		}
	}
	if q.slimit > 0 {
		sb.WriteString(" SLIMIT " + strconv.Itoa(q.slimit))
	}
	sb.WriteString(" LIMIT " + strconv.Itoa(q.limit))
	if sb.Len() > MaxSQLBytes {
		return "", ErrInvalidQuery.WithMessage("SQL 超过 1MB")
	}
	return sb.String(), nil
}

func (q *Query) keyColumn() string {
	if q.orderKey != nil {
		return *q.orderKey
	}
	if q.cursor != nil {
		return q.cursor.KeyColumn
	}
	return ""
}

func (q *Query) direction() string {
	if q.order == OrderAsc {
		return "ASC"
	}
	return "DESC"
}

func (q *Query) validate() error {
	if err := ValidateIdent(q.db); err != nil {
		return err
	}
	if err := ValidateTableName(q.table); err != nil {
		return err
	}
	if len(q.selects) == 0 {
		return ErrInvalidQuery.WithMessage("必须显式指定查询列")
	}
	for _, e := range q.selects {
		if e.err != nil {
			return e.err
		}
		if e.sql == "" {
			return ErrInvalidQuery.WithMessage("查询列不能为空")
		}
	}
	if err := q.validateScope(); err != nil {
		return err
	}
	if err := q.validateWindow(); err != nil {
		return err
	}
	return q.validateCursor()
}

// validateScope 校验三要素：tenant_id、时间范围、LIMIT（分组查询还有 SLIMIT）。
func (q *Query) validateScope() error {
	if q.tenantID == "" {
		return ErrInvalidQuery.WithMessage("查询必须带 tenant_id 条件")
	}
	if err := ValidateCompactID(q.tenantID); err != nil {
		return err
	}
	for _, d := range q.devices {
		if err := ValidateCompactID(d); err != nil {
			return err
		}
	}
	if q.from.IsZero() || q.to.IsZero() || !q.from.Before(q.to) {
		return ErrInvalidQuery.WithMessage("查询必须带有效的时间范围 [from, to)")
	}
	if q.limit <= 0 {
		return ErrInvalidQuery.WithMessage("查询必须带 LIMIT")
	}
	if q.partition && q.slimit <= 0 {
		return ErrInvalidQuery.WithMessage("分组查询必须带 SLIMIT")
	}
	if !q.partition && q.slimit > 0 {
		return ErrInvalidQuery.WithMessage("SLIMIT 只用于分组查询")
	}
	return nil
}

// windows 返回已设置的窗口子句个数。
func (q *Query) windows() int {
	n := 0
	for _, set := range []bool{q.interval != nil, q.stateCol != "", q.interp != nil, q.bucket != nil} {
		if set {
			n++
		}
	}
	return n
}

func (q *Query) validateWindow() error {
	if q.windows() > 1 {
		return ErrInvalidQuery.WithMessage("INTERVAL、STATE_WINDOW、插值与 GROUP BY 只能四选一")
	}
	if b := q.bucket; b != nil {
		if b.err != nil {
			return b.err
		}
		if q.partition {
			return ErrInvalidQuery.WithMessage("GROUP BY 不能与 PARTITION BY 同时使用")
		}
	}
	if w := q.interval; w != nil &&
		(w.every < time.Millisecond || w.offset < 0 || w.offset >= w.every || !fills[w.fill]) {
		return ErrInvalidQuery.WithMessage("非法的 INTERVAL 参数")
	}
	if q.stateCol != "" {
		if err := ValidateIdent(q.stateCol); err != nil {
			return err
		}
	}
	return q.validateInterpolation()
}

func (q *Query) validateInterpolation() error {
	if g := q.grid; g != nil && (q.interp == nil || g.start.Before(q.from) ||
		g.last.Before(g.start) || !g.last.Before(q.to)) {
		return ErrInvalidQuery.WithMessage("插值输出网格必须处于样本时间范围内")
	}
	if q.interp != nil && (q.interp.every < time.Millisecond || !fills[q.interp.fill]) {
		return ErrInvalidQuery.WithMessage("非法的插值参数")
	}
	return nil
}

func (q *Query) validateCursor() error {
	if q.order != OrderDesc && q.order != OrderAsc {
		return ErrInvalidQuery.WithMessage("非法排序方向")
	}
	if q.cursor == nil && q.orderKey == nil {
		return nil
	}
	if q.Kind() != QueryRaw || q.partition {
		return ErrInvalidQuery.WithMessage("游标只用于原始数据查询")
	}
	if q.orderKey != nil {
		if err := ValidateIdent(*q.orderKey); err != nil {
			return err
		}
		if q.cursor != nil && *q.orderKey != q.cursor.KeyColumn {
			return ErrInvalidQuery.WithMessage("游标主键列须与排序列一致")
		}
	}
	if q.cursor == nil {
		return nil
	}
	if q.cursor.TS.IsZero() {
		return ErrInvalidQuery.WithMessage("游标缺少 ts")
	}
	if q.cursor.KeyColumn != "" {
		return ValidateIdent(q.cursor.KeyColumn)
	}
	if len(q.devices) != 1 {
		return ErrInvalidQuery.WithMessage("只按 ts 翻页时必须恰好限定一个设备；多设备翻页须使用复合主键游标")
	}
	return nil
}

// whereClause 生成 WHERE 条件：tenant_id、设备、时间范围、过滤条件与游标。
func (q *Query) whereClause() (string, error) {
	conds := []string{quoteIdent(TagTenantID) + " = " + quoteString(q.tenantID)}
	if len(q.devices) > 0 {
		quoted := make([]string, len(q.devices))
		for i, d := range q.devices {
			quoted[i] = quoteString(d)
		}
		conds = append(conds, quoteIdent(TagDeviceID)+" IN ("+strings.Join(quoted, ", ")+")")
	}
	ts := quoteIdent(TSColumn)
	conds = append(conds, ts+" >= "+timeLiteral(q.from), ts+" < "+timeLiteral(q.to))
	for _, f := range q.filters {
		if err := ValidateIdent(f.col); err != nil {
			return "", err
		}
		if !ops[f.op] {
			return "", ErrInvalidQuery.WithMessage("不允许的比较运算符")
		}
		lit, err := literal(f.val)
		if err != nil {
			return "", err
		}
		conds = append(conds, quoteIdent(f.col)+" "+string(f.op)+" "+lit)
	}
	groups, err := q.groupConditions()
	if err != nil {
		return "", err
	}
	conds = append(conds, groups...)
	if c := q.cursor; c != nil {
		cmp := "<"
		if q.order == OrderAsc {
			cmp = ">"
		}
		t := timeLiteral(c.TS)
		if c.KeyColumn == "" {
			conds = append(conds, ts+" "+cmp+" "+t)
		} else {
			conds = append(conds, "("+ts+" "+cmp+" "+t+" OR ("+ts+" = "+t+" AND "+
				quoteIdent(c.KeyColumn)+" "+cmp+" "+quoteString(c.Key)+"))")
		}
	}
	return strings.Join(conds, " AND "), nil
}

func (q *Query) groupConditions() ([]string, error) {
	conds := make([]string, 0, len(q.inFilters)+len(q.notNull))
	for _, f := range q.inFilters {
		if err := ValidateIdent(f.col); err != nil {
			return nil, err
		}
		if len(f.values) == 0 {
			return nil, ErrInvalidQuery.WithMessage("IN 的取值集合不能为空")
		}
		lits := make([]string, len(f.values))
		for i, v := range f.values {
			lits[i] = quoteString(v)
		}
		conds = append(conds, quoteIdent(f.col)+" IN ("+strings.Join(lits, ", ")+")")
	}
	for _, group := range q.notNull {
		if len(group) == 0 {
			return nil, ErrInvalidQuery.WithMessage("非空条件至少需要一列")
		}
		tests := make([]string, len(group))
		for i, col := range group {
			if err := ValidateIdent(col); err != nil {
				return nil, err
			}
			tests[i] = quoteIdent(col) + " IS NOT NULL"
		}
		conds = append(conds, "("+strings.Join(tests, " OR ")+")")
	}
	for _, cut := range q.sourceCuts {
		clause, err := sourceClause(cut)
		if err != nil {
			return nil, err
		}
		conds = append(conds, clause)
	}
	return conds, nil
}

func (q *Query) writeWindow(sb *strings.Builder) {
	switch {
	case q.bucket != nil:
		sb.WriteString(" GROUP BY tbname, " + q.bucket.sql)
	case q.interval != nil:
		w := q.interval
		sb.WriteString(" INTERVAL(" + durationLiteral(w.every))
		if w.offset > 0 {
			sb.WriteString(", " + durationLiteral(w.offset))
		}
		sb.WriteString(") FILL(" + string(w.fill) + ")")
	case q.stateCol != "":
		sb.WriteString(" STATE_WINDOW(" + quoteIdent(q.stateCol) + ")")
	case q.interp != nil:
		first, last := q.from, q.to
		if q.grid != nil {
			first, last = q.grid.start, q.grid.last
		}
		sb.WriteString(" RANGE(" + timeLiteral(first) + ", " + timeLiteral(last) + ") EVERY(" +
			durationLiteral(q.interp.every) + ") FILL(" + string(q.interp.fill) + ")")
	}
}

// timeLiteral 生成 UTC 的 RFC 3339 时间字面量（毫秒精度）。
func timeLiteral(t time.Time) string {
	return "'" + t.UTC().Format("2006-01-02T15:04:05.000Z") + "'"
}

// durationLiteral 生成 TDengine 时长字面量，取能整除的最大单位：d、h、m、s，否则为毫秒 a。
func durationLiteral(d time.Duration) string {
	ms := d.Milliseconds()
	for _, u := range []struct {
		ms     int64
		suffix string
	}{{86_400_000, "d"}, {3_600_000, "h"}, {60_000, "m"}, {1000, "s"}} {
		if ms%u.ms == 0 {
			return strconv.FormatInt(ms/u.ms, 10) + u.suffix
		}
	}
	return strconv.FormatInt(ms, 10) + "a"
}

// literal 生成过滤条件的字面量。
func literal(v any) (string, error) {
	switch x := v.(type) {
	case string:
		return quoteString(x), nil
	case bool:
		return strconv.FormatBool(x), nil
	case time.Time:
		return timeLiteral(x), nil
	case float32:
		return strconv.FormatFloat(float64(x), 'g', -1, 32), nil
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64), nil
	default:
		if n, ok := toInt64(v); ok {
			return strconv.FormatInt(n, 10), nil
		}
		return "", ErrInvalidQuery.WithMessage("不支持的过滤值类型").WithMetadata("go_type", typeName(v))
	}
}

// Query 执行受限查询，scan 负责读取结果；耗时（含读取）计入 iot_tdx_query_duration_seconds。
func (c *Client) Query(ctx context.Context, q *Query, scan func(*sql.Rows) error) error {
	stmt, err := q.Build()
	if err != nil {
		return err
	}
	return c.queryRows(ctx, q.Kind(), stmt, scan)
}

// queryRows 执行查询并调用 scan 读取结果。
func (c *queryEngine) queryRows(ctx context.Context, kind QueryKind, stmt string, scan func(*sql.Rows) error) error {
	ctx, span := c.tracer.Start(ctx, "tdx.Query", trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("db.system.name", "tdengine"),
			attribute.String("tdx.query_kind", string(kind))))
	defer span.End()
	start := c.clock.Now()
	err := c.doQuery(ctx, stmt, scan)
	metrics.ObserveCtx(ctx, c.metrics.queryDuration.WithLabelValues(string(kind)), c.clock.Since(start).Seconds())
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "query failed")
		return err
	}
	return nil
}

func (c *queryEngine) doQuery(ctx context.Context, stmt string, scan func(*sql.Rows) error) (err error) {
	rows, err := c.db.QueryContext(ctx, stmt)
	if err != nil {
		return wrapQueryError("查询", err)
	}
	defer func() {
		if cerr := rows.Close(); cerr != nil && err == nil {
			err = wrapQueryError("关闭结果集", cerr)
		}
	}()
	if err := scan(rows); err != nil {
		if _, ok := ServerCode(err); ok {
			return wrapQueryError("读取结果", err)
		}
		return fmt.Errorf("tdx: 读取结果: %w", err)
	}
	if err := rows.Err(); err != nil {
		return wrapQueryError("读取结果", err)
	}
	return nil
}
