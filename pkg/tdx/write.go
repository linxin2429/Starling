package tdx

import (
	"context"
	"database/sql/driver"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/taosdata/driver-go/v3/common"
	commonstmt "github.com/taosdata/driver-go/v3/common/stmt"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/metrics"
)

// TSColumn 是时间戳列名，必须是 Batch.Columns 的第一列。
const TSColumn = "ts"

// Batch 是一次写入：同一超级表、同一组列的若干子表的数据。
//
// 列集合决定写入语义（ADR-0019 验证 5）：对没有复合主键的表，(ts) 相同的后写入只更新本批列出的列，
// 未列出的列保留原值；而列出但绑定 nil 的列会被覆盖为 NULL。因此调用方只应列出实际上报的列，
// 不要用 nil 填充缺失的列。列集合不同的数据分成不同的 Batch（每种列集合对应一条缓存的 STMT2 语句）。
type Batch struct {
	// DB 是库名，如 iot_d90。
	DB string
	// STable 是超级表名，如 prop_0190f3c35a1b7e2f9c4d8e6a1b2c3d4e。
	STable string
	// Kind 是超级表类别（prop、prop_ext、event、status_log 等），作为指标标签，满足 ValidateIdent。
	Kind string
	// TagNames 是标签列名，顺序与 TableRows.Tags 一致；子表不存在时用这些标签自动创建（TD-14）。
	TagNames []string
	// Columns 是写入的列名，第一列必须是 ts。
	Columns []string
	// Tables 是各子表的数据；同名子表会合并（标签取第一次出现的值）。
	Tables []TableRows
	// NotBefore 非零时，ts 早于它的行不写入而计入 WriteResult.Expired（调用方按库 KEEP 计算）。
	// 实测 TDengine 对早于 KEEP 的数据会拒绝整批（0x060B），因此应在写入前过滤。
	NotBefore time.Time
}

// TableRows 是一张子表的数据。
type TableRows struct {
	// Name 是子表名，由 SubTableName 生成。
	Name string
	// Tags 是标签值（TD-21：标签只放不可变 ID，均为字符串）。
	Tags []string
	// Rows 是行数据，每行的值与 Batch.Columns 一一对应。
	// 支持的值类型：ts 列为 time.Time 或 int64（Unix 毫秒）；BOOL 为 bool；整数列为任意整数类型或整数值的 float64；
	// FLOAT / DOUBLE 为浮点或整数；VARCHAR 为 string 或 []byte；VARBINARY 为 []byte 或 string；nil 表示 NULL。
	Rows [][]any
}

// WriteResult 是写入结果。
type WriteResult struct {
	// Rows 是提交给 TDengine 的行数。
	Rows int
	// Affected 是 TDengine 报告的受影响行数（同一批内主键重复的行只计一次）。
	Affected int
	// Expired 是因早于 NotBefore 而跳过的行数。
	Expired int
	// Invalid 是被拒绝的非法行（类型无法转换、超长、标签非法等），调用方应计数后转入 DLQ（TD-36）。
	Invalid []InvalidRow
}

// InvalidRow 描述一行非法数据。
type InvalidRow struct {
	// Table 是子表名。
	Table string
	// Row 是该行在 TableRows.Rows 中的下标；-1 表示整张子表（如标签非法）。
	Row int
	// Err 是原因，errors.Is(err, ErrInvalidData) 为真。
	Err error
}

// WriteBatch 用 STMT2 参数绑定写入一批数据（TD-33），子表不存在时经 USING … TAGS 自动创建。
//
// 错误语义：
//   - 非法行不会导致整批失败，记录在 WriteResult.Invalid 中，其余行照常写入（客户端按列元数据逐行校验；
//     标签个数不符或标签为空时整张子表记为 Row=-1）；
//   - 返回 ErrSchemaMismatch 时，调用方补执行幂等 DDL 后重试一次（TD-28）；
//   - 返回 ErrUnavailable 表示瞬时错误重试耗尽，调用方按 TD-36 判断是否暂停拉取；
//   - 返回 ErrInvalidData 表示服务端拒绝了整批（客户端校验未能发现的非法数据），调用方按 TD-36 处理；
//   - 返回 ErrExpired 表示整批被以早于 KEEP 为由拒绝（应通过 NotBefore 避免）。
//
// ctx 在等待会话、重试退避与执行请求时都生效：执行中 ctx 到期会关闭该写连接以中断请求，此时写入结果不确定
// （可能已生效），返回 ctx 对应的错误（DEADLINE_EXCEEDED / CANCELED），调用方应按瞬时错误重试（覆盖写幂等）。
// 建议调用方为每批设置超时（如 10s），否则 taosAdapter 假死时单批可能阻塞约 40 秒（ADR-0019 验证 8）。
func (c *Client) WriteBatch(ctx context.Context, b *Batch) (WriteResult, error) {
	ctx, span := c.tracer.Start(ctx, "tdx.WriteBatch", trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("db.system.name", "tdengine"),
			attribute.String("db.namespace", b.DB), attribute.String("tdx.stable_kind", b.Kind)))
	defer span.End()
	if err := b.validate(); err != nil {
		c.metrics.writeErrors.WithLabelValues(labelDB(b.DB), classInvalid.kindLabel()).Inc()
		span.RecordError(err)
		span.SetStatus(codes.Error, errorx.ReasonOf(err))
		return WriteResult{}, err
	}
	start := c.clock.Now()

	res, err := c.writeBatch(ctx, b)
	if res.Rows > 0 {
		span.SetAttributes(attribute.Int("tdx.rows", res.Rows))
	}
	// 成功（有行提交）与失败的批次都计入耗时，假死时阻塞到超时的批次也能在直方图中体现。
	if err != nil || res.Rows > 0 {
		metrics.ObserveCtx(ctx, c.metrics.writeDuration.WithLabelValues(b.DB, b.Kind), c.clock.Since(start).Seconds())
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, errorx.ReasonOf(err))
		return res, err
	}
	if res.Rows > 0 {
		metrics.AddCtx(ctx, c.metrics.writeRows.WithLabelValues(b.DB, b.Kind), float64(res.Rows))
		c.metrics.batchRows.WithLabelValues(b.Kind).Observe(float64(res.Rows))
	}
	if n := len(res.Invalid); n > 0 {
		c.metrics.writeErrors.WithLabelValues(b.DB, classInvalid.kindLabel()).Add(float64(n))
	}
	if res.Expired > 0 {
		c.metrics.writeErrors.WithLabelValues(b.DB, classExpired.kindLabel()).Add(float64(res.Expired))
	}
	return res, nil
}

// writeBatch 执行已通过结构校验的批次。
func (c *Client) writeBatch(ctx context.Context, b *Batch) (WriteResult, error) {
	p, err := c.pool(b.DB)
	if err != nil {
		return WriteResult{}, err
	}
	w := &batchWriter{c: c, b: b, pool: p, sql: b.insertSQL(), tables: mergeTables(b.Tables)}
	return w.run(ctx)
}

// labelDB 返回指标用的库名标签：非法库名统一记为 invalid，避免把任意输入作为标签值。
func labelDB(db string) string {
	if ValidateIdent(db) != nil {
		return "invalid"
	}
	return db
}

// validate 校验批次的结构（标识符、列与标签名）。行级错误在绑定时逐行处理。
func (b *Batch) validate() error {
	for _, name := range []string{b.DB, b.STable, b.Kind} {
		if err := ValidateIdent(name); err != nil {
			return err
		}
	}
	if len(b.TagNames) == 0 {
		return ErrInvalidSchema.WithMessage("写入至少需要一个标签列，用于自动建子表")
	}
	if len(b.Columns) < 2 || b.Columns[0] != TSColumn {
		return ErrInvalidSchema.WithMessage("写入列至少两列且第一列必须是 ts")
	}
	seen := make(map[string]bool, len(b.TagNames)+len(b.Columns))
	for _, name := range append(append([]string(nil), b.TagNames...), b.Columns...) {
		if err := ValidateIdent(name); err != nil {
			return err
		}
		if seen[name] {
			return ErrInvalidSchema.WithMessage("列名或标签名重复").WithMetadata("column", name)
		}
		seen[name] = true
	}
	return nil
}

// insertSQL 生成 STMT2 写入语句：INSERT INTO ? USING `db`.`stable` (标签) TAGS (?…) (列) VALUES (?…)。
func (b *Batch) insertSQL() string {
	var sb strings.Builder
	sb.WriteString("INSERT INTO ? USING ")
	sb.WriteString(qualified(b.DB, b.STable))
	writeIdentList(&sb, b.TagNames)
	sb.WriteString(" TAGS ")
	writePlaceholders(&sb, len(b.TagNames))
	writeIdentList(&sb, b.Columns)
	sb.WriteString(" VALUES ")
	writePlaceholders(&sb, len(b.Columns))
	return sb.String()
}

func writeIdentList(sb *strings.Builder, names []string) {
	sb.WriteString(" (")
	for i, n := range names {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(quoteIdent(n))
	}
	sb.WriteByte(')')
}

func writePlaceholders(sb *strings.Builder, n int) {
	sb.WriteByte('(')
	for i := range n {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('?')
	}
	sb.WriteByte(')')
}

// mergeTables 合并同名子表（驱动以「每张表只绑定一次」模式初始化 STMT2），保持首次出现的顺序。
func mergeTables(tables []TableRows) []TableRows {
	idx := make(map[string]int, len(tables))
	out := make([]TableRows, 0, len(tables))
	for _, t := range tables {
		if i, ok := idx[t.Name]; ok {
			out[i].Rows = append(out[i].Rows, t.Rows...)
			continue
		}
		idx[t.Name] = len(out)
		out = append(out, TableRows{Name: t.Name, Tags: t.Tags, Rows: append([][]any(nil), t.Rows...)})
	}
	return out
}

// maxRefreshes 是一批写入因语句过期而强制重新 prepare 的最大次数。强制刷新的尝试使用新 prepare 的语句，
// 再次失败即为真实错误；只有服务端再次报告 0x061B（刷新期间又发生了 DDL）时才会用到第二次。
const maxRefreshes = 2

// batchWriter 执行一批写入，包含语句刷新与瞬时错误重试。
type batchWriter struct {
	c         *Client
	b         *Batch
	pool      *writePool
	sql       string
	tables    []TableRows
	retryExec bool // 本批上次执行失败后已丢弃语句，重试时重新 prepare 计为 refresh。
}

func (w *batchWriter) run(ctx context.Context) (WriteResult, error) {
	var (
		retries   int  // 已进行的瞬时错误重试次数
		refreshes int  // 因缓存语句过期而强制重新 prepare 的次数
		refresh   bool // 下一次尝试是否丢弃会话中缓存的语句、重新 prepare
	)
	for {
		res, fresh, err := w.attempt(ctx, refresh)
		refresh = false
		if err == nil {
			return res, nil
		}
		class := classify(err)
		switch {
		case class == classCanceled:
			w.countError(class)
			return res, toDomain(err, class)
		case refreshes < maxRefreshes && (isSchemaOld(err) || (!fresh && class != classTransient)):
			// 缓存的语句可能基于旧结构。重试时即使同一槽在两次尝试间已被使用，也强制重新 prepare。
			refreshes++
			refresh = true
			continue
		case class == classTransient && retries < w.c.cfg.WriteRetries:
			// 瞬时错误只在重试耗尽时计数（按批计），重试成功的不计入 write_errors_total。
			if werr := w.backoff(ctx, retries); werr != nil {
				w.countError(classCanceled)
				return res, toDomain(werr, classCanceled)
			}
			retries++
			continue
		default:
			w.countError(class)
			return res, toDomain(err, class)
		}
	}
}

func (w *batchWriter) countError(class errClass) {
	w.c.metrics.writeErrors.WithLabelValues(w.b.DB, class.kindLabel()).Inc()
}

func isSchemaOld(err error) bool {
	code, ok := ServerCode(err)
	return ok && code == codeSchemaOld
}

// statement 记录实际缓存查找与 prepare 尝试。强制刷新不重复计为查找未命中。
func (w *batchWriter) statement(s *session, refresh bool) (*cachedStmt, bool, error) {
	if refresh {
		s.drop(w.sql)
	}
	cs, fresh, err := s.stmt(w.sql)
	switch {
	case refresh || (fresh && w.retryExec):
		w.c.metrics.stmtPrepare.WithLabelValues(w.b.DB, "refresh").Inc()
	case fresh:
		w.c.metrics.stmtCache.WithLabelValues(w.b.DB, "miss").Inc()
		w.c.metrics.stmtPrepare.WithLabelValues(w.b.DB, "miss").Inc()
	default:
		w.c.metrics.stmtCache.WithLabelValues(w.b.DB, "hit").Inc()
	}
	return cs, fresh, err
}

// attempt 执行一次写入。refresh 为 true 时先丢弃会话中缓存的语句；返回的 fresh 表示使用的语句是本次新 prepare 的。
func (w *batchWriter) attempt(ctx context.Context, refresh bool) (res WriteResult, fresh bool, err error) {
	s, err := w.pool.acquire(ctx, w.sql)
	if err != nil {
		return res, true, err
	}
	broken := false
	defer func() { w.pool.release(s, broken) }()

	cs, fresh, err := w.statement(s, refresh)
	if err != nil {
		broken = !s.conn.alive()
		return res, fresh, err
	}
	data, res, tooLong := bindData(w.tables, len(w.b.TagNames), cs.fields, w.b.NotBefore)
	if tooLong && !fresh {
		// 超长可能源于缓存语句的列元数据早于加宽 DDL：只在当前会话上重新 prepare 一次，按最新列元数据复核，
		// 复核结果即为最终结果（不换会话重试）。类型错误等其他非法行与列宽无关，不触发复核，语句缓存保持不变。
		if cs, fresh, err = w.statement(s, true); err != nil {
			broken = !s.conn.alive()
			return WriteResult{}, fresh, err
		}
		data, res, _ = bindData(w.tables, len(w.b.TagNames), cs.fields, w.b.NotBefore)
	}
	if len(data) == 0 {
		return res, fresh, nil
	}
	n, err := execWithContext(ctx, s, cs, data)
	if err != nil {
		w.retryExec = true
		s.drop(w.sql)
		broken = !s.conn.alive()
		return WriteResult{Expired: res.Expired, Invalid: res.Invalid}, fresh, err
	}
	res.Affected = n
	return res, fresh, nil
}

// execWithContext 执行写入；ctx 先到期时关闭该写连接以中断进行中的请求（驱动的请求不受 ctx 控制，
// 实测 taosAdapter 假死时单个请求可阻塞约 40 秒，见 ADR-0019 验证 8），并等待执行协程退出后返回 ctx 的错误。
// 此时写入结果不确定（可能已生效），调用方按瞬时错误重试，依赖覆盖写保证幂等。
func execWithContext(ctx context.Context, s *session, cs *cachedStmt,
	data []*commonstmt.TaosStmt2BindData,
) (int, error) {
	if ctx.Done() == nil {
		return cs.stmt.exec(data)
	}
	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	go func() {
		n, err := cs.stmt.exec(data)
		done <- result{n: n, err: err}
	}()
	select {
	case r := <-done:
		return r.n, r.err
	case <-ctx.Done():
		s.conn.close()
		<-done
		return 0, ctx.Err()
	}
}

// backoff 按指数退避等待（时钟注入，便于测试）。
func (w *batchWriter) backoff(ctx context.Context, retry int) error {
	d := w.c.cfg.RetryBackoff << min(retry, 16)
	if d <= 0 || d > w.c.cfg.RetryMaxBackoff {
		d = w.c.cfg.RetryMaxBackoff
	}
	t := w.c.clock.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C():
		return nil
	}
}

// bindData 按列元数据把行转换为 STMT2 列式绑定数据，过滤早于 notBefore 的行，并收集非法行。
// tooLong 表示存在因值超过列宽而非法的行（可能是列元数据过期所致，见 attempt）。
func bindData(tables []TableRows, tagCount int, fields []*commonstmt.StmtField, notBefore time.Time) (
	data []*commonstmt.TaosStmt2BindData, res WriteResult, tooLong bool,
) {
	data = make([]*commonstmt.TaosStmt2BindData, 0, len(tables))
	for _, t := range tables {
		if err := checkTable(t, tagCount); err != nil {
			res.Invalid = append(res.Invalid, InvalidRow{Table: t.Name, Row: -1, Err: err})
			continue
		}
		cols := make([][]driver.Value, len(fields))
		rows := 0
		for ri, row := range t.Rows {
			vals, expired, err := convertRow(row, fields, notBefore)
			switch {
			case err != nil:
				res.Invalid = append(res.Invalid, InvalidRow{Table: t.Name, Row: ri, Err: err})
				tooLong = tooLong || errors.Is(err, ErrValueTooLong)
				continue
			case expired:
				res.Expired++
				continue
			}
			for ci, v := range vals {
				cols[ci] = append(cols[ci], v)
			}
			rows++
		}
		if rows == 0 {
			continue
		}
		tags := make([]driver.Value, len(t.Tags))
		for i, tag := range t.Tags {
			tags[i] = tag
		}
		data = append(data, &commonstmt.TaosStmt2BindData{TableName: t.Name, Tags: tags, Cols: cols})
		res.Rows += rows
	}
	return data, res, tooLong
}

// checkTable 校验子表名与标签（个数须与 Batch.TagNames 一致且不为空）。标签长度由服务端校验
// （标签只放 32 位 ID，见 TD-21）。
func checkTable(t TableRows, tagCount int) error {
	if err := ValidateTableName(t.Name); err != nil {
		return ErrInvalidData.WithMessage("非法的子表名").WithCause(err)
	}
	if len(t.Tags) != tagCount {
		return ErrInvalidData.WithMessagef("标签值个数 %d 与标签列数 %d 不一致", len(t.Tags), tagCount)
	}
	for _, tag := range t.Tags {
		if tag == "" {
			return ErrInvalidData.WithMessage("标签值不能为空")
		}
	}
	return nil
}

// convertRow 转换一行数据；expired 表示该行早于 notBefore。
func convertRow(row []any, fields []*commonstmt.StmtField, notBefore time.Time) ([]driver.Value, bool, error) {
	if len(row) != len(fields) {
		return nil, false, ErrInvalidData.WithMessagef("行的值个数 %d 与列数 %d 不一致", len(row), len(fields))
	}
	vals := make([]driver.Value, len(row))
	for i, v := range row {
		cv, err := convertValue(v, fields[i])
		if err != nil {
			return nil, false, err
		}
		vals[i] = cv
	}
	if !notBefore.IsZero() {
		ts, ok := vals[0].(time.Time)
		if ok && ts.Before(notBefore) {
			return nil, true, nil
		}
	}
	return vals, false, nil
}

// convertValue 把 Go 值转换为列类型要求的精确类型（驱动按列类型做严格的类型断言）。
func convertValue(v any, f *commonstmt.StmtField) (driver.Value, error) {
	if v == nil {
		return nil, nil
	}
	conv, supported := converters[f.FieldType]
	if !supported {
		return nil, ErrInvalidData.WithMessage("平台不支持的列类型").
			WithMetadata("column", f.Name, "field_type", strconv.Itoa(int(f.FieldType)))
	}
	out, ok := conv(v, f)
	if !ok {
		return nil, ErrInvalidData.WithMessagef("列 %s 的值类型或范围非法", f.Name).
			WithMetadata("column", f.Name, "go_type", typeName(v))
	}
	if n, varLen := byteLen(out); varLen && n > int(f.Bytes)-varLenHeader {
		width := int(f.Bytes) - varLenHeader
		return nil, ErrValueTooLong.WithMessagef("列 %s 的值长度 %d 超过列宽 %d 字节", f.Name, n, width).
			WithMetadata("column", f.Name, "length", strconv.Itoa(n), "width", strconv.Itoa(width))
	}
	return out, nil
}

// varLenHeader 是 prepare 返回的变长列 Bytes 中包含的长度头字节数（列宽 = Bytes − 2）。
const varLenHeader = 2

// byteLen 返回变长值（string、[]byte）的字节数；varLen 为 false 表示定长值。
func byteLen(v driver.Value) (n int, varLen bool) {
	switch s := v.(type) {
	case string:
		return len(s), true
	case []byte:
		return len(s), true
	default:
		return 0, false
	}
}

// converters 按列类型转换值，第二个返回值为 false 表示类型或范围非法。
var converters = map[int8]func(v any, f *commonstmt.StmtField) (driver.Value, bool){
	common.TSDB_DATA_TYPE_TIMESTAMP: func(v any, _ *commonstmt.StmtField) (driver.Value, bool) { return toTime(v) },
	common.TSDB_DATA_TYPE_BOOL: func(v any, _ *commonstmt.StmtField) (driver.Value, bool) {
		b, ok := v.(bool)
		return b, ok
	},
	common.TSDB_DATA_TYPE_INT: func(v any, _ *commonstmt.StmtField) (driver.Value, bool) {
		n, ok := toInt64(v)
		if !ok || n < math.MinInt32 || n > math.MaxInt32 {
			return nil, false
		}
		return int32(n), true
	},
	common.TSDB_DATA_TYPE_BIGINT: func(v any, _ *commonstmt.StmtField) (driver.Value, bool) { return toInt64(v) },
	common.TSDB_DATA_TYPE_FLOAT: func(v any, _ *commonstmt.StmtField) (driver.Value, bool) {
		x, ok := toFloat64(v)
		if !ok || (!math.IsInf(x, 0) && !math.IsNaN(x) && math.Abs(x) > math.MaxFloat32) {
			return nil, false
		}
		return float32(x), true
	},
	common.TSDB_DATA_TYPE_DOUBLE:    func(v any, _ *commonstmt.StmtField) (driver.Value, bool) { return toFloat64(v) },
	common.TSDB_DATA_TYPE_BINARY:    bytesLike,
	common.TSDB_DATA_TYPE_VARBINARY: bytesLike,
}

func toTime(v any) (driver.Value, bool) {
	switch t := v.(type) {
	case time.Time:
		return t, !t.IsZero()
	case int64:
		return time.UnixMilli(t).UTC(), true
	default:
		return nil, false
	}
}

func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint8, uint16, uint32, uint, uint64:
		return unsignedToInt64(n)
	case float64:
		if n != math.Trunc(n) || n < math.MinInt64 || n >= math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	default:
		return 0, false
	}
}

func unsignedToInt64(v any) (int64, bool) {
	var u uint64
	switch n := v.(type) {
	case uint8:
		u = uint64(n)
	case uint16:
		u = uint64(n)
	case uint32:
		u = uint64(n)
	case uint:
		u = uint64(n)
	case uint64:
		u = n
	default:
		return 0, false
	}
	if u > math.MaxInt64 {
		return 0, false
	}
	return int64(u), true
}

func toFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	default:
		i, ok := toInt64(v)
		return float64(i), ok
	}
}

// bytesLike 接受 string 与 []byte；长度由 convertValue 按 prepare 返回的列宽统一校验。
func bytesLike(v any, _ *commonstmt.StmtField) (driver.Value, bool) {
	switch s := v.(type) {
	case string, []byte:
		return s, true
	default:
		return nil, false
	}
}

func typeName(v any) string {
	switch v.(type) {
	case string:
		return "string"
	case []byte:
		return "bytes"
	case bool:
		return "bool"
	case time.Time:
		return "time"
	case float32, float64:
		return "float"
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return "integer"
	default:
		return "other"
	}
}
