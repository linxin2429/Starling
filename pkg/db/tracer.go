package db

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// tracerName 是追踪器的 instrumentation scope 名称。
const tracerName = "github.com/dengxinlin/iot-platform/pkg/db"

// maxQueryTextLen 是写入 db.query.text 的 SQL 最大长度（SQL 只含占位符，不含参数值）。
const maxQueryTextLen = 2048

// tracer 实现 pgx 的 QueryTracer、BatchTracer、CopyFromTracer、ConnectTracer，
// 为每条语句创建 client span，属性遵循 OpenTelemetry 数据库语义约定。参数值不写入 span，避免泄露敏感数据。
type tracer struct {
	t     trace.Tracer
	attrs []attribute.KeyValue
}

var (
	_ pgx.QueryTracer    = (*tracer)(nil)
	_ pgx.BatchTracer    = (*tracer)(nil)
	_ pgx.CopyFromTracer = (*tracer)(nil)
	_ pgx.ConnectTracer  = (*tracer)(nil)
)

func newTracer(tp trace.TracerProvider, pool string, cc *pgx.ConnConfig) *tracer {
	attrs := []attribute.KeyValue{
		semconv.DBSystemNamePostgreSQL,
		semconv.DBClientConnectionPoolName(pool),
	}
	if cc != nil {
		attrs = append(attrs, semconv.DBNamespace(cc.Database), semconv.ServerAddress(cc.Host),
			semconv.ServerPort(int(cc.Port)))
	}
	return &tracer{t: tp.Tracer(tracerName), attrs: attrs}
}

func (t *tracer) start(ctx context.Context, name string, attrs ...attribute.KeyValue) context.Context {
	ctx, _ = t.t.Start(ctx, name, trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(t.attrs...), trace.WithAttributes(attrs...))
	return ctx
}

// TraceQueryStart 实现 pgx.QueryTracer。
func (t *tracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	return t.start(ctx, spanName(data.SQL), queryAttrs(data.SQL)...)
}

// TraceQueryEnd 实现 pgx.QueryTracer。
func (t *tracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	span := trace.SpanFromContext(ctx)
	if data.Err == nil {
		span.SetAttributes(semconv.DBResponseReturnedRows(int(data.CommandTag.RowsAffected())))
	}
	endSpan(span, data.Err)
}

// TraceBatchStart 实现 pgx.BatchTracer。
func (t *tracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	n := 0
	if data.Batch != nil {
		n = data.Batch.Len()
	}
	return t.start(ctx, "BATCH", semconv.DBOperationName("BATCH"), semconv.DBOperationBatchSize(n))
}

// TraceBatchQuery 实现 pgx.BatchTracer：批内每条语句记录为一个 span 事件。
func (t *tracer) TraceBatchQuery(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	attrs := queryAttrs(data.SQL)
	if code := SQLState(data.Err); code != "" {
		attrs = append(attrs, semconv.DBResponseStatusCode(code))
	}
	trace.SpanFromContext(ctx).AddEvent("query", trace.WithAttributes(attrs...))
}

// TraceBatchEnd 实现 pgx.BatchTracer。
func (t *tracer) TraceBatchEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchEndData) {
	endSpan(trace.SpanFromContext(ctx), data.Err)
}

// TraceCopyFromStart 实现 pgx.CopyFromTracer。
func (t *tracer) TraceCopyFromStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceCopyFromStartData) context.Context {
	table := data.TableName.Sanitize()
	return t.start(ctx, "COPY "+table, semconv.DBOperationName("COPY"), semconv.DBCollectionName(table))
}

// TraceCopyFromEnd 实现 pgx.CopyFromTracer。
func (t *tracer) TraceCopyFromEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceCopyFromEndData) {
	span := trace.SpanFromContext(ctx)
	if data.Err == nil {
		span.SetAttributes(semconv.DBResponseReturnedRows(int(data.CommandTag.RowsAffected())))
	}
	endSpan(span, data.Err)
}

// TraceConnectStart 实现 pgx.ConnectTracer。
func (t *tracer) TraceConnectStart(ctx context.Context, _ pgx.TraceConnectStartData) context.Context {
	return t.start(ctx, "CONNECT", semconv.DBOperationName("CONNECT"))
}

// TraceConnectEnd 实现 pgx.ConnectTracer。
func (t *tracer) TraceConnectEnd(ctx context.Context, data pgx.TraceConnectEndData) {
	endSpan(trace.SpanFromContext(ctx), data.Err)
}

// endSpan 记录错误并结束 span。NotFound、AlreadyExists、InvalidArgument 属于预期内的业务结果，
// 只记录 SQLSTATE 而不标记为 Error（OBS-42）。
func endSpan(span trace.Span, err error) {
	defer span.End()
	if err == nil {
		return
	}
	if code := SQLState(err); code != "" {
		span.SetAttributes(semconv.DBResponseStatusCode(code))
	}
	switch errorx.CodeOf(MapError(err)) {
	case errorx.CodeNotFound, errorx.CodeAlreadyExists, errorx.CodeInvalidArgument:
		return
	default:
		span.RecordError(err)
		span.SetStatus(codes.Error, errorx.ReasonOf(MapError(err)))
	}
}

// queryAttrs 返回语句相关的属性。
func queryAttrs(sql string) []attribute.KeyValue {
	text := sql
	if len(text) > maxQueryTextLen {
		text = text[:maxQueryTextLen]
	}
	attrs := []attribute.KeyValue{semconv.DBQueryText(text)}
	if op := operation(sql); op != "" {
		attrs = append(attrs, semconv.DBOperationName(op))
	}
	if name := sqlcName(sql); name != "" {
		attrs = append(attrs, semconv.DBQuerySummary(name))
	}
	return attrs
}

// spanName 返回低基数的 span 名（OBS-40）：优先使用 sqlc 的查询名，其次使用 SQL 动词。
func spanName(sql string) string {
	if name := sqlcName(sql); name != "" {
		return name
	}
	if op := operation(sql); op != "" {
		return op
	}
	return "postgresql"
}

// sqlcName 从 sqlc 生成的 SQL 首行注释（-- name: GetDevice :one）中提取查询名。
func sqlcName(sql string) string {
	s := strings.TrimSpace(sql)
	rest, ok := strings.CutPrefix(s, "-- name:")
	if !ok {
		return ""
	}
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

// knownOperations 是可作为 span 名的 SQL 动词白名单。
var knownOperations = map[string]bool{
	"SELECT": true, "INSERT": true, "UPDATE": true, "DELETE": true, "WITH": true, "MERGE": true,
	"BEGIN": true, "COMMIT": true, "ROLLBACK": true, "SAVEPOINT": true, "RELEASE": true,
	"CREATE": true, "ALTER": true, "DROP": true, "TRUNCATE": true, "COPY": true, "LOCK": true,
	"SET": true, "SHOW": true, "VACUUM": true, "ANALYZE": true, "EXPLAIN": true, "CALL": true,
}

// operation 返回语句的首个关键字（跳过行注释），不在白名单内时返回空串。
func operation(sql string) string {
	s := strings.TrimSpace(sql)
	for strings.HasPrefix(s, "--") {
		i := strings.IndexByte(s, '\n')
		if i < 0 {
			return ""
		}
		s = strings.TrimSpace(s[i+1:])
	}
	end := strings.IndexFunc(s, func(r rune) bool { return r == ' ' || r == '\n' || r == '\t' || r == '(' || r == ';' })
	if end < 0 {
		end = len(s)
	}
	op := strings.ToUpper(s[:end])
	if knownOperations[op] {
		return op
	}
	return ""
}
