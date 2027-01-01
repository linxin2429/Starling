package tdengine

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/archive"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func archiveQuery(tenant, rule uuid.UUID) *tdx.Query {
	return tdx.NewQuery(schema.OpsDatabase, schema.RuleExec).Tenant(idgen.Compact(tenant)).
		Where("rule_id", tdx.OpEq, idgen.Compact(rule))
}

// Digests 一次仅读取归档主键和可信摘要。比请求多取一行以检测截断。
func (q Queries) Digests(ctx context.Context, r archive.DigestRead, p query.Pending) ([]archive.Digest, error) {
	ids := make([]string, len(r.IDs))
	for i, id := range r.IDs {
		ids[i] = idgen.Compact(id)
	}
	stmt := archiveQuery(r.TenantID, r.RuleID).Select(tdx.Col("ts"), tdx.Col("mid"), tdx.Col("wire_digest")).
		TimeRange(r.Start, r.End).WhereIn("mid", ids...).Limit(len(ids) + 1)
	t := schema.Target{Database: schema.OpsDatabase, Stable: schema.RuleExec}
	return q.scoped(t).strictRead(ctx, stmt, p, func(rows *sql.Rows) (archive.Digest, error) {
		var x archive.Digest
		var mid string
		if err := rows.Scan(&x.TS, &mid, &x.SHA256); err != nil {
			return x, fmt.Errorf("读取归档摘要: %w", err)
		}
		id, err := idgen.FromCompact(mid)
		x.MID = id
		return x, err
	})
}

// Records 固定按租户和规则过滤，附加条件只对已解析的 UUID 取交集。
func (q Queries) Records(ctx context.Context, r archive.Read, p query.Pending) ([]archive.Record, error) {
	stmt := archiveQuery(r.TenantID, r.RuleID)
	cols := schema.Fixed(schema.RuleExec)
	for _, col := range cols[:len(cols)-1] {
		stmt.Select(tdx.Col(col.Name))
	}
	for _, f := range []struct {
		column string
		id     uuid.UUID
	}{
		{"input_mid", r.InputMID},
		{"root_mid", r.RootMID},
		{"version_id", r.VersionID},
		{"execution_id", r.ExecutionID},
	} {
		if f.id != uuid.Nil {
			stmt.Where(f.column, tdx.OpEq, idgen.Compact(f.id))
		}
	}
	withPage(stmt, r.Page, "mid")
	t := schema.Target{Database: schema.OpsDatabase, Stable: schema.RuleExec}
	return q.scoped(t).strictRead(ctx, stmt, p, scanRecordSummary)
}

func scanRecordSummary(rows *sql.Rows) (archive.Record, error) {
	var x archive.Record
	var node, reason sql.NullString
	var values [9]sql.NullString
	args := make([]any, 1, 20)
	args[0] = &x.TS
	for i := range values {
		args = append(args, &values[i])
	}
	args = append(args, &x.Revision, &x.Hop, &x.State, &x.Source, &x.DurationMS, &x.ActionCount, &x.FailedCount,
		&x.Restricted, &node, &reason)
	if err := rows.Scan(args...); err != nil {
		return x, fmt.Errorf("读取规则执行归档: %w", err)
	}
	x.Node, x.Reason = node.String, reason.String
	ids := []*uuid.UUID{
		&x.MID, &x.ExecutionID, &x.BindingID, &x.VersionID, &x.InputMID, &x.RootMID, &x.CausationMID,
		&x.DeviceID, &x.ActionID,
	}
	for i, id := range ids {
		if i >= 6 && !values[i].Valid {
			continue
		}
		v, err := idgen.FromCompact(values[i].String)
		if err != nil || v == uuid.Nil {
			return x, biz.ErrUnavailable
		}
		*id = v
	}
	if x.MID.Version() != 7 || x.Revision < 1 || x.DurationMS < 0 || x.Hop < 0 || x.Hop > 8 ||
		x.FailedCount < 0 || x.ActionCount < x.FailedCount {
		return x, biz.ErrUnavailable
	}
	return x, nil
}
