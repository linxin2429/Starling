package ingest

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// uniqueTags 同一子表的设备标签不可更改。批内任意两条有效消息冲突时，
// 该设备整组拒绝，避免先后顺序或二分重试决定所属租户。
func uniqueTags(messages []Message) map[uuid.UUID]Device {
	tags := make(map[uuid.UUID]Device, len(messages))
	for i := range messages {
		m := &messages[i]
		if m.Invalid != nil || (m.Simulated && m.Stable != schema.Messages) {
			continue
		}
		key := m.owner()
		if prev, ok := tags[key]; ok && prev != m.Device {
			tags[key] = Device{}
			continue
		}
		tags[key] = m.Device
	}
	return tags
}

// Prepare 分别校验消息再拆行，同批中的坏数据不影响其他消息。
func (p Planner) Prepare(ctx context.Context, messages []Message) ([]Row, []Result) {
	rows, results, _ := p.prepare(ctx, messages)
	return rows, results
}

type batchPlan struct {
	Planner
	fixed  map[string][]schema.Column
	checks modelChecks
	index  int
}

func newBatchPlan(p Planner) batchPlan {
	// 每次消费单独保存固定表定义及待核实目录，避免并发批次共享可变状态。
	plan := batchPlan{Planner: p, fixed: make(map[string][]schema.Column)}
	if p.Models != nil {
		plan.checks = make(modelChecks)
	}
	return plan
}

func (p Planner) prepare(ctx context.Context, messages []Message) ([]Row, []Result, modelChecks) {
	var tags map[uuid.UUID]Device
	var digests WireDigests
	if len(messages) > 1 {
		tags = uniqueTags(messages)
		for i := range messages {
			digests.Add(&messages[i])
		}
	}
	plan := newBatchPlan(p)
	parts := make([]Part, 0, len(messages))
	rows := make([]Row, 0, len(messages))
	results := make([]Result, len(messages))
	for i := range messages {
		m := &messages[i]
		switch {
		case m.Invalid != nil:
			results[i] = Result{Outcome: Invalid, Err: m.Invalid}
		case m.NoWrite || m.Simulated && m.Stable != schema.Messages:
			continue
		case digests.Conflicts[m.Mid] || tags != nil && tags[m.owner()] != m.Device:
			results[i] = Result{Outcome: Invalid, Err: ErrInvalid}
		default:
			plan.index = i
			planned, err := plan.plan(ctx, *m, rows, &results[i])
			if err != nil {
				failed := failure(err)
				failed.Discarded, failed.RawThrough = results[i].Discarded, results[i].RawThrough
				results[i] = failed
				continue
			}
			for j := len(rows); j < len(planned); j++ {
				at := len(parts)
				parts = append(parts, Part{Index: i, Values: planned[j].Values})
				// Merge 会向 Parts 追加来源，必须把容量切到当前行末尾。
				planned[j].Parts = parts[at : at+1 : at+1]
			}
			rows = planned
		}
	}
	if plan.checks.verify(ctx, p.Models, results) {
		rows = slices.DeleteFunc(rows, func(row Row) bool {
			return results[row.Parts[0].Index].Outcome != Skipped
		})
	}
	return rows, results, plan.checks
}

func (p *batchPlan) plan(ctx context.Context, m Message, rows []Row, result *Result) ([]Row, error) {
	if !m.validIDs() {
		return nil, ErrInvalid
	}
	db, err := p.database(ctx, m)
	if err != nil {
		return nil, fmt.Errorf("设备路由: %w", err)
	}
	cutoff := db.Since(p.Clock.Now()).Add(24 * time.Hour).UTC().Truncate(time.Millisecond)
	if m.Stable == "" {
		planned, err := p.properties(ctx, m, db, cutoff, result)
		if err != nil {
			return nil, err
		}
		return append(rows, planned...), nil
	}
	if m.At.IsZero() {
		return nil, ErrInvalid
	}
	columns, ok := p.fixed[m.Stable]
	if !ok {
		columns = schema.Fixed(m.Stable)
		p.fixed[m.Stable] = columns
	}
	switch m.Stable {
	case schema.DeviceLogs:
		return m.logRows(rows, db, cutoff, columns)
	case schema.Events, schema.JobLogs, schema.OtaLogs:
		if m.At.Before(db.RawSince(m.Received)) {
			if m.Stable == schema.Events {
				result.discardRaw(m.At)
			} else {
				result.Discarded = 1
			}
			return nil, ErrExpired
		}
	}
	if m.At.Before(cutoff) {
		return nil, ErrExpired
	}
	row, err := m.fixed(db.Name, columns)
	if err != nil {
		return nil, err
	}
	return append(rows, row), nil
}

func (m Message) logRows(rows []Row, db route.Database, cutoff time.Time, columns []schema.Column) ([]Row, error) {
	if len(m.Lines) == 0 {
		return nil, ErrInvalid
	}
	since := db.RawSince(m.Received)
	for i, line := range m.Lines {
		if line.At.IsZero() || line.Mid == uuid.Nil {
			return nil, ErrInvalid
		}
		m.At, m.Mid, m.Values = line.At, line.Mid, line.Values
		if line.At.Before(since) {
			m.At = m.Received.Add(time.Duration(i) * time.Millisecond)
		}
		if m.At.Before(cutoff) {
			return nil, ErrExpired
		}
		row, err := m.fixed(db.Name, columns)
		if err != nil {
			return nil, err
		}
		if line.At.Before(since) {
			row.Values["time_corrected"] = true
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func (p Planner) database(ctx context.Context, m Message) (route.Database, error) {
	switch m.Stable {
	case schema.RuleExec:
		return p.Ops, nil
	case schema.Messages, schema.Connections:
		return p.Trace, nil
	case schema.Commands:
		return p.Routes.Select(ctx, m.TenantID, m.At)
	default:
		return p.Routes.Select(ctx, m.TenantID, m.Received)
	}
}

func (m Message) fixed(database string, columns []schema.Column) (Row, error) {
	if len(columns) == 0 {
		return Row{}, ErrInvalid
	}
	values := make(map[string]any, len(columns)-1)
	values["mid"] = idgen.Compact(m.Mid)
	for _, c := range columns[2:] {
		v := m.Values[c.Name]
		if c.Width > 0 && v != nil {
			if !fits(v, c.Width) {
				return Row{}, fmt.Errorf("%w: %s 超过声明宽度", ErrInvalid, c.Name)
			}
		}
		values[c.Name] = v
	}
	return Row{
		Device: m.Device, RuleID: m.RuleID, Target: schema.Target{Database: database, Stable: m.Stable},
		At: m.At.UTC().Truncate(time.Millisecond), Mid: m.Mid, Revision: m.Revision, Values: values,
	}, nil
}

func fits(v any, width int) bool {
	switch s := v.(type) {
	case string:
		return len(s) <= width
	case []byte:
		return len(s) <= width
	default:
		return false
	}
}

func (p *batchPlan) properties(
	ctx context.Context, m Message, db route.Database, cutoff time.Time, result *Result,
) ([]Row, error) {
	since := db.RawSince(m.Received)
	ids, err := m.propertyIDs(since, cutoff, result)
	if err != nil {
		return nil, err
	}
	if cutoff.Before(since) {
		cutoff = since
	}
	return p.writeProperties(ctx, m, db, cutoff, ids)
}

func (m Message) propertyIDs(since, cutoff time.Time, result *Result) ([]string, error) {
	if len(m.Points) == 0 {
		return nil, ErrInvalid
	}
	ids := make([]string, 0, len(m.Points))
	for _, point := range m.Points {
		if point.ID == "" || len(point.ID) > 64 || point.Time.IsZero() {
			return nil, ErrInvalid
		}
		if point.Time.Before(since) {
			result.discardRaw(point.Time)
		} else if !point.Time.Before(cutoff) {
			ids = append(ids, point.ID)
		}
	}
	if len(ids) == 0 || m.Source != nil && len(ids)+result.Discarded != len(m.Points) {
		return nil, ErrExpired
	}
	return ids, nil
}

func (p *batchPlan) writeProperties(ctx context.Context, m Message, db route.Database,
	cutoff time.Time, ids []string,
) ([]Row, error) {
	key := schema.Key{TenantID: m.TenantID, ProductID: m.ProductID}
	dir, err := p.Schemas.ForWrite(ctx, key, m.Version, ids)
	if err != nil {
		return nil, fmt.Errorf("定位属性列: %w", err)
	}
	if !compatible(dir, ids, m.Version) {
		return nil, ErrInvalid
	}
	ordinary, err := m.propertyRows(schema.ProductTable(db.Name, key), cutoff, dir)
	if err != nil {
		return nil, err
	}
	if m.Source == nil {
		p.checks.add(p.index, &m, dir, cutoff)
		return ordinary, nil
	}
	mirror, err := m.mirrorRows(schema.MirrorTable(db.Name, key), cutoff, dir)
	if err != nil {
		return nil, err
	}
	p.checks.add(p.index, &m, dir, cutoff)
	return append(ordinary, mirror...), nil
}

func compatible(dir schema.Directory, ids []string, version int64) bool {
	for _, id := range ids {
		if prop := dir[id]; prop.Frozen || version > 0 && version < prop.CompatibleSince {
			return false
		}
	}
	return true
}

func (m Message) propertyRows(table schema.Target, cutoff time.Time, dir schema.Directory) ([]Row, error) {
	indices := make(map[time.Time]int)
	var rows []Row
	for _, point := range m.Points {
		if point.Time.Before(cutoff) {
			continue
		}
		prop := dir[point.ID]
		at := point.Time.UTC().Truncate(time.Millisecond)
		if prop.Ext != 0 {
			row, err := m.extRow(table.Database, prop, point, at)
			if err != nil {
				return nil, err
			}
			rows = append(rows, row)
			continue
		}
		i, ok := indices[at]
		if !ok {
			i = len(rows)
			indices[at] = i
			rows = append(rows, Row{Device: m.Device, Target: table, At: at, Values: make(map[string]any)})
		}
		if err := assign(rows[i].Values, prop, point.Value); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

func (m Message) extRow(db string, p schema.Property, point Point, at time.Time) (Row, error) {
	value, err := extension(p, point.Value)
	if err != nil {
		return Row{}, err
	}
	mid := ExtensionID(m.Mid, p.ID)
	return Row{
		Device: m.Device, Target: schema.Target{Database: db, Stable: schema.Extension},
		At: at, Mid: mid, Values: map[string]any{"prop_id": p.ID, "mid": idgen.Compact(mid), "value": value},
	}, nil
}

type rowKey struct {
	target    schema.Target
	mid, rule uuid.UUID
	device    Device
	at        time.Time
}

// Merge 在普通属性表按采样毫秒合并，镜像与归档还要有相同的 mid，保留每条消息的来源。
func Merge(rows []Row) []Row {
	if len(rows) < 2 {
		return rows
	}
	for i := range rows {
		if rows[i].Target.Product != (schema.Key{}) || rows[i].Target.Stable == schema.RuleExec {
			return mergeProperties(rows)
		}
	}
	return rows
}

func mergeProperties(rows []Row) []Row {
	indices := make(map[rowKey]int, len(rows))
	result := make([]Row, 0, len(rows))
	for i := range rows {
		r := &rows[i]
		if r.Target.Product == (schema.Key{}) && r.Target.Stable != schema.RuleExec {
			result = append(result, *r)
			continue
		}
		key := rowKey{target: r.Target, device: r.Device, at: r.At, mid: r.Mid, rule: r.RuleID}
		index, ok := indices[key]
		if !ok {
			indices[key] = len(result)
			result = append(result, *r)
			continue
		}
		dst := &result[index]
		if len(dst.Parts) == 1 {
			dst.Values = maps.Clone(dst.Values)
		}
		maps.Copy(dst.Values, r.Values)
		dst.Parts = append(dst.Parts, r.Parts...)
	}
	return result
}
