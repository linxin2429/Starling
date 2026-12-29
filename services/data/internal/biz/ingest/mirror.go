package ingest

import (
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func (m Message) owner() uuid.UUID {
	if m.Stable == schema.RuleExec {
		return m.RuleID
	}
	return m.DeviceID
}

func (m Message) validIDs() bool {
	if m.Mid == uuid.Nil || m.TenantID == uuid.Nil || m.Received.IsZero() {
		return false
	}
	if m.Stable == schema.RuleExec {
		return m.RuleID != uuid.Nil && m.DeviceID == uuid.Nil && m.ProductID == uuid.Nil
	}
	return m.DeviceID != uuid.Nil && m.ProductID != uuid.Nil
}

// WireDigests 记录一个消费批次的不可变正文摘要。先收齐再隔离同一 mid 的所有冲突项，
// 使最新值、普通列和镜像执行相同的冲突检查。零值即可使用。
type WireDigests struct {
	seen map[uuid.UUID][32]byte
	// Conflicts 包含在同一批中对应多个不同正文的 mid。
	Conflicts map[uuid.UUID]bool
}

// Add 仅收录已通过信封校验的真实事件。
func (d *WireDigests) Add(m *Message) {
	if m.Invalid != nil || m.Simulated || m.WireDigest == ([32]byte{}) {
		return
	}
	if d.seen == nil {
		d.seen = make(map[uuid.UUID][32]byte)
	}
	if old, ok := d.seen[m.Mid]; ok && old != m.WireDigest {
		if d.Conflicts == nil {
			d.Conflicts = make(map[uuid.UUID]bool)
		}
		d.Conflicts[m.Mid] = true
	}
	d.seen[m.Mid] = m.WireDigest
}

type pointKey struct {
	field string
	ms    int64
}

// ValidateSource 同时供归档和最新值消费使用，防止同批两条路径对资格冲突给出不同判定。
func (m Message) ValidateSource() error {
	if m.Source == nil || m.Source.Epoch.Version() != 7 || m.Source.Partition < 0 ||
		m.Source.Sequence <= 0 || m.Version <= 0 {
		return ErrInvalid
	}
	// 产品阈值由 processor 按已选版本判定。这里只排除任何产品都不可能合格的点。
	const maxLateness = 7 * 24 * time.Hour
	received := m.Received.UnixMilli()
	qualified := make(map[pointKey]*bool, len(m.Points))
	for _, pt := range m.Points {
		key := pointKey{pt.ID, pt.Time.UnixMilli()}
		if old, ok := qualified[key]; ok && !sameEligibility(old, pt.Eligible) {
			return ErrInvalid
		}
		age := received - key.ms
		if pt.Eligible != nil && *pt.Eligible && (m.Backfill || age < 0 || age > maxLateness.Milliseconds()) {
			return ErrInvalid
		}
		qualified[key] = pt.Eligible
	}
	return nil
}

func sameEligibility(a, b *bool) bool { return a == b || a != nil && b != nil && *a == *b }

func (m Message) mirrorRows(target schema.Target, cutoff time.Time, dir schema.Directory) ([]Row, error) {
	if err := m.ValidateSource(); err != nil {
		return nil, err
	}
	indices := make(map[time.Time]int)
	var rows []Row
	for _, p := range m.Points {
		prop := dir[p.ID]
		if p.Time.Before(cutoff) || p.Eligible == nil || !*p.Eligible || prop.Ext != 0 {
			continue
		}
		numerics := make(map[string]any)
		if err := assign(numerics, prop, p.Value); err != nil {
			return nil, err
		}
		for _, f := range prop.Columns {
			if !f.Numeric() {
				delete(numerics, f.Name)
			}
		}
		if len(numerics) == 0 {
			continue
		}
		at := p.Time.UTC().Truncate(time.Millisecond)
		i, ok := indices[at]
		if !ok {
			i = len(rows)
			indices[at] = i
			rows = append(rows, m.newMirrorRow(target, at))
		}
		for k, v := range numerics {
			rows[i].Values[k] = v
		}
	}
	return rows, nil
}

func (m Message) newMirrorRow(target schema.Target, at time.Time) Row {
	return Row{Device: m.Device, Target: target, At: at, Mid: m.Mid, Values: map[string]any{
		"mid": idgen.Compact(m.Mid), "receive_time": m.Received.UTC().Truncate(time.Millisecond),
		"source_partition": m.Source.Partition, "source_seq": m.Source.Sequence,
	}}
}
