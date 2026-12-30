package verify

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
)

// ErrDatabaseMissing 由只读查询适配器返回，区别于设备没有上传过数据。
var ErrDatabaseMissing = errors.New("设备库不存在")

type (
	key   struct{ product, kind string }
	table map[string]*ledger.Uplink
)

func (e *Engine) indexRows(rows []ledger.Uplink) (map[key]table, error) {
	base := e.span.Start / ledger.Window * ledger.Window
	n := int((e.span.End - base + ledger.Window - 1) / ledger.Window)
	all := map[key]table{}
	for i := range rows {
		u := &rows[i]
		p := e.devices[u.DeviceID]
		if p == nil || p.ProductID != u.ProductID || p.TenantID != u.TenantID || !validRow(u, base, n) {
			return nil, errors.New("上行记录的归属或窗口不正确")
		}
		k := key{p.ProductID, u.Kind}
		if all[k] == nil {
			all[k] = table{}
		}
		if all[k][u.DeviceID] != nil {
			return nil, errors.New("上行记录重复")
		}
		all[k][u.DeviceID] = u
	}
	for id, p := range e.products {
		kinds := []string{"property", "event"}
		switch {
		case p.NeedsExt:
			kinds = append(kinds, "ext")
		case len(all[key{id, "ext"}]) != 0:
			return nil, errors.New("未启用超长属性的产品含扩展计数记录")
		case e.outage:
			// 其他产品预期扩展行数为零，仍核对是否写入了不属于本产品的行。
			all[key{id, "ext"}] = nil
		}
		for _, kind := range kinds {
			if len(all[key{id, kind}]) != len(p.Devices) {
				return nil, errors.New("设备缺少上行计数记录")
			}
		}
	}
	return all, nil
}

func validRow(u *ledger.Uplink, base int64, n int) bool {
	if !slices.Contains([]string{"property", "event", "ext"}, u.Kind) || u.BaseMS != base {
		return false
	}
	return len(u.Acked) == n && len(u.Unresolved) == n && len(u.Rejected) == n &&
		len(u.Resent) == n && len(u.Replayed) == n &&
		len(u.IDSteps) == len(u.IDRows) && u.MaxAckedSeq >= 0 && u.MaxSentSeq >= u.MaxAckedSeq
}

func (e *Engine) uplink(rows []ledger.Uplink) (checker, error) {
	all, err := e.indexRows(rows)
	if err != nil {
		return nil, err
	}
	samples, err := e.Records.Samples()
	if err != nil {
		return nil, err
	}
	if len(samples) != e.samples {
		return nil, errors.New("抽样记录条数与分片清单不一致")
	}
	if e.plan != nil {
		return e.sampling(all, samples)
	}
	return func(ctx context.Context, r *Result) error {
		populated := map[string]bool{}
		for k, t := range all {
			p := e.products[k.product]
			nonempty, err := e.checkTable(ctx, r, p, t, k.kind)
			if err != nil {
				return err
			}
			if nonempty {
				populated[p.TenantID] = true
			}
		}
		if err := e.detectStorage(ctx, all, populated); err != nil {
			return err
		}
		e.checkSent(r)
		for i := range samples {
			if err := e.sample(ctx, r, &samples[i], all); err != nil {
				return err
			}
		}
		return nil
	}, nil
}

func (e *Engine) checkSent(r *Result) {
	if e.baseline || e.outage || e.columnSets {
		if r.Unresolved+r.Rejected+r.Excluded+e.unassigned > 0 {
			r.wrong(Issue{Kind: "uplink", Diagnosis: "验收含未确认、被拒绝或未归属的行"})
		}
		if r.Expected >= 10000 && e.samples == 0 {
			r.wrong(Issue{Kind: "sample", Diagnosis: "验收缺少抽样记录"})
		}
		r.requireRows("property")
		if !e.columnSets {
			r.requireRows("event")
		}
		if _, needsExt := r.RowsByKind["ext"]; e.outage || e.density && needsExt {
			r.requireRows("ext")
		}
	}
}

func (e *Engine) checkTable(ctx context.Context, r *Result, p *ledger.Product, t table, kind string) (bool, error) {
	base := e.span.Start / ledger.Window * ledger.Window
	populated := false
	expected, actual := r.Expected, r.Actual
	for first := base; first < e.span.End; first += 5 * ledger.Window {
		span := Span{max(e.span.Start, first), min(e.span.End, first+5*ledger.Window)}
		cells, err := e.TD.Counts(ctx, e.series(p, span), kind)
		if errors.Is(err, ErrDatabaseMissing) {
			return false, fmt.Errorf("%w: storage_db %s 不存在", ErrConfiguration, e.DB[p.TenantID])
		}
		if err != nil {
			return false, err
		}
		if len(cells) > 0 {
			populated = true
		}
		from := int((first - base) / ledger.Window)
		to := int((span.End - base + ledger.Window - 1) / ledger.Window)
		window := t
		if kind == "ext" && t == nil && len(cells) > 0 {
			window = e.emptyExt(p, cells, base, to)
		}
		if err := compareCells(r, window, cells, from, to, base); err != nil {
			return false, err
		}
	}
	r.recordRows(kind, r.Expected-expected, r.Actual-actual)
	return populated, nil
}

// 未启用扩展属性的产品若出现扩展行，只为实际命中的设备补零向量。
// 归属正确的行按多余处理，其他设备仍由 compareCells 拒绝。
func (e *Engine) emptyExt(p *ledger.Product, cells []Cell, base int64, to int) table {
	zero := make([]uint16, to)
	out := make(table, len(cells))
	for _, c := range cells {
		if e.devices[c.Device] == p && out[c.Device] == nil {
			out[c.Device] = &ledger.Uplink{
				DeviceID: c.Device, Kind: "ext", BaseMS: base,
				Acked: zero, Rejected: zero, Unresolved: zero, Resent: zero, Replayed: zero,
			}
		}
	}
	return out
}

type position struct {
	id    string
	index int
}

func compareCells(r *Result, t table, cells []Cell, from, to int, base int64) error {
	values := make(map[position]int64, len(cells))
	for _, c := range cells {
		i := int((c.MS - base) / ledger.Window)
		pos := position{c.Device, i}
		_, exists := values[pos]
		if exists || i < from || i >= to || c.MS%ledger.Window != 0 || c.Rows < 0 || t[c.Device] == nil {
			return errors.New("时序分组含重复、未知设备或越界窗口")
		}
		values[pos] = c.Rows
	}
	for id, u := range t {
		for i := from; i < to; i++ {
			compareCell(r, u, i, values[position{id, i}])
		}
	}
	return nil
}

func compareCell(r *Result, u *ledger.Uplink, i int, actual int64) {
	acked := int64(u.Acked[i])
	limit := acked + int64(u.Unresolved[i])
	r.Unresolved += int64(u.Unresolved[i])
	r.Rejected += int64(u.Rejected[i])
	r.Resent += int64(u.Resent[i])
	r.Replayed += int64(u.Replayed[i])
	if u.Kind != "property" {
		limit += int64(u.Resent[i])
	}
	if slices.Contains(u.Excluded, i) {
		r.Excluded++
		return
	}
	r.Compared++
	r.Actual += actual
	r.Expected += acked
	issue := Issue{Device: u.DeviceID, Kind: u.Kind, At: u.BaseMS + int64(i)*ledger.Window, Actual: actual}
	switch {
	case actual < acked:
		r.Missing += acked - actual
		r.retry = true
		issue.Expected = acked
		r.issue(issue)
	case actual > limit:
		r.Extra += actual - limit
		issue.Expected = limit
		r.issue(issue)
	}
}

// 只有整个租户没有任何数据且存在已确认采样时才探测其他标准设备库。
func (e *Engine) detectStorage(ctx context.Context, all map[key]table, populated map[string]bool) error {
	for k, t := range all {
		p := e.products[k.product]
		if populated[p.TenantID] {
			continue
		}
		if err := e.detectProduct(ctx, p, t, k.kind); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) detectProduct(ctx context.Context, p *ledger.Product, t table, kind string) error {
	for start := range confirmedWindows(t) {
		span := Span{max(e.span.Start, start), min(e.span.End, start+5*ledger.Window)}
		for _, db := range e.TD.Databases() {
			if db == e.DB[p.TenantID] {
				continue
			}
			query := e.series(p, span)
			query.DB = db
			rows, err := e.TD.Counts(ctx, query, kind)
			if errors.Is(err, ErrDatabaseMissing) {
				continue
			}
			if err != nil {
				return err
			}
			if len(rows) > 0 {
				return fmt.Errorf("%w: 租户 %s 的实际数据位于 %s", ErrConfiguration, p.TenantID, db)
			}
		}
	}
	return nil
}

func confirmedWindows(t table) map[int64]bool {
	windows := map[int64]bool{}
	for _, row := range t {
		for i, n := range row.Acked {
			if n > 0 {
				windows[row.BaseMS+int64(i/5)*5*ledger.Window] = true
			}
		}
	}

	return windows
}
