// Package verify 将模拟器记录与只读时序数据、北向查询结果逐项对照。
package verify

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/identity"
)

// ErrConfiguration 表示无法依靠当前配置进行核对，不能判为数据缺失。
var ErrConfiguration = errors.New("核对配置不匹配")

// Source 是分片汇总后的只读记录接口。
type Source interface {
	Uplinks() ([]ledger.Uplink, error)
	Samples() ([]ledger.Sample, error)
	Connections() ([]ledger.Connection, error)
	Downlinks() ([]ledger.Downlink, error)
}

// Platform 是按租户签名的北向读接口。
type Platform interface {
	Latest(ctx context.Context, tenant string, ids []string) (map[string]int64, error)
	Commands(ctx context.Context, tenant string, span Span, token string) ([]Command, string, error)
	Command(ctx context.Context, tenant, id string) (*Command, error)
	Online(ctx context.Context, tenant string, keys []string, token string, size int) (
		ids []string, total int, next string, err error,
	)
}

// Span 表示半开的毫秒查询区间。
type Span struct{ Start, End int64 }

// Series 给出每条查询必须携带的库、租户、产品和时间范围。
type Series struct {
	DB, Tenant, Product string
	Span
	Devices int
}

// Cell 是按子表与自然分钟分组的行计数。
type Cell struct {
	Device   string
	MS, Rows int64
}

// Point 是用于还原属性缺口的时序采样。
type Point struct{ MS, Seq int64 }

// Trace 通过设备消息 ID 关联处理记录与事件。Dropped 表示报文成功但有数据点被丢弃。
type Trace struct {
	ID, Mid, Method    string
	Code, Events       int
	Duplicate, Dropped bool
}

// Store 的查询只在核对时执行，不能落库或执行 DDL。
type Store interface {
	Databases() []string
	Counts(ctx context.Context, s Series, kind string) ([]Cell, error)
	Points(ctx context.Context, s Series, id string) ([]Point, error)
	Traces(ctx context.Context, s Series, id, message string) ([]Trace, error)
	Events(ctx context.Context, s Series, id string, mids []string) (map[string]int, error)
	EventTimes(ctx context.Context, s Series, id string) ([]int64, error)
	Archive(ctx context.Context, s Series) ([]Command, error)
	Statuses(ctx context.Context, s Series, includeOnline bool) ([]Status, error)
}

// Options 为一次核对的参数。At 为状态判定时刻，Wait 仅用于等异步写入收敛。
type Options struct {
	Kind, Fault string
	Degraded    map[string]int64
	At          time.Time
	Wait        time.Duration
	Watch       bool
	Progress    func(*Result) error
}

// Issue 保留有限的错误定位样例，完整的异常数由 Result 的各计数给出。
type Issue struct {
	Device    string `json:"device_id,omitempty"`
	Kind      string `json:"kind"`
	At        int64  `json:"window_ms,omitempty"`
	Expected  int64  `json:"expected"`
	Actual    int64  `json:"actual"`
	Seq       int64  `json:"seq,omitempty"`
	ID        string `json:"id,omitempty"`
	Mid       string `json:"mid,omitempty"`
	Diagnosis string `json:"diagnosis,omitempty"`
}

// Observation 记录检查时刻的平台与设备在线数量。
type Observation struct {
	At        int64 `json:"at_ms"`
	Connected int   `json:"connected"`
	Online    int   `json:"online"`
}

// RowCounts 记录一类已核对的发送侧与落库行数。上行期望值只包含已确认的行。
type RowCounts struct {
	Expected int64 `json:"expected"`
	Actual   int64 `json:"actual"`
}

// Result 是可机读的核对结论。退出码 4 表示该运行无效。
type Result struct {
	CommandMinutes   []CommandMinute      `json:"command_minutes,omitempty"`
	Sampling         []SampleTotals       `json:"sampling,omitempty"`
	RowsByKind       map[string]RowCounts `json:"rows_by_kind,omitempty"`
	Kind             string               `json:"kind"`
	ExitCode         int                  `json:"exit_code"`
	Missing          int64                `json:"missing"`
	Extra            int64                `json:"extra"`
	Mismatch         int64                `json:"mismatch"`
	Unresolved       int64                `json:"unresolved"`
	Rejected         int64                `json:"rejected"`
	Resent           int64                `json:"resent"`
	Replayed         int64                `json:"replayed"`
	Excluded         int64                `json:"excluded"`
	Samples          int                  `json:"samples"`
	Devices          int                  `json:"devices"`
	Compared         int64                `json:"compared"`
	Connected        int                  `json:"connected"`
	Online           int                  `json:"online"`
	Repeated         int                  `json:"repeated_ids"`
	RepeatedExecuted int                  `json:"repeated_executed_ids"`
	Expected         int64                `json:"expected"`
	Actual           int64                `json:"actual"`
	Observations     []Observation        `json:"observations"`
	Issues           []Issue              `json:"issues"`
	Reason           string               `json:"reason,omitempty"`
	retry            bool
}

// 每个产品或状态类别只更新一次分类结果，避免逐设备逐分钟重复更新 map。
func (r *Result) recordRows(kind string, expected, actual int64) {
	if r.RowsByKind == nil {
		r.RowsByKind = make(map[string]RowCounts)
	}
	rows := r.RowsByKind[kind]
	rows.Expected += expected
	rows.Actual += actual
	r.RowsByKind[kind] = rows
}

func (r *Result) requireRows(kinds ...string) {
	for _, kind := range kinds {
		if r.RowsByKind[kind].Expected == 0 {
			r.wrong(Issue{Kind: kind, Diagnosis: "验收场景缺少预定类别的发送记录"})
		}
	}
}

func (r *Result) issue(i Issue) {
	if len(r.Issues) < 100 {
		r.Issues = append(r.Issues, i)
	}
}

func (r *Result) wrong(i Issue) {
	r.Mismatch++
	r.issue(i)
}

func (r *Result) finish() {
	if r.ExitCode == 0 && (r.Missing+r.Extra+r.Mismatch > 0) {
		r.ExitCode = 3
	}
}

// Engine 保存一个运行的不可变索引。所有核对均按登记过的租户及设备进行。
type Engine struct {
	density                               bool
	plan                                  *scenario.Sampling
	phases                                []scenario.Period
	Records                               Source
	API                                   Platform
	TD                                    Store
	Clock                                 clock.Clock
	DB                                    map[string]string
	products                              map[string]*ledger.Product
	devices                               map[string]*ledger.Product
	tenants                               map[string][]string
	span                                  Span
	baseline, invalid, outage, columnSets bool
	samples                               int
	unassigned                            int64
}

// New 核对跨分片的设备归属，避免同一设备出现两次或跨租户拼接标识。
func New(runs []ledger.Run, db map[string]string, clk clock.Clock) (*Engine, error) {
	if len(runs) == 0 {
		return nil, errors.New("运行清单为空")
	}
	density := runs[0].Scenario == "p2-connector-density"
	e := &Engine{
		plan: runs[0].Sampling, phases: runs[0].Phases,
		DB: db, Clock: clk, span: Span{runs[0].StartMS, runs[0].EndMS},
		density: density,
		baseline: density || slices.Contains(
			[]string{"p2-baseline", "p2-baseline-single", "p2-baseline-10k"}, runs[0].Scenario),
		outage:     runs[0].Scenario == "p2-tdengine-outage",
		columnSets: runs[0].Scenario == "p2-data-column-sets",
		products:   map[string]*ledger.Product{}, devices: map[string]*ledger.Product{}, tenants: map[string][]string{},
	}
	for i := range runs {
		run := &runs[i]
		if run.Samples < 0 || run.Unassigned < 0 || !e.sameRun(run, runs[0].Scenario) {
			return nil, errors.New("运行清单中的场景、时间范围或计数不正确")
		}
		e.samples += run.Samples
		e.unassigned += run.Unassigned
		if run.Valid != nil && !*run.Valid {
			e.invalid = true
		}
		n := 0
		for j := range run.Products {
			p := &run.Products[j]
			if err := e.index(p); err != nil {
				return nil, err
			}
			n += len(p.Devices)
		}
		if n != run.Devices {
			return nil, errors.New("分片清单中的设备数不一致")
		}
	}
	if err := e.validatePlan(runs); err != nil {
		return nil, err
	}
	return e, nil
}

func (e *Engine) sameRun(run *ledger.Run, name string) bool {
	return run.Scenario == name && run.StartMS == e.span.Start && run.EndMS == e.span.End &&
		run.EndMS > run.StartMS && (!e.density || slices.Equal(run.Phases, e.phases))
}

func validID(s string) bool {
	id, err := idgen.Parse(s)
	return err == nil && s == id.String()
}

func (e *Engine) index(p *ledger.Product) error {
	if e.DB[p.TenantID] == "" || !validID(p.ProductID) || !validID(p.TenantID) ||
		identity.ValidateProductKey(p.ProductKey) != nil || p.DebounceMS < 0 {
		return fmt.Errorf("%w: 运行清单中的产品或账号非法", ErrConfiguration)
	}
	stored := e.products[p.ProductID]
	if stored == nil {
		unique := *p
		unique.Devices = nil
		unique.Slots = nil
		stored = &unique
		e.products[p.ProductID] = stored
		e.tenants[p.TenantID] = append(e.tenants[p.TenantID], p.ProductKey)
	}
	if p.TenantID != stored.TenantID || p.ProductKey != stored.ProductKey || p.DebounceMS != stored.DebounceMS ||
		p.NeedsExt != stored.NeedsExt {
		return errors.New("不同分片中的产品归属不一致")
	}
	if !e.validSlots(p) {
		return errors.New("设备清单与双属性采样位置不一致")
	}
	stored.Slots = append(stored.Slots, p.Slots...)
	for _, id := range p.Devices {
		if !validID(id) || e.devices[id] != nil {
			return errors.New("运行清单中有非法或重复设备")
		}
		e.devices[id] = stored
		stored.Devices = append(stored.Devices, id)
	}
	return nil
}

func (e *Engine) series(p *ledger.Product, span Span) Series {
	return Series{DB: e.DB[p.TenantID], Tenant: p.TenantID, Product: p.ProductID, Span: span, Devices: len(p.Devices)}
}

func (e *Engine) delay(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := e.Clock.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C():
		return nil
	}
}

// HasInvalidShard 表示至少一个分片未通过运行检查，此时无需建立外部连接。
func (e *Engine) HasInvalidShard() bool { return e.invalid }

// Check 在出现缺失数据或异步状态未收敛时，按 15 秒间隔重试，并保留最后一次结果。
func (e *Engine) Check(ctx context.Context, o Options) (*Result, error) {
	if o.Wait < 0 || !slices.Contains([]string{"uplink", "downlink", "latest", "presence", "offline"}, o.Kind) {
		return nil, ErrConfiguration
	}
	if e.HasInvalidShard() {
		return &Result{Kind: o.Kind, ExitCode: 4, Reason: "分片无效"}, nil
	}
	if o.At.IsZero() {
		o.At = e.Clock.Now()
	}
	if err := e.delay(ctx, e.Clock.Until(o.At)); err != nil {
		return nil, err
	}
	if o.Kind == "presence" {
		return e.presence(ctx, o)
	}
	check, err := e.prepare(ctx, o)
	if err != nil {
		return nil, err
	}
	return e.repeat(ctx, check, o)
}

func (e *Engine) repeat(ctx context.Context, check checker, o Options) (*Result, error) {
	end := e.Clock.Now().Add(o.Wait)
	for {
		r := &Result{Kind: o.Kind, Devices: len(e.devices)}
		if err := check(ctx, r); err != nil {
			return nil, err
		}
		r.finish()
		left := e.Clock.Until(end)
		if !r.retry || left <= 0 || r.ExitCode == 4 {
			if o.Kind == "uplink" && r.Missing > 0 && e.plan == nil {
				if err := e.diagnose(ctx, r); err != nil {
					return nil, err
				}
			}
			return r, nil
		}
		if err := e.delay(ctx, min(15*time.Second, left)); err != nil {
			return nil, err
		}
	}
}

type checker func(context.Context, *Result) error

func (e *Engine) prepare(ctx context.Context, o Options) (checker, error) {
	switch o.Kind {
	case "offline":
		return e.offline(ctx, o)
	case "downlink":
		return e.downlink()
	case "latest", "uplink":
		rows, err := e.Records.Uplinks()
		if err != nil {
			return nil, err
		}
		if o.Kind == "latest" {
			return e.latest(rows)
		}
		return e.uplink(rows)
	default:
		return nil, ErrConfiguration
	}
}

func (e *Engine) validSlots(p *ledger.Product) bool {
	if e.plan == nil {
		return len(p.Slots) == 0
	}
	return len(p.Devices) > 0 && len(p.Devices) == len(p.Slots) && !p.NeedsExt
}
