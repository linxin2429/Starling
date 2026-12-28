package schema

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
)

// Inspector 不过滤非平台表名与列类型。
type Inspector interface {
	Names(ctx context.Context, database string) ([]string, error)
	Actual(ctx context.Context, t Target) (cols, tags []Column, err error)
}

// Expected 提供已在 DDL 之前提交的期望结构。
type Expected interface {
	Registered(ctx context.Context, database string) (map[string]map[string]string, error)
}

// Drift 指出一处需要人工排查的结构差异，只有 Kind 用作指标标签。
type Drift struct {
	Database, Stable, Column, Kind string
}

// Checker 由当届 leader 串行执行；依赖故障保留该库上轮计数，失去领导权清除全部状态。
type Checker struct {
	Clock     clock.Clock
	Interval  time.Duration
	Databases []string
	Tables    Inspector
	Registry  Expected
	Report    func(Drift)
	Update    func(counts map[string]int, complete bool)
	last      map[string]map[string]int
}

type actualTable struct {
	name          string
	columns, tags []Column
}

// Check 串行读取各库的实际结构，最后才取对应的登记快照，避免并发加列导致误报。
func (c *Checker) Check(ctx context.Context) error {
	if c.last == nil {
		c.last = make(map[string]map[string]int)
	}
	ticker := c.Clock.NewTicker(time.Second / 50)
	defer ticker.Stop()
	var failures []error
	for _, db := range c.Databases {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		drifts, err := c.database(ctx, db, ticker.C())
		if err != nil {
			failures = append(failures, fmt.Errorf("核对库 %s: %w", db, err))
			continue
		}
		counts := make(map[string]int)
		for _, drift := range drifts {
			counts[drift.Kind]++
			c.Report(drift)
		}
		c.last[db] = counts
	}
	total := map[string]int{"stable": 0, "column": 0, "tag": 0, "width": 0}
	for _, counts := range c.last {
		for kind, n := range counts {
			total[kind] += n
		}
	}
	c.Update(total, len(failures) == 0)
	return errors.Join(failures...)
}

func (c *Checker) database(ctx context.Context, db string, ticks <-chan time.Time) ([]Drift, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-ticks:
	}
	names, err := c.Tables.Names(ctx, db)
	if err != nil {
		return nil, err
	}
	tables := make([]actualTable, 0, len(names))
	for _, name := range names {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticks:
		}
		cols, tags, err := c.Tables.Actual(ctx, Target{Database: db, Stable: name})
		if err != nil {
			return nil, fmt.Errorf("读取实际结构 %s: %w", name, err)
		}
		tables = append(tables, actualTable{name, cols, tags})
	}
	expected, err := c.Registry.Registered(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("读取登记: %w", err)
	}
	var drifts []Drift
	for _, table := range tables {
		drifts = append(drifts, table.drift(db, expected[table.name])...)
	}
	return drifts, nil
}

func (t actualTable) drift(db string, expected map[string]string) []Drift {
	if expected == nil {
		return []Drift{{Database: db, Stable: t.name, Kind: "stable"}}
	}
	var found []Drift
	add := func(col, kind string) {
		found = append(found, Drift{Database: db, Stable: t.name, Column: col, Kind: kind})
	}
	for _, col := range t.columns {
		want, err := ParseType(col.Name, expected[col.Name])
		switch {
		case err != nil || want.Kind != col.Kind:
			add(col.Name, "column")
		case col.Width > want.Width:
			add(col.Name, "width")
		}
	}
	wantTags := Target{Stable: t.name}.Tags()
	for i := 0; i < max(len(t.tags), len(wantTags)); i++ {
		switch {
		case i >= len(t.tags):
			add(wantTags[i].Name, "tag")
		case i >= len(wantTags) || t.tags[i] != wantTags[i]:
			add(t.tags[i].Name, "tag")
		}
	}
	return found
}

// Run 在当选后立即核对，再按配置的周期重复。
func (c *Checker) Run(ctx context.Context, report func(error)) {
	ticker := c.Clock.NewTicker(c.Interval)
	defer ticker.Stop()
	for {
		if err := c.Check(ctx); err != nil && ctx.Err() == nil {
			report(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
		}
	}
}
