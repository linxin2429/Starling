package data

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

const (
	// maxGroup 是一个事务合并的写入上限，使单个事务保持在几十毫秒内。
	maxGroup = 128
	// groupTimeout 是一个合并事务的时限，与发起者的 ctx 无关：事务同时承载其他调用方的写入。
	groupTimeout = 10 * time.Second
)

var errInterrupted = errors.New("command: 合并写入中断")

// write 是一次等待提交的写入。
type write struct {
	// ref 是需要锁定的指令，ID 为空表示只新增记录。
	ref biz.Ref
	// apply 依据锁定后的内容计算并排队写入，返回指令是否需要写回。整个事务因其他写入而回滚时会重新执行。
	apply func(p *db.Pipeline, c *biz.Command) (bool, error)
	// by 是写回指令时的更新者。
	by  string
	err error
	// turn 收到 true 表示由本写入的调用方执行下一个事务，收到 false 表示 err 已有结果。
	turn chan bool
}

// writeGroups 把同一租户同时等待的写入合并到一个事务。每个租户同时只有一个事务在执行，由其中一个调用方负责，
// 期间到达的写入组成下一个事务。没有并发时写入立即执行，不为凑批而等待。
type writeGroups struct {
	mu sync.Mutex
	// waiting 的键存在表示该租户有事务正在执行。
	waiting map[uuid.UUID][]*write
}

// join 登记写入。没有正在执行的事务时返回 true，由调用方执行。
func (g *writeGroups) join(tenant uuid.UUID, w *write) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	queue, busy := g.waiting[tenant]
	if busy {
		g.waiting[tenant] = append(queue, w)
		return false
	}
	g.waiting[tenant] = nil
	return true
}

// leave 撤回仍在等待的写入。已经纳入事务或轮到执行时返回 false。
func (g *writeGroups) leave(tenant uuid.UUID, w *write) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	i := slices.Index(g.waiting[tenant], w)
	if i < 0 {
		return false
	}
	g.waiting[tenant] = slices.Delete(g.waiting[tenant], i, i+1)
	return true
}

// take 返回以 first 开头的一组写入。
func (g *writeGroups) take(tenant uuid.UUID, first *write) []*write {
	g.mu.Lock()
	defer g.mu.Unlock()
	queue := g.waiting[tenant]
	n := min(len(queue), maxGroup-1)
	group := append([]*write{first}, queue[:n]...)
	g.waiting[tenant] = slices.Clone(queue[n:])
	return group
}

// finish 通知同组的其他调用方，并把执行权交给最早的等待者。
func (g *writeGroups) finish(tenant uuid.UUID, group []*write) {
	for _, w := range group[1:] {
		w.turn <- false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	queue := g.waiting[tenant]
	if len(queue) == 0 {
		delete(g.waiting, tenant)
		return
	}
	g.waiting[tenant] = queue[1:]
	queue[0].turn <- true
}

// submit 把写入并入租户的下一个事务，提交后返回。ctx 结束时撤回尚未开始的写入；已经开始的写入等待事务结束，
// 返回实际结果。
func (r *Repository) submit(ctx context.Context, tenant uuid.UUID, w *write) error {
	w.turn = make(chan bool, 1)
	if !r.groups.join(tenant, w) {
		select {
		case lead := <-w.turn:
			if !lead {
				return w.err
			}
		case <-ctx.Done():
			if r.groups.leave(tenant, w) {
				return translate(ctx.Err())
			}
			if lead := <-w.turn; !lead {
				return w.err
			}
		}
	}
	group := r.groups.take(tenant, w)
	done := false
	defer func() {
		if !done { // apply 发生 panic
			fail(group, errInterrupted)
		}
		r.groups.finish(tenant, group)
	}()
	r.run(context.WithoutCancel(ctx), tenant, group)
	done = true
	return w.err
}

// run 执行一组写入。某个写入违反约束或发生死锁时整个事务回滚，逐个重做，使错误只影响对应的写入。
func (r *Repository) run(ctx context.Context, tenant uuid.UUID, group []*write) {
	ctx, cancel := context.WithTimeout(ctx, groupTimeout)
	defer cancel()
	r.events.metrics.group(ctx, len(group))
	err := r.flush(ctx, tenant, group)
	if err != nil && len(group) > 1 && db.SQLState(err) != "" && !db.IsCommitUnknown(err) {
		for _, w := range group {
			if err := r.flush(ctx, tenant, []*write{w}); err != nil {
				w.err = err
			}
		}
		return
	}
	if err != nil {
		fail(group, err)
	}
}

func fail(group []*write, err error) {
	for _, w := range group {
		w.err = err
	}
}

// locked 是事务内持有行锁的指令，先后作用于同一指令的写入在内存中累积，最后写回一次。
type locked struct {
	blocked error
	command biz.Command
	by      string
	dirty   bool
}

// flush 先锁定全部指令，有规则来源时批量锁定映射，再写回并提交。单个写入的业务错误只记入该写入。
func (r *Repository) flush(ctx context.Context, tenant uuid.UUID, group []*write) error {
	return r.pipeline(ctx, tenant, func(ctx context.Context, p *db.Pipeline) error {
		rows, err := lockCommands(ctx, p, tenant, group)
		if err != nil {
			return err
		}
		for _, w := range group {
			w.err = translate(p.Keep(func() error { return w.attempt(p, rows) }))
		}
		for _, row := range rows {
			if !row.dirty {
				continue
			}
			if err := updateCommand(p.Writes(ctx), &row.command, row.by); err != nil {
				return err
			}
		}
		return nil
	})
}

func (w *write) attempt(p *db.Pipeline, rows map[uuid.UUID]*locked) error {
	if w.ref.ID == uuid.Nil {
		_, err := w.apply(p, nil)
		return err
	}
	row := rows[w.ref.ID]
	if row == nil || (w.ref.DeviceID != uuid.Nil && w.ref.DeviceID != row.command.DeviceID) {
		return missingCommand(w.ref.ID)
	}
	if row.blocked != nil {
		return row.blocked
	}
	next := row.command
	changed, err := w.apply(p, &next)
	if err == nil && changed {
		row.command, row.by, row.dirty = next, w.by, true
	}
	return err
}

// lockCommands 按 ID 顺序锁定一组指令，避免两个副本的合并事务相互等待。
func lockCommands(ctx context.Context, p *db.Pipeline, tenant uuid.UUID, group []*write,
) (map[uuid.UUID]*locked, error) {
	rows := make(map[uuid.UUID]*locked, len(group))
	var ids []uuid.UUID
	var created []time.Time
	for _, w := range group {
		if at, ok := idgen.Timestamp(w.ref.ID); ok && !slices.Contains(ids, w.ref.ID) {
			ids, created = append(ids, w.ref.ID), append(created, at)
		}
	}
	if len(ids) == 0 {
		return rows, nil
	}
	err := p.Query(ctx, func(row scanner) error {
		var l locked
		if err := scanCommand(row, &l.command); err != nil {
			return err
		}
		rows[l.command.ID] = &l
		return nil
	}, commandSelect+"WHERE tenant_id=? AND id=ANY(?) AND created_at=ANY(?) ORDER BY id FOR UPDATE",
		tenant, db.Array(ids), db.Array(created))
	if err != nil {
		return nil, err
	}
	return rows, loadRules(ctx, p, tenant, rows, true)
}
