package biz

import (
	"context"
	"slices"
	"time"

	"github.com/google/uuid"
)

// Rebuild 检查所有键槽并按需完成一轮核对。第二个返回值表示本轮由代标记缺失触发，需要单独审计。
func (m *Maintenance) Rebuild(ctx context.Context) (w Work, missing bool, err error) {
	if err := m.Guard(ctx); err != nil {
		return w, false, err
	}
	slots, err := m.Markers.Unready(ctx)
	if err != nil {
		return w, false, err
	}
	m.Observer.MarkersMissing(len(slots))
	missing = len(slots) > 0
	cause := "periodic"
	if missing {
		cause = "marker_missing"
	} else if !m.lastRebuild.IsZero() && m.UseCase.Clock.Since(m.lastRebuild) < m.ReconcileInterval {
		return w, false, nil
	}
	defer func() { m.Observer.Rebuilt(cause, err == nil) }()
	generation := m.UseCase.IDs.New()
	if missing {
		if err := m.Markers.Mark(ctx, slots, generation, false); err != nil {
			return w, true, err
		}
	}
	if w, err = m.reconcile(ctx); err != nil {
		return w, missing, err
	}
	if err := m.Guard(ctx); err != nil {
		return w, missing, err
	}
	if missing {
		// Lua 只把仍属于本轮的标记改为 ready。已丢失或被另一轮接管的标记保持原样。
		if err := m.Markers.Mark(ctx, slots, generation, true); err != nil {
			return w, true, err
		}
	}
	m.lastRebuild = m.UseCase.Clock.Now()
	return w, missing, nil
}

type deviceProgress struct {
	device      Key
	connectedAt time.Time
	checked     bool
	delay       time.Duration
}

func (m *Maintenance) reconcile(ctx context.Context) (Work, error) {
	var w Work
	var after Ref
	var progress deviceProgress
	pace := pacer{rate: m.DevicesPerSecond}
	for {
		if err := m.Guard(ctx); err != nil {
			return w, err
		}
		rows, err := m.Platform.QueuePage(ctx, after, batchLimit)
		if err != nil {
			return w, err
		}
		for first := 0; first < len(rows); {
			device := rows[first].device()
			if device != progress.device {
				if err := pace.take(ctx, m.UseCase); err != nil {
					return w, err
				}
				progress = deviceProgress{device: device}
			}
			last := first + deviceGroup(rows[first:], device)
			if err := m.restore(ctx, rows[first:last], &progress); err != nil {
				w.Failed++
				return w, err
			}
			after = rows[last-1].Ref
			w.Processed += int64(last - first)
			first = last
		}
		if len(rows) < batchLimit {
			return w, nil
		}
	}
}

// QueuePage 按租户、设备和 mid 排序，同一设备在页内连续出现。
func deviceGroup(rows []Command, device Key) int {
	for i := range rows {
		if rows[i].device() != device {
			return i
		}
	}
	return len(rows)
}

func (m *Maintenance) restore(ctx context.Context, rows []Command, progress *deviceProgress) error {
	u := m.UseCase
	var fresh []uuid.UUID
	for i := range rows {
		added, err := u.Queue.Add(ctx, rows[i], 0)
		if err != nil {
			return err
		}
		if added {
			fresh = append(fresh, rows[i].ID)
		}
	}
	stale, err := m.recheckMembers(ctx, progress.device, fresh)
	if err != nil {
		return err
	}
	for i := range rows {
		if slices.Contains(stale, rows[i].ID) {
			continue
		}
		if err := m.repairTrigger(ctx, &rows[i], progress); err != nil {
			return err
		}
	}
	return nil
}

// 分页读取和补索引之间，取消、补发或淘汰可能已提交且已从 Valkey 删除。
// 写入后按设备合并复核新增的成员，避免重新占用容量。周期核对未补写时不产生额外查询。
func (m *Maintenance) recheckMembers(ctx context.Context, device Key, fresh []uuid.UUID) ([]uuid.UUID, error) {
	if len(fresh) == 0 {
		return nil, nil
	}
	stale, err := m.UseCase.Store.StaleMembers(ctx, device, fresh)
	if err != nil {
		return nil, err
	}
	if len(stale) > 0 {
		if err := m.UseCase.Queue.Remove(ctx, device, stale); err != nil {
			return nil, err
		}
	}
	for range len(fresh) - len(stale) {
		m.Observer.Repaired("member")
	}
	return stale, nil
}

func (m *Maintenance) repairTrigger(ctx context.Context, c *Command, progress *deviceProgress) error {
	u := m.UseCase
	now := u.Clock.Now()
	cutoff := now.Add(-3 * time.Minute)
	if !c.UpdatedAt.Before(cutoff) || c.DispatchUntil.After(now) || !now.Before(c.Deadline) {
		return nil
	}
	// 已到 settleAt 的只差终结，不要求设备在线。补发写出后没有记下结果时，指令没有登记过定时器。
	if !c.unsettled(now) {
		if online, err := m.onlineBefore(ctx, c, progress, cutoff); err != nil || !online || c.awaiting() {
			return err
		}
	}
	repaired, err := m.Platform.RepairTrigger(ctx, *c, now, now.Add(progress.delay))
	if err != nil {
		return err
	}
	if repaired {
		progress.delay += 200 * time.Millisecond
		m.Observer.Repaired("trigger")
	}
	return nil
}

// onlineBefore 报告设备的当前会话是否早于 cutoff 上线。同一设备只查询一次会话。
func (m *Maintenance) onlineBefore(ctx context.Context, c *Command, progress *deviceProgress, cutoff time.Time,
) (bool, error) {
	if !progress.checked {
		s, err := m.UseCase.Sessions.Lookup(ctx, *c)
		if err != nil {
			return false, err
		}
		progress.checked = true
		if s.Node != "" {
			progress.connectedAt = s.Connected
		}
	}
	return !progress.connectedAt.IsZero() && progress.connectedAt.Before(cutoff), nil
}
