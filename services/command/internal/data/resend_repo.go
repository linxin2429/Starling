package data

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// StageResend 按设备合并上线提示。含规则动作时从队首开始，避免晚到的续页提示越过更早的待复核项。
func (r *Repository) StageResend(ctx context.Context, first biz.Ref, epoch int64, now time.Time) (bool, error) {
	var staged bool
	err := r.tenant(ctx, first.TenantID, func(_ context.Context, tx *gorm.DB) error {
		staged = false
		t, d := first.TenantID, first.DeviceID
		res := tx.Exec(`INSERT INTO command_resend_cursor
            (id,tenant_id,device_id,session_epoch,start_id,next_at,created_at,updated_at,created_by,updated_by)
            SELECT ?,?,?,?,c.id,?,?,?,'system:command','system:command' FROM command c
            WHERE c.tenant_id=? AND c.device_id=? AND c.state='queued' AND EXISTS (
                SELECT 1 FROM command WHERE tenant_id=? AND device_id=? AND state='queued' AND created_by=?)
            ORDER BY c.id LIMIT 1 ON CONFLICT (tenant_id,device_id) DO NOTHING`,
			r.ids.New(), t, d, epoch, now, now, now, t, d, t, d, biz.RuleCreator)
		if res.Error != nil || res.RowsAffected > 0 {
			staged = res.RowsAffected > 0
			return res.Error
		}
		var active int64
		var held, pending bool
		var ready time.Time
		err := tx.Raw(`SELECT session_epoch,owner IS NOT NULL,start_id IS NOT NULL,next_at
            FROM command_resend_cursor WHERE tenant_id=? AND device_id=? FOR UPDATE`, t, d).
			Row().Scan(&active, &held, &pending, &ready)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		staged = true
		switch {
		case epoch < active:
			return nil
		case held && ready.After(now):
			// 领取后可能已有新的同代补发。稍后重投，不能在旧批次推进时丢掉新提示。
			return &biz.Deferred{Delay: min(time.Second, ready.Sub(now))}
		case active == epoch && pending:
			return nil
		}
		// 跨会话接管也要保留末批冷却。调用方已经确认当前会话代次。
		return tx.Exec(`UPDATE command_resend_cursor SET session_epoch=?,start_id=?,owner=NULL,
            next_at=GREATEST(next_at,?),updated_at=?,updated_by='system:command'
            WHERE tenant_id=? AND device_id=?`, epoch, first.ID, now, now, t, d).Error
	})
	return staged, err
}

// TakeResend 以新的令牌领取一页。完成后的冷却行到期时清理，崩溃后按原游标接管。
func (r *Repository) TakeResend(ctx context.Context, ref biz.Ref, now, until time.Time) (biz.ResendCursor, error) {
	var page biz.ResendCursor
	err := r.tenant(ctx, ref.TenantID, func(_ context.Context, tx *gorm.DB) error {
		page = biz.ResendCursor{}
		res := tx.Exec(`DELETE FROM command_resend_cursor WHERE tenant_id=? AND id=? AND next_at<=?
            AND start_id IS NULL`, ref.TenantID, ref.ID, now)
		if res.Error != nil || res.RowsAffected > 0 {
			return res.Error
		}
		err := tx.Raw(`UPDATE command_resend_cursor SET owner=?,next_at=?,updated_at=?,updated_by='system:command'
            WHERE tenant_id=? AND id=? AND next_at<=? AND start_id IS NOT NULL
            RETURNING tenant_id,id,device_id,session_epoch,start_id,owner`,
			r.ids.New(), until, now, ref.TenantID, ref.ID, now).
			Row().Scan(&page.TenantID, &page.ID, &page.DeviceID, &page.Epoch, &page.Start, &page.Owner)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	})
	return page, err
}

// AdvanceResend 只有当前领取者可以前移游标。末批没有下一条，保留整段限速窗口。
func (r *Repository) AdvanceResend(ctx context.Context, page biz.ResendCursor, next uuid.UUID, now, ready time.Time,
) error {
	var start any
	if next != uuid.Nil {
		start = next
	}
	var changed bool
	err := r.tenant(ctx, page.TenantID, func(_ context.Context, tx *gorm.DB) error {
		res := tx.Exec(`UPDATE command_resend_cursor SET start_id=?,owner=NULL,next_at=?,
            updated_at=?,updated_by='system:command'
            WHERE tenant_id=? AND device_id=? AND id=? AND session_epoch=? AND owner=? AND next_at>?`,
			start, ready, now, page.TenantID, page.DeviceID, page.ID, page.Epoch, page.Owner, now)
		changed = res.RowsAffected == 1
		return res.Error
	})
	if err == nil && !changed {
		return biz.ErrConflict
	}
	return err
}

// PendingResend 让重复重试提示服从已登记的补发顺序，尚未轮到的指令不能从独立任务抢发。
func (r *Repository) PendingResend(ctx context.Context, ref biz.Ref) (bool, error) {
	at, ok := idgen.Timestamp(ref.ID)
	if !ok {
		return false, nil
	}
	var pending bool
	err := r.row(ctx, ref.TenantID, func(s scanner) error { return s.Scan(&pending) },
		`SELECT EXISTS (SELECT 1 FROM command c JOIN command_resend_cursor p
            ON p.tenant_id=c.tenant_id AND p.device_id=c.device_id
            WHERE c.tenant_id=? AND c.created_at=? AND c.id=? AND c.state='queued' AND c.id>=p.start_id)`,
		ref.TenantID, at, ref.ID)
	return pending, translate(err)
}
