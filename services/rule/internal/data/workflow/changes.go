package workflow

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"time"

	"gorm.io/gorm"

	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type alarmEvent struct {
	id   string
	in   wf.Input
	data sealed
}

func (s *Store) freezeChange(ctx context.Context, in wf.Input) (alarmEvent, error) {
	ev := alarmEvent{id: s.id(), in: in}
	raw, err := encode(in)
	if err != nil {
		return ev, err
	}
	ev.data, err = s.seal(ctx, aad(in.Envelope.TenantID, "rule_alarm_change", "body", ev.id), raw)
	return ev, err
}

// AcceptChange 即使先收到更高修订也只接管，不提前推进决定前缀。
func (s *Store) AcceptChange(ctx context.Context, in wf.Input) error {
	ev, err := s.freezeChange(ctx, in)
	if err != nil {
		return err
	}
	tenant := in.Envelope.TenantID
	return s.transaction(ctx, tenant, func(ctx context.Context, tx *gorm.DB) error {
		var wanted bool
		err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM rule_alarm_progress
            WHERE tenant_id=? AND started_at IS NOT NULL AND initial_seq<?)`, tenant, in.AlarmSeq).Scan(&wanted).Error
		// 起点固定前没有可联动的规则。与固定起点并发时，漏接的序号由随后的对账补回。
		if err != nil || !wanted {
			return err
		}
		return saveChange(ctx, tx, &ev, s.now())
	})
}

// AlarmStarted 读取首次界限，供激活事务在同一快照中判断。
func (s *Store) AlarmStarted(ctx context.Context, tenant string) (started bool, err error) {
	err = s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw(`SELECT EXISTS(SELECT 1 FROM rule_alarm_progress WHERE tenant_id=? AND started_at IS NOT NULL)`,
			tenant).Scan(&started).Error
	})
	return started, err
}

// StartAlarm 只固定一次起始界限。其他副本已经写入时保留先提交的值。
func (s *Store) StartAlarm(ctx context.Context, tenant string, boundary int64) error {
	at := s.now()
	return s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		return tx.Exec(`UPDATE rule_alarm_progress SET initial_seq=?,applied_seq=?,through_seq=?,started_at=?,
            next_check_at=?,updated_at=? WHERE tenant_id=? AND started_at IS NULL`,
			boundary, boundary, boundary, at, at, at, tenant).Error
	})
}

func saveChange(ctx context.Context, tx *gorm.DB, ev *alarmEvent, at time.Time) error {
	in := ev.in
	e := in.Envelope
	first, err := mark(ctx, tx, "rule-alarm", e.MID)
	if err != nil {
		return err
	}
	if first {
		q := tx.Exec(`INSERT INTO rule_alarm_change(id,tenant_id,alarm_change_seq,alarm_id,revision,event_id,
        wire_digest,
            body_cipher,key_version,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT DO NOTHING`, ev.id, e.TenantID, in.AlarmSeq, in.AlarmID, e.Revision, e.MID, in.Digest[:],
			ev.data.cipher, ev.data.version, at, at)
		if q.Error != nil || q.RowsAffected == 1 {
			return q.Error
		}
	}
	var prior struct{ WireDigest []byte }
	err = tx.Raw(`SELECT wire_digest FROM rule_alarm_change WHERE tenant_id=? AND alarm_change_seq=?
        AND alarm_id=? AND revision=? AND event_id=?`, e.TenantID, in.AlarmSeq, in.AlarmID, e.Revision,
		e.MID).Scan(&prior).Error
	if err != nil {
		return err
	}
	if !bytes.Equal(prior.WireDigest, in.Digest[:]) {
		return corrupt()
	}
	return nil
}

// NextChange 查找唯一紧随已处理前缀的接管事件，解密失败必须保留位置。
func (s *Store) NextChange(ctx context.Context, tenant string) (wf.Input, bool, error) {
	var row struct {
		ID         string
		BodyCipher []byte
	}
	var in wf.Input
	err := s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw(`SELECT c.id,c.body_cipher FROM rule_alarm_change c JOIN rule_alarm_progress p
            ON c.tenant_id=p.tenant_id AND c.alarm_change_seq=p.applied_seq+1
            WHERE p.tenant_id=? AND NOT p.blocked AND c.applied_at IS NULL`, tenant).Scan(&row).Error
	})
	if err != nil || row.ID == "" {
		return in, false, err
	}
	data, err := s.open(ctx, aad(tenant, "rule_alarm_change", "body", row.ID), row.BodyCipher)
	if err != nil {
		return in, false, err
	}
	if json.Unmarshal(data, &in) != nil || in.Envelope.TenantID != tenant {
		return in, false, corrupt()
	}
	in.Consumer = "rule-alarm-apply"
	return in, true, nil
}

func consumeChange(tx *gorm.DB, in wf.Input, id string, at time.Time) error {
	e := in.Envelope
	if err := one(tx.Exec(`UPDATE rule_alarm_progress SET applied_seq=?,updated_at=? WHERE tenant_id=?
        AND applied_seq=? AND NOT blocked`, in.AlarmSeq, at, e.TenantID, in.AlarmSeq-1)); err != nil {
		return err
	}
	return one(tx.Exec(`UPDATE rule_alarm_change SET applied_at=?,updated_at=?,input_id=?,body_cipher=NULL,
        key_version=NULL
        WHERE tenant_id=? AND alarm_change_seq=? AND event_id=? AND wire_digest=? AND applied_at IS NULL`,
		at, at, id, e.TenantID, in.AlarmSeq, e.MID, in.Digest[:]))
}

// ClaimAlarmCheck 以租户级更新限制轮询频率，并允许其他副本接管。
func (s *Store) ClaimAlarmCheck(ctx context.Context, tenant string) (wf.AlarmCheck, bool, error) {
	var row struct {
		ID         string
		AppliedSeq int64
		Started    bool
	}
	at := s.now()
	err := s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		if err := tx.Exec(`INSERT INTO rule_alarm_progress(id,tenant_id,next_check_at,started_at,created_at,updated_at)
            VALUES (?,?,?,NULL,?,?) ON CONFLICT (tenant_id) DO NOTHING`, s.id(), tenant, at, at, at).Error; err != nil {
			return err
		}
		return tx.Raw(`UPDATE rule_alarm_progress SET next_check_at=?,updated_at=?
            WHERE tenant_id=? AND next_check_at<=? AND NOT blocked
            RETURNING id,applied_seq,started_at IS NOT NULL AS started`,
			at.Add(2*time.Second), at, tenant, at).Scan(&row).Error
	})
	return wf.AlarmCheck{After: row.AppliedSeq, Started: row.Started}, row.ID != "", err
}

// BlockAlarm 在权威历史缺失或序号回退时隔离本租户联动，前缀保持不变。返回本次是否新增隔离。
func (s *Store) BlockAlarm(ctx context.Context, tenant string, page wf.AlarmPage) (blocked bool, err error) {
	at := s.now()
	err = s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		q := tx.Exec(`UPDATE rule_alarm_progress SET blocked=true,updated_at=?
            WHERE tenant_id=? AND NOT blocked AND (applied_seq<? OR applied_seq>?)`,
			at, tenant, page.Earliest-1, page.Last)
		blocked = q.RowsAffected == 1
		return q.Error
	})
	return blocked, err
}

// SaveAlarmPage 保存同一权威区间和补回原文。事件交接和消费决定始终使用独立的 inbox 用途。
func (s *Store) SaveAlarmPage(ctx context.Context, tenant string, page wf.AlarmPage) error {
	changes := make([]alarmEvent, len(page.Changes))
	for i := range page.Changes {
		in := page.Changes[i]
		ev, err := s.freezeChange(ctx, in)
		if err != nil {
			return err
		}
		changes[i] = ev
	}
	at := s.now()
	return s.transaction(ctx, tenant, func(ctx context.Context, tx *gorm.DB) error {
		if err := tx.Exec(`UPDATE rule_alarm_progress SET through_seq=GREATEST(through_seq,?),updated_at=?
            WHERE tenant_id=?`, page.Through, at, tenant).Error; err != nil {
			return err
		}
		for i := range changes {
			if err := saveChange(ctx, tx, &changes[i], at); err != nil {
				return err
			}
		}
		return nil
	})
}
