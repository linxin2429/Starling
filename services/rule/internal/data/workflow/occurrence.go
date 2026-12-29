package workflow

import (
	"context"
	"encoding/json/v2"
	"slices"
	"time"
	"uuid"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func (s *Store) recordOccurrence(tx *gorm.DB, c wf.Cron, p wf.CronEvent, now time.Time) error {
	row, err := specAt(tx, c, p)
	if err != nil {
		return err
	}
	spec, err := row.cron()
	if err != nil {
		return err
	}
	o := wf.Occurrence{
		TenantID: c.TenantID, CronID: c.ID, ScheduleSpec: spec.ScheduleSpec, ID: p.ID, Sequence: p.Sequence,
		FireAt: p.FireAt,
		Status: wf.Ready, Deadline: p.FireAt.Add(time.Minute),
	}
	why := p.Reason
	switch {
	case why != "":
		o.ID, o.FireAt, o.Deadline, o.Status = s.id(), p.GapStart, p.GapEnd, "GAP"
	case !row.effective(p.FireAt):
		why, o.Status = "OUTSIDE_RELEASE", wf.Skipped
	case spec.Trigger.Kind == ruleengine.Aggregate:
		o.Status, o.ReadID = "READING", s.id()
		o.Deadline = p.FireAt.Add(24 * time.Hour)
		o.End, o.Start = p.FireAt, p.FireAt.Add(-spec.Trigger.Aggregate.Width)
	}
	devices := scheduledDevices(spec.ScheduleSpec)
	if len(devices) == 0 && why == "" {
		o.Status, why = wf.Skipped, "SCOPE_EMPTY"
	}
	var next any = now
	if why != "" {
		next = nil
	}
	err = one(tx.Exec(`INSERT INTO rule_occurrence(id,tenant_id,cron_id,sequence_no,cron_revision,rule_id,binding_id,
        version_id,fire_at,gap_end,window_start,window_end,deadline_at,read_id,status,reason,next_attempt_at,
        created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, o.ID, o.TenantID, c.ID, p.Sequence,
		p.Revision,
		o.RuleID, o.BindingID, o.VersionID, o.FireAt, nullTime(p.GapEnd), nullTime(o.Start), nullTime(o.End),
		o.Deadline,
		nullID(o.ReadID), o.Status, why, next, now, now))
	if err != nil || why != "" {
		return err
	}
	if o.ReadID != "" {
		err = one(tx.Exec(`INSERT INTO rule_aggregate_read(id,tenant_id,occurrence_id,correction,expected_revision,
        status,
            deadline_at,created_at,updated_at) VALUES (?,?,?,false,0,'READING',?,?,?)`, o.ReadID, o.TenantID, o.ID,
			o.Deadline, now, now))
		if err != nil {
			return err
		}
		return s.createBatches(tx, o, devices, now)
	}
	o.Start, o.End = o.FireAt, o.FireAt
	for i, device := range devices {
		v := wf.AggregateValue{DeviceID: device, Position: i + 1}
		if err := s.saveValue(tx, o, v, 1, nil, now); err != nil {
			return err
		}
	}
	return nil
}

func (r cronRow) effective(at time.Time) bool {
	return r.Enabled && !at.Before(r.StartAt) && (r.EndAt.IsZero() || at.Before(r.EndAt))
}

func scheduledDevices(spec wf.ScheduleSpec) []string {
	var devices []string
	for _, m := range spec.Members {
		if m.Role == "SOURCE" {
			devices = append(devices, m.DeviceID)
		}
	}
	if len(devices) == 0 && spec.Trigger.Kind == ruleengine.Cron {
		return []string{""}
	}
	slices.Sort(devices)
	return slices.Compact(devices)
}

func (s *Store) createBatches(tx *gorm.DB, o wf.Occurrence, devices []string, at time.Time) error {
	position, page := 1, 1
	for part := range slices.Chunk(devices, 100) {
		data, err := encode(part)
		if err != nil {
			return err
		}
		hash, err := checksum([]any{
			o.ID, o.ReadID, o.Correction, o.Start.UTC(), o.End.UTC(), o.Trigger.Aggregate,
			part,
		})
		if err != nil {
			return err
		}
		err = one(tx.Exec(`INSERT INTO rule_aggregate_batch(id,tenant_id,read_id,batch_no,request_id,request_digest,
            position_no,devices,status,next_attempt_at,created_at,updated_at)
            VALUES (?,?,?,?,?,?,?,?,'PENDING',?,?,?)`, s.id(), o.TenantID, o.ReadID, page, uuid.NewV4().String(),
			hash[:],
			position, data, at, at, at))
		if err != nil {
			return err
		}
		position += len(part)
		page++
	}
	return nil
}

type occurrenceRow struct {
	ID, TenantID, CronID, ReadID, Status       string
	Lease, SequenceNo, Revision                int64
	FireAt, WindowStart, WindowEnd, DeadlineAt time.Time
	Spec                                       []byte
}

func (r *occurrenceRow) value() (wf.Occurrence, error) {
	o := wf.Occurrence{
		TenantID: r.TenantID, ID: r.ID, CronID: r.CronID, ReadID: r.ReadID, Status: r.Status, Lease: r.Lease,
		Sequence: r.SequenceNo, Revision: r.Revision, FireAt: r.FireAt.UTC(), Start: r.WindowStart.UTC(),
		End: r.WindowEnd.UTC(), Deadline: r.DeadlineAt.UTC(),
	}
	if err := json.Unmarshal(r.Spec, &o.ScheduleSpec); err != nil {
		return o, corrupt()
	}
	return o, nil
}

const occurrenceSelect = `SELECT o.id,o.tenant_id,o.cron_id,o.sequence_no,o.status,o.read_id,o.revision,o.fire_at,
    o.window_start,o.window_end,o.deadline_at,o.lease,c.spec FROM rule_occurrence o JOIN rule_cron_spec c
    ON c.tenant_id=o.tenant_id AND c.cron_id=o.cron_id AND c.revision=o.cron_revision `

// ClaimOccurrence 按计划先后顺序领取每个绑定的最早未结项。
func (s *Store) ClaimOccurrence(ctx context.Context, tenant string) (wf.Occurrence, bool, error) {
	var o wf.Occurrence
	now := s.now()
	err := s.claimTransaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		o = wf.Occurrence{}
		var row occurrenceRow
		err := tx.Raw(occurrenceSelect+` WHERE o.tenant_id=? AND o.next_attempt_at<=?
            AND (o.lease_until IS NULL OR o.lease_until<=?) AND NOT EXISTS(SELECT 1 FROM rule_occurrence older
              WHERE older.tenant_id=o.tenant_id AND older.cron_id=o.cron_id AND older.sequence_no<o.sequence_no
                AND older.next_attempt_at IS NOT NULL)
            ORDER BY o.next_attempt_at,o.id LIMIT 1 FOR UPDATE OF o SKIP LOCKED`, tenant, now, now).Scan(&row).Error
		if err != nil || row.ID == "" {
			return err
		}
		o, err = row.value()
		if err != nil {
			return err
		}
		o.Lease++
		err = one(tx.Exec(`UPDATE rule_occurrence SET lease=?,lease_until=?,updated_at=? WHERE tenant_id=? AND id=?`,
			o.Lease, now.Add(leaseDuration), now, tenant, o.ID))
		if err != nil {
			return err
		}
		if o.Status == "READING" {
			return nextBatch(tx, &o)
		}
		return pendingValues(tx, &o)
	})
	if err != nil {
		return wf.Occurrence{}, false, err
	}
	return o, o.ID != "", nil
}
