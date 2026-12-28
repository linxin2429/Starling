package data

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

const instanceCols = `a.snapshot,a.review_required,a.notified,o.occurrence_count,o.last_seen_at,
	o.display_revision,o.last_signal_revision,o.last_action_id,o.evidence,o.cause,o.updated_at`
const occurrenceJoin = ` JOIN alarm_occurrence o ON o.tenant_id=a.tenant_id AND o.alarm_id=a.id `

type instanceRow struct {
	value                       biz.Incident
	body, last, cause           []byte
	review, notified            bool
	hits, display, lastRevision int64
	seen, updated               time.Time
	action                      string
}

func (row *instanceRow) fields() []any {
	return []any{
		&row.body, &row.review, &row.notified, &row.hits, &row.seen, &row.display,
		&row.lastRevision, &row.action, &row.last, &row.cause, &row.updated,
	}
}

func (row *instanceRow) incident() (biz.Incident, error) {
	i := &row.value
	if err := decode(row.body, i); err != nil {
		return biz.Incident{}, err
	}
	if err := decode(row.last, &i.LastEvidence); err != nil {
		return biz.Incident{}, err
	}
	if err := decode(row.cause, &i.Cause); err != nil {
		return biz.Incident{}, err
	}
	i.DisplayRevision, i.HitCount, i.LastHitAt = row.display, row.hits, row.seen
	i.LastSignalRevision, i.LastActionID, i.Notified, i.ReviewRequired = row.lastRevision,
		row.action, row.notified, row.review
	if i.UpdatedAt.Before(row.updated) {
		i.UpdatedAt = row.updated
	}
	return *i, nil
}

func scanInstance(row scanner) (biz.Incident, error) {
	var data instanceRow
	if err := row.Scan(data.fields()...); err != nil {
		return biz.Incident{}, missing(err)
	}
	return data.incident()
}

// IncidentObject 只读取用于对象可见性验证的最小引用。
func (r *Repository) IncidentObject(ctx context.Context, id string) (biz.Object, error) {
	row := r.tx(ctx).Raw("SELECT object_snapshot FROM alarm_instance WHERE tenant_id=? AND id=?",
		tenantID(ctx), id).Row()
	return snapshot[biz.Object](row)
}

// Incident 查询某一轮实例并合并独立窄表中的最新显示状态。
func (r *Repository) Incident(ctx context.Context, id string, mode biz.Lock) (biz.Incident, error) {
	q := "SELECT " + instanceCols + " FROM alarm_instance a" + occurrenceJoin +
		"WHERE a.tenant_id=? AND a.id=?" + lock(mode)
	return scanInstance(r.tx(ctx).Raw(q, tenantID(ctx), id).Row())
}

func instanceFilters() map[string]db.FilterColumn {
	states := map[string]string{
		"FIRING": "1", "ACKNOWLEDGED": "2", "HANDLING": "3", "CLEARED": "4", "CLOSED": "5",
		"ALARM_STATE_FIRING": "1", "ALARM_STATE_ACKNOWLEDGED": "2", "ALARM_STATE_HANDLING": "3",
		"ALARM_STATE_CLEARED": "4", "ALARM_STATE_CLOSED": "5",
	}
	return map[string]db.FilterColumn{
		"state":       {Name: "a.state", Kind: db.ColInt, Values: states},
		"level":       {Name: "a.level", Kind: db.ColInt},
		"product_id":  {Name: "a.product_id", Kind: db.ColUUID},
		"device_id":   {Name: "a.device_id", Kind: db.ColUUID},
		"policy_id":   {Name: "a.policy_id", Kind: db.ColUUID},
		"raise_time":  {Name: "a.raised_at", Kind: db.ColTime},
		"raised_at":   {Name: "a.raised_at", Kind: db.ColTime},
		"update_time": {Name: "a.updated_at", Kind: db.ColTime},
		"disposition": {Name: "a.opening_disposition", Kind: db.ColText},
	}
}

func scope(q *gorm.DB, tenant string, devices []string, platform bool) *gorm.DB {
	q = q.Where("a.tenant_id=? AND a.platform=?", tenant, platform)
	if len(devices) > 0 {
		q = q.Where("a.device_id IN ?", devices)
	}
	return q
}

// Incidents 对象范围在计数和查询上复用相同 SQL 条件。
func (r *Repository) Incidents(ctx context.Context, q listing.Query, ids []string, platform bool,
) (biz.Page[biz.Incident], error) {
	base := scope(r.tx(ctx).Table("alarm_instance a").Joins(occurrenceJoin), tenantID(ctx), ids, platform)
	return page(base, q, instanceFilters(), "raise_time", instanceCols, scanInstance)
}

// SaveIncident 首次异常写两表。重复命中只更新窄表，不占用控制修订。
func (r *Repository) SaveIncident(ctx context.Context, i biz.Incident, change string) error {
	level := int(i.Level)
	afterCommit(ctx, func(ctx context.Context) { r.Metrics.Change(ctx, changeMetric(change), level) })
	create := change == biz.Raised
	if change != biz.Counted {
		if err := r.saveControl(ctx, i, create); err != nil {
			return err
		}
	}
	if change == biz.Resumed || change == biz.DecisionChanged {
		return changed(r.tx(ctx).Exec(`UPDATE alarm_occurrence
        SET display_revision=display_revision+1,updated_at=?,updated_by=?
        WHERE tenant_id=? AND alarm_id=? AND display_revision=?`,
			i.UpdatedAt, biz.Actor(ctx), tenantID(ctx), i.ID, i.DisplayRevision-1))
	}
	body, err := encode(i.LastEvidence)
	if err != nil {
		return err
	}
	cause, err := encode(i.Cause)
	if err != nil {
		return err
	}
	row := map[string]any{
		"occurrence_count": i.HitCount, "last_seen_at": i.LastHitAt, "display_revision": i.DisplayRevision,
		"last_signal_revision": i.LastSignalRevision, "last_action_id": i.LastActionID,
		"evidence": string(body), "cause": string(cause), "updated_at": i.UpdatedAt, "updated_by": biz.Actor(ctx),
	}
	tx := r.tx(ctx).Table("alarm_occurrence")
	if create {
		row["id"], row["tenant_id"], row["alarm_id"] = r.id(), tenantID(ctx), i.ID
		row["created_at"], row["created_by"] = i.RaisedAt, biz.Actor(ctx)
		return tx.Create(row).Error
	}
	return changed(tx.Where("tenant_id=? AND alarm_id=?", tenantID(ctx), i.ID).Updates(row))
}

func (r *Repository) saveControl(ctx context.Context, i biz.Incident, create bool) error {
	body, err := encode(i)
	if err != nil {
		return err
	}
	row := map[string]any{
		"snapshot": string(body), "revision": i.Revision, "stage": i.Stage, "state": i.State, "notified": i.Notified,
		"acknowledged_at": stamp(i.AcknowledgedAt), "cleared_at": stamp(i.ClearedAt), "closed_at": stamp(i.ClosedAt),
		"clear_mode": i.ClearMode, "review_required": i.ReviewRequired,
	}
	if create {
		obj, err := encode(i.Object)
		if err != nil {
			return err
		}
		row["key_id"], row["policy_id"], row["opening_revision"] = i.KeyID, i.PolicyID, i.OpeningRevision
		row["origin_action_id"], row["level"], row["raised_at"] = i.OriginActionID, i.Level, i.RaisedAt
		row["object_snapshot"], row["platform"] = string(obj), i.Object.Platform != nil
		row["product_id"], row["device_id"] = optional(i.Object.ProductID), optional(i.Object.DeviceID)
		row["opening_disposition"] = i.OpeningDisposition
	}
	return r.storeAt(ctx, "alarm_instance", i.ID, biz.Actor(ctx), row, create, i.RaisedAt, i.UpdatedAt)
}

// AddRecord 在所属月分区追加一条事实，正文密文只放独立列。
func (r *Repository) AddRecord(ctx context.Context, v biz.Record) error {
	row, err := recordFields(ctx, v)
	if err != nil {
		return err
	}
	return r.tx(ctx).Table("alarm_record").Create(row).Error
}

func recordFields(ctx context.Context, v biz.Record) (map[string]any, error) {
	body, err := encode(v)
	if err != nil {
		return nil, err
	}
	row := map[string]any{
		"id": v.ID, "tenant_id": tenantID(ctx), "alarm_id": optional(v.AlarmID), "policy_id": v.PolicyID,
		"policy_revision": v.PolicyRevision, "device_id": optional(v.Object.DeviceID),
		"platform":  v.Object.Platform != nil,
		"action_id": optional(v.ActionID), "mid": optional(v.Cause.Mid), "root_mid": optional(v.Cause.RootMid),
		"change": v.Change, "reason": v.Reason, "hit_count": v.HitCount, "notification_id": optional(v.NotificationID),
		"snapshot": string(body), "created_at": v.CreatedAt, "updated_at": v.CreatedAt,
		"created_by": v.Actor, "updated_by": v.Actor,
	}
	if len(v.NoteCipher) > 0 {
		row["note_cipher"], row["key_version"] = v.NoteCipher, v.KeyVersion
	}
	return row, nil
}

// Record 仅供已授权备注读取，原分区时间和记录标识均需匹配。
func (r *Repository) Record(ctx context.Context, id string, at time.Time) (biz.Record, error) {
	var v biz.Record
	var body, cipher []byte
	var version int
	err := r.tx(ctx).Raw(`SELECT snapshot,note_cipher,coalesce(key_version,0) FROM alarm_record
	WHERE tenant_id=? AND id=? AND created_at=?`, tenantID(ctx), id, at).Row().Scan(&body, &cipher, &version)
	if err != nil {
		return v, missing(err)
	}
	if err := decode(body, &v); err != nil {
		return v, err
	}
	v.NoteCipher, v.KeyVersion = cipher, version
	return v, nil
}

func recordFilters() map[string]db.FilterColumn {
	return map[string]db.FilterColumn{
		"device_id": {Name: "a.device_id", Kind: db.ColUUID}, "policy_id": {Name: "a.policy_id", Kind: db.ColUUID},
		"change": {Name: "a.change", Kind: db.ColText}, "alarm_id": {Name: "a.alarm_id", Kind: db.ColUUID},
		"reason": {Name: "a.reason", Kind: db.ColText}, "actor": {Name: "a.created_by", Kind: db.ColText},
	}
}

// Records 保持创建时间和主键的严格键集顺序，导出从最旧行开始，在线查询从最新行开始。
func (r *Repository) Records(ctx context.Context, q biz.Query, c biz.RecordCursor, limit int, asc bool,
) ([]biz.Record, error) {
	tx := scope(r.tx(ctx).Table("alarm_record a"), tenantID(ctx), q.DeviceIDs, q.Platform).
		Where("a.created_at>=? AND a.created_at<?", q.Start, q.End)
	for _, ref := range []struct{ key, value string }{
		{"a.alarm_id", q.AlarmID}, {"a.mid", q.Mid}, {"a.root_mid", q.RootMid}, {"a.action_id", q.ActionID},
	} {
		if ref.value != "" {
			tx = tx.Where(ref.key+"=?", ref.value)
		}
	}
	tx, err := db.ApplyFilter(tx, q.Conditions, recordFilters())
	if err != nil {
		return nil, err
	}
	dir, cmp := " DESC", "<"
	if asc {
		dir, cmp = " ASC", ">"
	}
	if c.ID != "" {
		tx = tx.Where("(a.created_at,a.id) "+cmp+" (?,?)", c.At, c.ID)
	}
	rows := tx.Select("a.snapshot").Order("a.created_at" + dir + ",a.id" + dir).Limit(limit)
	return collect(rows, snapshot[biz.Record])
}
