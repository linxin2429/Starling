package workflow

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

const purgeSize = 250

// CleanArchive 按租户回收已无恢复用途的冻结材料。开放尝试、对账、告警原始授权和未核销原件优先保留。
// 初筛和写回都限定原修订与身份，解封、密钥轮换不在租户事务中执行。
func (s *Store) CleanArchive(ctx context.Context, tenant string) error {
	at := s.now()
	var generation int64
	var rows []actionRow
	var full bool
	err := s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		q := tx.Raw(`INSERT INTO rule_quota(id,tenant_id,quota_type,used,reserved_at,created_at,updated_at)
            VALUES(?,?,'ARCHIVE_GC',1,?,?,?) ON CONFLICT (tenant_id,quota_type)
            DO UPDATE SET used=rule_quota.used+1,reserved_at=excluded.reserved_at,updated_at=excluded.updated_at
            WHERE rule_quota.reserved_at<=excluded.updated_at RETURNING used`,
			s.id(), tenant, at.Add(leaseDuration), at, at).Scan(&generation)
		if q.Error != nil || generation == 0 {
			return q.Error
		}
		for _, stmt := range []string{trimCursorSQL, trimInputSQL, trimReplaySQL} {
			res := tx.Exec(stmt, tenant, at, purgeSize)
			if res.Error != nil {
				return res.Error
			}
			full = full || res.RowsAffected == purgeSize
		}
		return tx.Raw(trimCandidatesSQL, tenant, at, purgeSize).Scan(&rows).Error
	})
	if err != nil || generation == 0 {
		return err
	}
	var batch archiveStubs
	for i := range rows {
		if err := batch.append(ctx, s, tenant, rows[i]); err != nil {
			return err
		}
	}
	return s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		next := at.Add(30 * time.Second)
		if full || len(rows) == purgeSize {
			next = at
		}
		err = one(tx.Exec(`UPDATE rule_quota SET reserved_at=?,updated_at=?
            WHERE tenant_id=? AND quota_type='ARCHIVE_GC' AND used=? AND reserved_at>?`,
			next, s.now(), tenant, generation, s.now()))
		if err != nil || len(rows) == 0 {
			return err
		}
		return batch.write(tx, tenant, at)
	})
}

type archiveStubs struct {
	ids                        []uuid.UUID
	revisions, keys            []int64
	digests, stubs, newDigests [][]byte
}

func (b *archiveStubs) append(ctx context.Context, s *Store, tenant string, row actionRow) error {
	a, err := s.decodeAction(ctx, tenant, row)
	if err != nil {
		return err
	}
	id, err := idgen.Parse(row.ID)
	if err != nil {
		return err
	}
	stripPayload(&a.Dispatch)
	stub := wf.Action{
		Dispatch: a.Dispatch, NotificationID: a.NotificationID,
		View:   wf.ActionView{ID: row.ID, ExecutionID: row.ExecutionID},
		Intent: ruleengine.Intent{Kind: a.Intent.Kind, Path: a.Intent.Path, Completion: a.Intent.Completion},
	}
	data, err := encode(&stub)
	if err != nil {
		return err
	}
	v, err := s.seal(ctx, aad(tenant, "rule_action", "material", row.ID), data)
	if err != nil {
		return err
	}
	b.ids = append(b.ids, id)
	b.revisions = append(b.revisions, row.Revision)
	b.keys = append(b.keys, int64(v.version))
	b.digests = append(b.digests, row.MaterialDigest)
	b.stubs = append(b.stubs, v.cipher)
	b.newDigests = append(b.newDigests, v.digest[:])
	return nil
}

func stripPayload(d *wf.Dispatch) {
	d.Payload = nil
	for i := range d.Ancestors {
		stripPayload(&d.Ancestors[i])
	}
}

func (b *archiveStubs) write(tx *gorm.DB, tenant string, at time.Time) error {
	return tx.Exec(`WITH q AS (SELECT ?::uuid AS tenant_id,?::timestamptz AS at)
        UPDATE rule_action a SET material=v.stub,material_digest=v.digest,key_version=v.key,
            material_cleared_at=q.at,original_material_digest=a.material_digest,updated_at=q.at
        FROM q,unnest(?::uuid[],?::bigint[],?::bytea[],?::bytea[],?::bytea[],?::bigint[])
            AS v(id,revision,original,stub,digest,key)
        WHERE a.id=v.id AND a.revision=v.revision AND a.material_digest=v.original AND `+trimActionWhere,
		tenant, at, db.Array(b.ids), db.Array(b.revisions), db.Array(b.digests), db.Array(b.stubs),
		db.Array(b.newDigests), db.Array(b.keys)).Error
}

const trimActionWhere = `a.tenant_id=q.tenant_id AND a.material_cleared_at IS NULL
    AND a.next_attempt_at IS NULL AND a.lease_until IS NULL AND a.completed_at IS NOT NULL
    AND (a.reconcile_until IS NULL OR a.reconcile_until<=q.at)
    AND (NOT a.retryable OR a.deadline_at<=q.at)
    AND a.kind NOT IN ('SIGNAL','MANAGED_SIGNAL')
    AND CASE a.kind
        WHEN 'NOTIFY' THEN COALESCE(a.reconcile_until,a.completed_at+INTERVAL '72 hours')<=q.at
        WHEN 'SUBSCRIPTION' THEN a.completed_at<=q.at-INTERVAL '72 hours'
        WHEN 'SINK' THEN a.completed_at<=q.at-INTERVAL '30 days' AND NOT EXISTS(
            SELECT 1 FROM rule_delivery d WHERE d.tenant_id=a.tenant_id AND d.action_id=a.id
                AND d.has_unresolved AND d.closed_at IS NULL)
        ELSE a.completed_at<=q.at-INTERVAL '24 hours'
    END
    AND EXISTS(SELECT 1 FROM rule_execution e WHERE e.tenant_id=a.tenant_id AND e.id=a.execution_id
        AND e.completed_at IS NOT NULL)`

const trimCandidatesSQL = `WITH q AS (SELECT ?::uuid AS tenant_id,?::timestamptz AS at)
    SELECT ` + actionColumns + `,a.material,a.material_digest FROM rule_action a,q WHERE ` + trimActionWhere +
	` ORDER BY a.completed_at,a.id LIMIT ?`

const trimCursorSQL = `WITH q AS (SELECT ?::uuid AS tenant_id,?::timestamptz AS at),
    ready AS (SELECT e.id FROM rule_execution e,q WHERE e.tenant_id=q.tenant_id
        AND e.completed_at<=q.at-INTERVAL '24 hours' AND e.cursor_cipher IS NOT NULL AND e.deadline_at<=q.at
        AND NOT EXISTS(SELECT 1 FROM rule_action a WHERE a.tenant_id=e.tenant_id AND a.execution_id=e.id
            AND (a.completed_at IS NULL OR a.next_attempt_at IS NOT NULL OR a.lease_until IS NOT NULL
                OR a.reconcile_until>q.at OR (a.retryable AND a.deadline_at>q.at)))
        ORDER BY e.completed_at,e.id LIMIT ? FOR UPDATE OF e SKIP LOCKED)
    UPDATE rule_execution e SET cursor_cipher=NULL,key_version=NULL,updated_at=q.at
    FROM q,ready WHERE e.tenant_id=q.tenant_id AND e.id=ready.id`

const trimInputSQL = `WITH q AS (SELECT ?::uuid AS tenant_id,?::timestamptz AS at),
    ready AS (SELECT i.id FROM rule_input i,q WHERE i.tenant_id=q.tenant_id
        AND i.created_at<=q.at-INTERVAL '24 hours' AND i.frame_cipher IS NOT NULL
        AND NOT EXISTS(SELECT 1 FROM rule_execution e WHERE e.tenant_id=i.tenant_id AND e.input_id=i.id
            AND (e.completed_at IS NULL OR e.cursor_cipher IS NOT NULL OR e.deadline_at>q.at))
        ORDER BY i.created_at,i.id LIMIT ? FOR UPDATE OF i SKIP LOCKED)
    UPDATE rule_input i SET frame_cipher=NULL,key_version=NULL,updated_at=q.at
    FROM q,ready WHERE i.tenant_id=q.tenant_id AND i.id=ready.id`

const trimReplaySQL = `WITH q AS (SELECT ?::uuid AS tenant_id,?::timestamptz AS at),
    ready AS (SELECT r.id FROM rule_replay r,q WHERE r.tenant_id=q.tenant_id AND r.reason='MISSING'
        AND r.status<>'PENDING' AND octet_length(r.payload)>0 ORDER BY r.updated_at,r.id LIMIT ?
        FOR UPDATE OF r SKIP LOCKED)
    UPDATE rule_replay r SET headers=''::bytea,payload=''::bytea,updated_at=q.at FROM q,ready
    WHERE r.tenant_id=q.tenant_id AND r.id=ready.id`
