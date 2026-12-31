package pg

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json/v2"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/ingress"
)

// Recovery 仅由离线运维作业装配。生产写入和普通 API 身份均不可使用。
type Recovery struct {
	DB        *db.DB
	Audit     *audit.Recorder
	Clock     clock.Clock
	Inspector *ingress.Inspector
	Models    schema.Source
	Keys      map[uuid.UUID]ed25519.PublicKey
}

func (a *Recovery) transaction(ctx context.Context, tenant uuid.UUID, fn func(*gorm.DB) error) error {
	opts := []db.TxOption{db.WithMaxRetries(0)}
	if tenant == uuid.Nil {
		opts = append(opts, db.TenantOptional())
	} else {
		ctx = db.WithTenant(ctx, tenant.String())
	}
	return a.DB.InTx(ctx, func(ctx context.Context) error {
		tx := a.DB.Conn(ctx)
		if err := lockRecovery(tx); err != nil {
			return err
		}
		return fn(tx)
	}, opts...)
}

// Inspect 只读取现场，绝不写审计、修改进度或生成签名。操作单限定十五分钟。
func (a *Recovery) Inspect(ctx context.Context, action string, epoch uuid.UUID,
	key *coverage.ReplayWitness,
) ([]byte, error) {
	r := coverage.RecoveryRequest{ID: idgen.New(), Action: action, Epoch: epoch}
	if action == coverage.Repair {
		if key == nil {
			return nil, coverage.ErrEvidence
		}
		err := a.transaction(ctx, key.TenantID, func(tx *gorm.DB) error {
			var err error
			r.Witness, err = replayProof(tx, epoch, key)
			return err
		})
		if err != nil {
			return nil, err
		}
	} else if key != nil {
		return nil, coverage.ErrEvidence
	}
	return a.inspect(ctx, &r)
}

// InspectModel 取得物模型当前版本、不可变语义及冻结的路径，复核整条写入链已排空。
func (a *Recovery) InspectModel(ctx context.Context, epoch uuid.UUID, key *coverage.ModelWitness) ([]byte, error) {
	if key == nil {
		return nil, coverage.ErrEvidence
	}
	if err := a.resolveModel(ctx, key, false); err != nil {
		return nil, err
	}
	r := coverage.RecoveryRequest{ID: idgen.New(), Action: coverage.RecoverModel, Epoch: epoch, Model: key}
	return a.inspect(ctx, &r)
}

func recoveryTenant(r *coverage.RecoveryRequest) uuid.UUID {
	if r.Model != nil {
		return r.Model.TenantID
	}
	if r.Witness != nil {
		return r.Witness.TenantID
	}
	return uuid.Nil
}

func (a *Recovery) inspect(ctx context.Context, r *coverage.RecoveryRequest) ([]byte, error) {
	v, err := a.live(ctx, r, false)
	if err != nil {
		return nil, err
	}
	err = a.transaction(ctx, recoveryTenant(r), func(tx *gorm.DB) error {
		if r.Model != nil {
			m, err := inspectModel(tx, r.Epoch, r.Model)
			if err != nil {
				return err
			}
			r.Model = m
		}
		s, sum, err := observeRecovery(tx, r.Epoch)
		if err != nil {
			return err
		}
		r.State, r.Timeline, r.WAL = sum, s.Timeline, s.WAL
		r.IssuedAt = a.Clock.Now().UTC()
		r.ExpiresAt = r.IssuedAt.Add(15 * time.Minute)
		if r.Action != coverage.Activate {
			r.SourceFrom = s.SourceFrom.UTC()
		}
		return a.verify(tx, r, &s, &v, false)
	})
	if err != nil {
		return nil, err
	}
	return json.Marshal(r)
}

func (a *Recovery) live(ctx context.Context, r *coverage.RecoveryRequest, apply bool) (ingress.RecoveryView, error) {
	var v ingress.RecoveryView
	if r.Action == coverage.Seal {
		return v, nil
	}
	if a.Inspector == nil || a.Inspector.Baseline == nil {
		return v, coverage.ErrEvidence
	}
	b := a.Inspector.Baseline
	// 换代时核实的是新一代，它在激活之后才登记遥测日志。
	var logs bool
	if r.Action != coverage.Activate {
		err := a.transaction(ctx, uuid.Nil, func(tx *gorm.DB) (err error) {
			logs, err = logged(tx, r.Epoch, len(b.Uplink))
			return err
		})
		if err != nil {
			return v, err
		}
	}
	v, err := a.Inspector.Recovery(ctx, r.Action, r.Witness, logs)
	if err != nil {
		return v, err
	}
	bus, err := v.Digest()
	if err != nil {
		return v, err
	}
	base, err := activationDigest(b, a.Inspector.Pools)
	if err != nil {
		return v, err
	}
	if apply && (!bytes.Equal(bus, r.Bus) || !bytes.Equal(base, r.Baseline)) {
		return v, coverage.ErrIdentity
	}
	if !apply {
		r.Bus, r.Baseline = bus, base
		if r.Action == coverage.Activate {
			r.Next = uuid.MustParse(b.Epoch)
			r.SourceFrom = b.CapturedAt.UTC().Truncate(time.Millisecond)
		}
	}
	return v, nil
}

func (a *Recovery) verify(tx *gorm.DB, r *coverage.RecoveryRequest, s *recoveryState,
	v *ingress.RecoveryView, apply bool,
) error {
	if err := r.Validate(a.Clock.Now()); err != nil {
		return err
	}
	if err := checkRecoveryClock(tx, s, r, apply); err != nil {
		return err
	}
	switch r.Action {
	case coverage.Activate:
		return a.verifyNext(tx, r, s)
	case coverage.Seal:
		var exists bool
		if err := tx.Raw("SELECT EXISTS(SELECT id FROM ingest_retired_epoch WHERE source_epoch=?)",
			r.Epoch).Scan(&exists).Error; err != nil {
			return err
		}
		if exists || !s.SourceFrom.Equal(r.SourceFrom) {
			return coverage.ErrEvidence
		}
		return nil
	default:
		if !s.SourceFrom.Equal(r.SourceFrom) || !bytes.Equal(s.BaselineDigest, r.Baseline) ||
			!bytes.Equal(s.WriterDigest, v.WriterDigest[:]) || len(v.Guards) != s.Partitions {
			return coverage.ErrIdentity
		}
		return verifyRecoveryTracks(tx, r.Epoch, v, r)
	}
}

// Apply 每次执行均独立核验签名和现场。在事务外查询 JetStream，事务内复核数据库状态与审计身份。
func (a *Recovery) Apply(ctx context.Context, raw, approvals []byte) error {
	e, err := coverage.Endorse(raw, approvals, a.Keys, a.Clock.Now())
	if err != nil {
		return err
	}
	r := &e.Request
	done, err := a.completed(ctx, &e)
	if err != nil || done {
		return err
	}
	if r.Model != nil {
		if err := a.resolveModel(ctx, r.Model, true); err != nil {
			return err
		}
	}
	err = a.execute(ctx, &e, false)
	if err != nil || r.Action != coverage.Activate {
		return err
	}
	if err := a.archiveTenants(ctx, r); err != nil {
		return err
	}
	return a.execute(ctx, &e, true)
}

func (a *Recovery) completed(ctx context.Context, e *coverage.Endorsement) (bool, error) {
	var done bool
	err := a.transaction(ctx, uuid.Nil, func(tx *gorm.DB) error {
		var err error
		_, done, err = checkAudit(tx, e)
		return err
	})
	return done, err
}

func checkAudit(tx *gorm.DB, e *coverage.Endorsement) (bool, bool, error) {
	var row struct{ Match, Done bool }
	const query = `SELECT (manifest_digest=? AND operator_one=? AND operator_two=?) AS match,
 finished_at IS NOT NULL AS done FROM ingest_recovery_audit WHERE id=?`
	res := tx.Raw(query, e.Digest[:], e.Operators[0], e.Operators[1], e.Request.ID).Scan(&row)
	if res.Error != nil {
		return false, false, res.Error
	}
	if res.RowsAffected != 0 && !row.Match {
		return false, false, coverage.ErrIdentity
	}
	return row.Match, row.Done, nil
}

func addRecoveryAudit(tx *gorm.DB, e *coverage.Endorsement, timeline string, at time.Time) error {
	r := &e.Request
	effective := r.SourceFrom
	if r.Action == coverage.RecoverModel {
		effective = at.UTC().Add(time.Millisecond - time.Nanosecond).Truncate(time.Millisecond)
	}
	const insert = `INSERT INTO ingest_recovery_audit(id,source_epoch,action,manifest_digest,state_digest,
 operator_one,operator_two,old_timeline,new_timeline,wal_floor,next_epoch,effective_at,created_at,updated_at)
 VALUES (?,?,?,?,?,?,?,?,?,?::pg_lsn,NULLIF(?::uuid,?::uuid),?,?,?)`
	return one(tx.Exec(insert, r.ID, r.Epoch, r.Action, e.Digest[:], r.State, e.Operators[0], e.Operators[1],
		r.Timeline, timeline, r.WAL, r.Next, uuid.Nil, effective, at, at))
}

func (a *Recovery) execute(ctx context.Context, e *coverage.Endorsement, final bool) error {
	r := &e.Request
	v, err := a.live(ctx, r, true)
	if err != nil {
		return err
	}
	return a.transaction(ctx, recoveryTenant(r), func(tx *gorm.DB) error {
		exists, done, err := checkAudit(tx, e)
		if err != nil || done {
			return err
		}
		s, sum, err := observeRecovery(tx, r.Epoch)
		if err != nil {
			return err
		}
		if !bytes.Equal(sum, r.State) || (final && !exists) {
			return coverage.ErrIdentity
		}
		if err := a.verify(tx, r, &s, &v, true); err != nil {
			return err
		}
		return a.finishRecovery(ctx, tx, e, &s, &v, exists, final)
	})
}

func (a *Recovery) finishRecovery(ctx context.Context, tx *gorm.DB, e *coverage.Endorsement, s *recoveryState,
	v *ingress.RecoveryView, exists, final bool,
) error {
	r := &e.Request
	now := a.Clock.Now()
	if !exists {
		if err := addRecoveryAudit(tx, e, s.Timeline, now); err != nil {
			return err
		}
	}
	if r.Action == coverage.Activate && !final {
		if !exists {
			if err := a.auditRecovery(ctx, tx, e, "reserved"); err != nil {
				return err
			}
		}
		return reserveNext(tx, r, now)
	}
	if err := a.change(tx, r, s, v, now); err != nil {
		return err
	}
	const finish = `UPDATE ingest_recovery_audit SET finished_at=?,updated_at=?,updated_by='system:data'
 WHERE id=? AND finished_at IS NULL`
	if err := one(tx.Exec(finish, now, now, r.ID)); err != nil {
		return err
	}
	return a.auditRecovery(ctx, tx, e, "completed")
}

func (a *Recovery) auditRecovery(ctx context.Context, tx *gorm.DB, e *coverage.Endorsement, action string) error {
	if a.Audit == nil {
		return coverage.ErrEvidence
	}
	actor := audit.SystemActor("data")
	summary := &datav1.AnalyticsAuditSummary{
		ResourceId: e.Request.ID.String(), State: e.Request.Action + "_" + action,
		ScopeDigest: hex.EncodeToString(e.Digest[:]),
	}
	return a.Audit.Record(ctx, tx, audit.Entry{
		TenantID: audit.PlatformTenantID, Actor: &actor, Entity: "ingest_recovery", Action: action,
		ResourceType: "data.iot/IngestRecovery",
		ResourceName: "ingestRecoveries/" + e.Request.ID.String(), New: summary,
	})
}
