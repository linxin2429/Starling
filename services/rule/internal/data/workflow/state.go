package workflow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// 以定宽十进制比较修订，避免 Lua 浮点表示丢失整数精度。相同修订只允许按 PG 摘要修复。
const putState = `
local current = redis.call('GET', KEYS[1])
if current and #current >= 19 and string.sub(current,1,19)>ARGV[1] then
    return 0
end
redis.call('SET',KEYS[1],ARGV[1]..ARGV[2],'EX',86400)
return 1
`

func stateKey(k ruleengine.StateKey) string {
	compact := func(id string) string { return strings.ReplaceAll(id, "-", "") }
	return "iot:rs:" + compact(k.TenantID) + ":{" + compact(k.BindingID) + "." + compact(k.ObjectID) + "}:" +
		k.ObjectType + ":" + k.NodeID + ":" + compact(k.Epoch)
}

type stateRow struct {
	Possible               bool
	ValidFrom              time.Time
	Semantic               []byte
	ID, WaitID, StateEpoch string
	StateRevision          int64
	StateDigest            []byte
	ResumedAt              time.Time
	// GapEnd 是这台设备的缺口界限，没有状态时也会读到。
	GapEnd time.Time
}

// LoadState 先查 PG 状态头，再按同一修订与摘要读取完整缓存。缓存缺失、越代均按 PG 证据回源。
func (s *Store) LoadState(
	ctx context.Context, k ruleengine.StateKey, from time.Time, digest [32]byte,
) (wf.Checkpoint, error) {
	var h stateRow
	err := s.transaction(ctx, k.TenantID, func(_ context.Context, tx *gorm.DB) error {
		// 设备尚未建立状态时也要读到缺口界限，因此两者都外连接到一行常量。
		return tx.Raw(`SELECT s.id,s.wait_id,s.state_epoch,s.state_revision,s.state_digest,h.valid_from,h.semantic,
 (s.active OR s.possibly_active) AS possible,s.resumed_at,g.gap_end
            FROM (VALUES (1)) AS v(n)
            LEFT JOIN (rule_state_head h JOIN rule_state s ON s.tenant_id=h.tenant_id AND h.state_id=s.id)
              ON h.tenant_id=? AND h.binding_id=? AND h.object_type=? AND h.object_id=? AND h.node_id=?
            LEFT JOIN rule_device_gap g ON g.tenant_id=? AND g.device_id=?`,
			k.TenantID, k.BindingID, k.ObjectType, k.ObjectID, k.NodeID, k.TenantID, k.ObjectID).Scan(&h).Error
	})
	if err != nil || h.ID == "" {
		return wf.Checkpoint{GapEnd: h.GapEnd}, err
	}
	if (k.Epoch != "" && h.StateEpoch != k.Epoch) || !h.ValidFrom.Equal(from) || !bytes.Equal(h.Semantic, digest[:]) {
		return s.previousState(ctx, k, h)
	}
	k.Epoch = h.StateEpoch
	snap, err := s.snapshot(ctx, k, h)
	if err != nil {
		return wf.Checkpoint{}, err
	}
	if snap.Key != k || !snap.ValidFrom.Equal(from) || snap.Revision != h.StateRevision || snap.Semantic != digest {
		return wf.Checkpoint{}, corrupt()
	}
	snap.ResumedAt = h.ResumedAt
	return wf.Checkpoint{ID: h.ID, WaitID: h.WaitID, Found: true, Snapshot: snap, GapEnd: h.GapEnd}, nil
}

func (s *Store) snapshot(ctx context.Context, k ruleengine.StateKey, h stateRow) (ruleengine.Snapshot, error) {
	var snap ruleengine.Snapshot
	if s.Cache != nil {
		b, err := s.Cache.Get(ctx, stateKey(k)).Bytes()
		if err == nil && len(b) > 19 && string(b[:19]) == fmt.Sprintf("%019d", h.StateRevision) &&
			validDigest(b[19:], h.StateDigest) && snap.UnmarshalBinary(b[19:]) == nil {
			s.Metrics.State(ctx, "read", "hit")
			return snap, nil
		}
	}
	s.Metrics.State(ctx, "read", "miss")
	var row struct{ Snapshot []byte }
	err := s.transaction(ctx, k.TenantID, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw(`SELECT snapshot FROM rule_state WHERE tenant_id=? AND id=? AND state_revision=?
            AND state_digest=?`, k.TenantID, h.ID, h.StateRevision, h.StateDigest).Scan(&row))
	})
	if err != nil {
		return snap, err
	}
	plain, err := s.open(ctx, aad(k.TenantID, "rule_state", "snapshot", h.ID), row.Snapshot)
	if err != nil {
		return snap, err
	}
	if !validDigest(plain, h.StateDigest) || snap.UnmarshalBinary(plain) != nil {
		return snap, corrupt()
	}
	s.cacheState(ctx, snap, plain)
	return snap, nil
}

func validDigest(plain, digest []byte) bool {
	sum := sha256.Sum256(plain)
	return bytes.Equal(sum[:], digest)
}

func (s *Store) cacheState(ctx context.Context, snap ruleengine.Snapshot, plain []byte) {
	if s.Cache == nil {
		return
	}
	err := s.Cache.Eval(ctx, putState, []string{stateKey(snap.Key)}, fmt.Sprintf("%019d", snap.Revision), plain).Err()
	if err != nil {
		// 持久化已成功，缓存写入故障只计入运行指标，后续通过权威摘要回源。
		s.Metrics.State(ctx, "cache", "error")
	}
}

func (s *Store) applyState(tx *gorm.DB, d *wf.Decision, m *prepared, at time.Time) error {
	before := d.Before
	if before.ID == "" {
		return nil
	}
	if !d.After.Changed && !before.Found {
		return nil
	}
	if !before.Found {
		return s.createState(tx, d, m, at)
	}
	k := before.Snapshot.Key
	if err := one(tx.Raw(`SELECT id FROM rule_state_head WHERE tenant_id=? AND state_id=? AND state_epoch=?
        FOR UPDATE`, k.TenantID, before.ID, k.Epoch).Scan(&struct{ ID string }{})); err != nil {
		return err
	}
	if !d.After.Changed {
		return one(tx.Raw(`SELECT id FROM rule_state WHERE tenant_id=? AND id=? AND state_revision=?
            AND state_digest=? FOR UPDATE`, k.TenantID, before.ID, before.Snapshot.Revision,
			m.oldDigest[:]).Scan(&struct{ ID string }{}))
	}
	next := d.After.Next
	if next.Key != k || next.Revision != before.Snapshot.Revision+1 {
		return corrupt()
	}
	return one(tx.Exec(`UPDATE rule_state SET state_revision=?,watermark=?,active=?,possibly_active=?,started_at=?,
        resumed_at=?,state_digest=?,snapshot=?,key_version=?,updated_at=?
        WHERE tenant_id=? AND id=? AND state_epoch=? AND state_revision=? AND state_digest=?`,
		next.Revision, nullTime(next.Watermark), next.Active, next.PossiblyActive, nullTime(next.Start),
		nullTime(next.ResumedAt), m.state.digest[:], m.state.cipher, m.state.key(), at,
		k.TenantID, before.ID, k.Epoch, before.Snapshot.Revision, m.oldDigest[:]))
}

func (s *Store) createState(tx *gorm.DB, d *wf.Decision, m *prepared, at time.Time) error {
	k := d.Before.Snapshot.Key
	next := d.After.Next
	if next.Key != k || next.Revision != 1 {
		return corrupt()
	}
	var head struct{ ID string }
	err := one(tx.Raw(`INSERT INTO rule_state_head (id,tenant_id,binding_id,object_type,object_id,node_id,state_id,
            state_epoch,semantic,valid_from,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT (tenant_id,binding_id,object_type,object_id,node_id) DO UPDATE
            SET state_id=excluded.state_id,state_epoch=excluded.state_epoch,semantic=excluded.semantic,
            valid_from=excluded.valid_from,updated_at=excluded.updated_at
            WHERE rule_state_head.valid_from<excluded.valid_from AND rule_state_head.state_id=?
   AND EXISTS(SELECT 1 FROM rule_state old WHERE old.tenant_id=excluded.tenant_id
    AND old.id=rule_state_head.state_id AND old.state_revision=?)
        RETURNING id`, s.id(), k.TenantID, k.BindingID, k.ObjectType, k.ObjectID, k.NodeID, d.Before.ID,
		k.Epoch, next.Semantic[:], next.ValidFrom, at, at, nullID(d.Before.PreviousID),
		d.Before.PreviousRevision).Scan(&head))
	if err != nil {
		return err
	}
	return one(tx.Exec(`INSERT INTO rule_state (id,tenant_id,head_id,state_epoch,state_revision,wait_id,semantic,
        valid_from,watermark,active,possibly_active,started_at,resumed_at,state_digest,snapshot,key_version,
        created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		d.Before.ID, k.TenantID, head.ID, k.Epoch, next.Revision, d.Before.WaitID, next.Semantic[:], next.ValidFrom,
		nullTime(next.Watermark), next.Active, next.PossiblyActive, nullTime(next.Start), nullTime(next.ResumedAt),
		m.state.digest[:], m.state.cipher, m.state.key(), at, at),
	)
}

// previousState 不复用不兼容代次的活动结论、观测或累计时长。未决信号只允许新事实完整证明恢复。
func (s *Store) previousState(ctx context.Context, k ruleengine.StateKey, h stateRow) (wf.Checkpoint, error) {
	if !h.Possible {
		err := s.transaction(ctx, k.TenantID, func(_ context.Context, tx *gorm.DB) error {
			return tx.Raw(`SELECT EXISTS(SELECT 1 FROM rule_execution e
     JOIN rule_action a ON a.tenant_id=e.tenant_id AND a.execution_id=e.id
     JOIN rule_alarm_signal r ON r.tenant_id=a.tenant_id AND r.action_id=a.id
     WHERE e.tenant_id=? AND e.state_id=? AND NOT r.skipped
       AND a.status IN ('READY','WAITING','ACCEPTED','UNKNOWN'))`, k.TenantID, h.ID).Scan(&h.Possible).Error
		})
		if err != nil {
			return wf.Checkpoint{}, err
		}
	}
	return wf.Checkpoint{
		PreviousID: h.ID, PreviousRevision: h.StateRevision, GapEnd: h.GapEnd,
		Snapshot: ruleengine.Snapshot{PossiblyActive: h.Possible},
	}, nil
}
