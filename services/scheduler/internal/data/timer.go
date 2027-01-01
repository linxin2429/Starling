package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

// Store 只持有应用账号，所有写入都使用显式租户事务。
type Store struct {
	pool   *db.DB
	writer *outbox.Writer
}

// NewStore 将定时器与补投递的 outbox 记录绑定到同一事务。
func NewStore(pool *db.DB, writer *outbox.Writer) *Store {
	return &Store{pool: pool, writer: writer}
}

// InTx 为一组定时器声明其租户，禁止以平台模式调用。
func (s *Store) InTx(ctx context.Context, tenant uuid.UUID, fn func(context.Context) error) error {
	if tenant == uuid.Nil || db.IsPlatform(ctx) {
		return db.ErrTenantMismatch
	}
	return s.pool.InTx(db.WithTenant(ctx, tenant.String()), fn)
}

func (s *Store) tenantTx(ctx context.Context, tenant uuid.UUID) (*gorm.DB, error) {
	if tid, ok := db.TenantFrom(ctx); !ok || tenant == uuid.Nil || tid != tenant.String() || db.IsPlatform(ctx) {
		return nil, db.ErrTenantMismatch
	}
	tx, ok := s.pool.Tx(ctx)
	if !ok {
		return nil, db.ErrTenantRequired
	}
	return tx, nil
}

// DecisionTime 必须在登记事务锁齐现有定时器之后执行，不使用事务开始时间。
func (s *Store) DecisionTime(ctx context.Context, tenant uuid.UUID) (time.Time, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return time.Time{}, err
	}
	var t time.Time
	err = tx.Raw("SELECT clock_timestamp()").Row().Scan(&t)
	return t.UTC(), db.MapError(err)
}

func (s *Store) batchTx(ctx context.Context, ts []*biz.Timer) (*gorm.DB, error) {
	if len(ts) == 0 {
		return nil, errors.New("scheduler: 写入批次不能为空")
	}
	for _, t := range ts {
		if t.TenantID != ts[0].TenantID || t.Owner != ts[0].Owner {
			return nil, db.ErrTenantMismatch
		}
	}
	return s.tenantTx(ctx, ts[0].TenantID)
}

const timerColumns = `
SELECT t.id, t.tenant_id, t.owner, t.kind, t.timer_key, t.shard, t.version, t.state,
       t.fire_id, t.fire_at, t.scheduled_at, t.payload, t.trace_parent, t.ended_at, t.updated_at`

const selectTimerSQL = timerColumns + `
FROM timer t
WHERE t.tenant_id = ? AND t.owner = ?`

const lockOneSQL = selectTimerSQL + ` AND t.kind = ? AND t.timer_key = ? FOR UPDATE OF t`

// 租户分布突变而统计尚未更新时，直接 JOIN unnest 可能扫描整个租户再过滤。
// 先按唯一键逐项查主键。物化主键顺序后逐行加锁，锁定时仍提供完整身份，避免仅按租户扫描。
const lockSQL = `
WITH keys AS MATERIALIZED (
  SELECT k.kind, k.timer_key, (SELECT hit.id FROM timer hit
          WHERE hit.tenant_id = ? AND hit.owner = ? AND hit.kind = k.kind AND hit.timer_key = k.timer_key) AS id
  FROM unnest(?::text[], ?::text[]) AS k(kind, timer_key)
  ORDER BY id
)` + timerColumns + `
FROM keys k CROSS JOIN LATERAL (` + selectTimerSQL + `
   AND t.id = k.id AND t.kind = k.kind AND t.timer_key = k.timer_key
   FOR UPDATE OF t
) t
WHERE k.id IS NOT NULL`

// Lock 按主键顺序加锁，避免两个请求给出相反顺序时死锁。
func (s *Store) Lock(ctx context.Context, tenant uuid.UUID, owner string, keys []biz.Key) ([]*biz.Timer, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return nil, err
	}
	query, args := lockQuery(tenant, owner, keys)
	var rows []timerRow
	if err := tx.Raw(query, args...).Scan(&rows).Error; err != nil {
		return nil, db.MapError(err)
	}
	return timers(rows), nil
}

func lockQuery(tenant uuid.UUID, owner string, keys []biz.Key) (string, []any) {
	if len(keys) == 1 {
		return lockOneSQL, []any{tenant, owner, keys[0].Kind, keys[0].Name}
	}
	kinds, names := make([]string, len(keys)), make([]string, len(keys))
	for i, k := range keys {
		kinds[i], names[i] = k.Kind, k.Name
	}
	return lockSQL, []any{tenant, owner, db.Array(kinds), db.Array(names), tenant, owner}
}

// 多租户请求中，一个租户通常只有一条。单行直接绑定标量，省去构造和解析列数组。
const writeOneSQL = `
WITH batch AS (
  SELECT ?::uuid AS id, ?::uuid AS tenant_id, ?::text AS owner, ?::text AS kind, ?::text AS timer_key,
         ?::smallint AS shard, ?::bigint AS version, ?::text AS state, ?::uuid AS fire_id,
         ?::timestamptz AS fire_at, ?::timestamptz AS scheduled_at, ?::bytea AS payload,
         NULLIF(?::text,'') AS trace_parent, ?::timestamptz AS ended_at, ?::timestamptz AS updated_at, 1 AS ord
)`

// 单个批次只允许同一个租户和登记方。插入显式按 ord 排序，避免多个事务争抢相同的唯一键时死锁。
const writeRowsSQL = `
WITH batch AS (
  SELECT x.id, x.kind, x.timer_key, x.shard, x.version, x.state, x.fire_id, x.fire_at,
         x.scheduled_at, COALESCE(x.payload, ''::bytea) AS payload, NULLIF(x.trace_parent,'') AS trace_parent,
         x.ended_at, x.updated_at, x.ord, ?::uuid AS tenant_id, ?::text AS owner
  FROM unnest(?::uuid[], ?::text[], ?::text[], ?::smallint[], ?::bigint[], ?::text[], ?::uuid[],
              ?::timestamptz[], ?::timestamptz[], ?::bytea[], ?::text[], ?::timestamptz[], ?::timestamptz[])
       WITH ORDINALITY AS x(id,kind,timer_key,shard,version,state,fire_id,fire_at,scheduled_at,
                            payload,trace_parent,ended_at,updated_at,ord)
)`

const insertSQL = `
INSERT INTO timer (id, tenant_id, owner, kind, timer_key, shard, version, state, fire_id, fire_at,
                   scheduled_at, payload, trace_parent, ended_at, created_at, updated_at, created_by, updated_by)
SELECT id, tenant_id, owner, kind, timer_key, shard, version, state, fire_id, fire_at,
       scheduled_at, payload, trace_parent, ended_at, updated_at, updated_at, 'system:' || owner, 'system:' || owner
FROM batch ORDER BY ord
ON CONFLICT (tenant_id, owner, kind, timer_key) DO NOTHING
RETURNING kind, timer_key`

// Insert 一次写入新行，返回成功插入的身份供业务层检查并发创建。
func (s *Store) Insert(ctx context.Context, ts []*biz.Timer) ([]biz.Key, error) {
	tx, err := s.batchTx(ctx, ts)
	if err != nil {
		return nil, err
	}
	var rows []struct {
		Kind string `gorm:"column:kind"`
		Name string `gorm:"column:timer_key"`
	}
	prefix, args := writeBatch(ts)
	if err := tx.Raw(prefix+insertSQL, args...).Scan(&rows).Error; err != nil {
		return nil, db.MapError(err)
	}
	keys := make([]biz.Key, len(rows))
	for i, r := range rows {
		keys[i] = biz.Key{Kind: r.Kind, Name: r.Name}
	}
	return keys, nil
}

const updateSQL = `
UPDATE timer AS t SET version=b.version, state=b.state, fire_id=b.fire_id, fire_at=b.fire_at,
       scheduled_at=b.scheduled_at, payload=b.payload, trace_parent=b.trace_parent, ended_at=b.ended_at,
       updated_at=b.updated_at, updated_by='system:' || b.owner
FROM batch b WHERE t.tenant_id=b.tenant_id AND t.owner=b.owner AND t.id=b.id`

// Update 一次更新此前已锁定的行。任一行丢失时回滚整组。
func (s *Store) Update(ctx context.Context, ts []*biz.Timer) error {
	tx, err := s.batchTx(ctx, ts)
	if err != nil {
		return err
	}
	prefix, args := writeBatch(ts)
	result := tx.Exec(prefix+updateSQL, args...)
	if result.Error != nil {
		return db.MapError(result.Error)
	}
	if result.RowsAffected != int64(len(ts)) {
		return fmt.Errorf("scheduler: 更新 %d/%d 行", result.RowsAffected, len(ts))
	}
	return nil
}

// CountPending 同一快照合计待投递一次性行与已占用周期名额。一次性行只计至上限加一。
func (s *Store) CountPending(ctx context.Context, tenant uuid.UUID, owner string, limit int64) (int64, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return 0, err
	}
	var n int64
	err = tx.Raw(`SELECT count(*) + COALESCE((
  SELECT held FROM cron_capacity WHERE tenant_id = ? AND owner = ?
 ), 0) FROM (
  SELECT 1 FROM timer WHERE tenant_id = ? AND owner = ? AND state = 'pending' LIMIT ?
 ) AS p`, tenant, owner, tenant, owner, limit).Scan(&n).Error
	return n, db.MapError(err)
}

// EnqueueFired 在同一业务事务内补投递已过期的旧版本。
func (s *Store) EnqueueFired(ctx context.Context, ts []*biz.Timer) error {
	tx, err := s.batchTx(ctx, ts)
	if err != nil {
		return err
	}
	err = s.writer.AddBatch(ctx, tx, func(yield func(context.Context, mq.Event) bool) {
		for _, t := range ts {
			if !yield(eventContext(ctx, t.TraceParent), timerEvent(t)) {
				return
			}
		}
	})
	return db.MapError(err)
}

// DeleteEnded 列出清理候选项之后再次校验状态、租户和时间，跳过登记事务持锁的行。
func (s *Store) DeleteEnded(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID, before time.Time) (int64, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return 0, err
	}
	result := tx.Exec(`
 WITH locked AS (
   SELECT id FROM timer
   WHERE tenant_id = ? AND id = ANY(?::uuid[]) AND state <> 'pending' AND ended_at < ?
   FOR UPDATE SKIP LOCKED
 )
 DELETE FROM timer t USING locked WHERE t.id = locked.id AND t.tenant_id = ?`, tenant, db.Array(ids), before, tenant)
	return result.RowsAffected, db.MapError(result.Error)
}

// ReadTimer 按完整身份在同一主库快照核对版本、发布路径与原载荷，原文不离开此方法。
func (s *Store) ReadTimer(ctx context.Context, key biz.TimerKey) (*biz.TimerProof, error) {
	tx, err := s.tenantTx(ctx, key.TenantID)
	if err != nil {
		return nil, err
	}
	var row struct {
		Version                      int64
		State                        biz.State
		FireID                       uuid.UUID
		FireAt, ScheduledAt, EndedAt *time.Time
		Payload                      []byte
		UpdatedBy                    string
	}
	r := tx.Raw(`SELECT version, state, fire_id, fire_at, scheduled_at, ended_at, payload, updated_by
		FROM timer WHERE tenant_id = ? AND owner = ? AND kind = ? AND timer_key = ?`,
		key.TenantID, key.Owner, key.Kind, key.Name).Scan(&row)
	if r.Error != nil || r.RowsAffected == 0 {
		return nil, db.MapError(r.Error)
	}
	p := &biz.TimerProof{
		TimerKey: key, Version: row.Version, State: row.State, FireID: row.FireID, FireAt: row.FireAt,
		ScheduledAt: row.ScheduledAt, EndedAt: row.EndedAt,
	}
	if err := p.Prove(row.UpdatedBy, row.Payload); err != nil {
		return nil, err
	}
	return p, nil
}
