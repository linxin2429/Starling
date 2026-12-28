package outbox

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq"
)

// RuleArchiveSchemaUp 在 rule 库给两个发布队列分别建部分索引，其他服务沿用原索引。
const RuleArchiveSchemaUp = `
CREATE INDEX IF NOT EXISTS idx_mq_outbox_exec_due ON mq_outbox (id)
  WHERE published_at IS NULL AND dead_at IS NULL AND subject LIKE 'rule.exec.%';
CREATE INDEX IF NOT EXISTS idx_mq_outbox_normal_due ON mq_outbox (id)
  WHERE published_at IS NULL AND dead_at IS NULL AND subject NOT LIKE 'rule.exec.%';
CREATE INDEX IF NOT EXISTS idx_mq_outbox_exec_cleanup ON mq_outbox (published_at,id) INCLUDE (tenant_id)
  WHERE published_at IS NOT NULL AND subject LIKE 'rule.exec.%';
CREATE INDEX IF NOT EXISTS idx_mq_outbox_normal_cleanup ON mq_outbox (published_at,id)
  WHERE published_at IS NOT NULL AND subject NOT LIKE 'rule.exec.%';`

// RuleArchiveSchemaDown 在测试库撤销 rule 的专用索引，不影响通用发件箱。
const RuleArchiveSchemaDown = `
DROP INDEX IF EXISTS idx_mq_outbox_exec_due, idx_mq_outbox_normal_due,
    idx_mq_outbox_exec_cleanup, idx_mq_outbox_normal_cleanup;`

// ArchiveItem 是清理前锁定的原发件箱记录。Data 保留原字节用于计算摘要。
type ArchiveItem struct {
	ID          uuid.UUID
	TenantID    uuid.UUID
	PublishedAt time.Time
	Subject     string
	Data        []byte
}

// ArchiveGuard 在同一租户事务内核实核销存根或补记首次发布时间。失败则保留原记录。
// 回调只能进行本库操作，不能持锁请求归档服务。
type ArchiveGuard func(ctx context.Context, tx *gorm.DB, item ArchiveItem) error

type archiveOptions struct {
	config RelayConfig
	guard  ArchiveGuard
	conn   *gorm.DB
	epoch  ArchiveEpoch
}

// ArchiveEpoch 返回 RULE_EXEC 当前流的创建时刻（Unix 纳秒），同名重建后的序号不可复用。
type ArchiveEpoch func(context.Context) (int64, error)

// WithRuleArchivePositions 要求在同一确认事务保存原流代次和 PubAck 序号。
// 仅供已添加 rule_stream_epoch、rule_stream_sequence 两列的 rule 库使用。
func WithRuleArchivePositions(cfg RelayConfig, guard ArchiveGuard, epoch ArchiveEpoch) RelayOption {
	if epoch == nil {
		guard = nil
	}
	return func(r *Relay) {
		r.archive = &archiveOptions{config: cfg, guard: guard, epoch: epoch}
	}
}

func savePositions(tx *gorm.DB, outcomes []outcome, epoch int64) error {
	var ids []uuid.UUID
	var sequences []int64
	for _, item := range outcomes {
		if item.err != nil {
			continue
		}
		if item.sequence == 0 || item.sequence > math.MaxInt64 {
			return errors.New("outbox: 无效的归档确认位置")
		}
		ids = append(ids, item.id)
		sequences = append(sequences, int64(item.sequence))
	}
	if len(ids) == 0 {
		return nil
	}
	q := tx.Exec(`UPDATE mq_outbox m SET rule_stream_epoch=?,rule_stream_sequence=p.seq
		FROM unnest(?::uuid[],?::bigint[]) AS p(id,seq) WHERE m.id=p.id
			AND m.subject LIKE 'rule.exec.%' AND m.published_at IS NULL`, epoch, db.Array(ids), db.Array(sequences))
	if q.Error != nil {
		return fmt.Errorf("outbox: 登记归档流位置: %w", q.Error)
	}
	if q.RowsAffected != int64(len(ids)) {
		return errors.New("outbox: 原归档记录缺失")
	}
	return nil
}

// WithRuleArchive 为 rule 在同一个选主租约下增加独立的归档发布队列。
// 启用后普通队列不会领取或删除 rule.exec.*，归档队列只清理经过 guard 核准的已发记录。
func WithRuleArchive(cfg RelayConfig, guard ArchiveGuard) RelayOption {
	return func(r *Relay) { r.archive = &archiveOptions{config: cfg, guard: guard} }
}

type queueClass int

const (
	allMessages queueClass = iota
	ordinaryMessages
	executionRecords
)

func (q queueClass) predicate() string {
	switch q {
	case ordinaryMessages:
		return " AND subject NOT LIKE 'rule.exec.%'"
	case executionRecords:
		return " AND subject LIKE 'rule.exec.%'"
	case allMessages:
		return ""
	}
	panic("outbox: 未登记的发件箱类别")
}

func (r *Relay) configureArchive(conn *gorm.DB) error {
	if r.archive == nil {
		if r.svc == "rule" {
			return errors.New("outbox: rule 必须注册执行归档队列和清理核验")
		}
		return nil
	}
	a := r.archive
	if r.svc != "rule" || a.guard == nil {
		return errors.New("outbox: 执行归档只允许 rule 注册并提供清理核验")
	}
	if len(r.cfg.PrioritySubjects) != 0 || len(a.config.PrioritySubjects) != 0 {
		return errors.New("outbox: 分队列发布不能叠加 priority_subjects")
	}
	if err := a.config.Validate(); err != nil {
		return fmt.Errorf("outbox: 归档配置: %w", err)
	}
	a.config = a.config.withDefaults()
	a.config.InboxRetention = -1
	a.conn = conn
	if a.config.Retention < DefaultRetention {
		return errors.New("outbox: 已发布的归档原件至少保留 7 天")
	}
	r.store = pgStore{db: conn, class: ordinaryMessages}
	return nil
}

// archiveLoop 在原 leader 的上下文中使用独立的轮询、退避和清理定时器。
// 服务标签用固定值区分归档，避免两个队列互相覆盖积压与延迟指标。
func (r *Relay) archiveLoop(ctx context.Context) error {
	a := &Relay{
		svc: "rule-archive", cfg: r.archive.config, pub: r.pub, elector: r.elector, clock: r.clock,
		logger: r.logger.With("queue", "rule-exec"), metrics: r.metrics,
		store: pgStore{
			db: r.archive.conn, class: executionRecords, guard: r.archive.guard,
			cursor: &archiveCursor{}, epoch: r.archive.epoch,
		},
	}
	return a.loop(ctx)
}

// archiveCursor 只由当前归档 leader 的清理循环使用。一次扫描冻结截止时间，
// 跨批跳过已尝试的键，扫到末尾后回绕。切主后从最旧记录重新核验。
type archiveCursor struct {
	before, at time.Time
	id         uuid.UUID
}

type archiveCandidate struct {
	ID, TenantID uuid.UUID
	PublishedAt  time.Time
}

func (s pgStore) archivePage(ctx context.Context, before time.Time, limit int) ([]archiveCandidate, error) {
	const query = `SELECT id, tenant_id, published_at FROM mq_outbox
		WHERE published_at < ? AND subject LIKE 'rule.exec.%'`
	const order = " ORDER BY published_at,id LIMIT ?"
	var candidates []archiveCandidate
	tx := s.db.WithContext(ctx)
	if s.cursor != nil && !s.cursor.before.IsZero() && !before.Before(s.cursor.before) {
		before = s.cursor.before
		tx = tx.Raw(query+" AND (published_at,id) > (?,?)"+order, before, s.cursor.at, s.cursor.id, limit)
	} else {
		tx = tx.Raw(query+order, before, limit)
	}
	if err := tx.Scan(&candidates).Error; err != nil {
		return nil, fmt.Errorf("outbox: 读取归档候选: %w", err)
	}
	if s.cursor != nil {
		*s.cursor = archiveCursor{}
		if len(candidates) == limit && limit > 0 {
			last := candidates[limit-1]
			*s.cursor = archiveCursor{before: before, at: last.PublishedAt, id: last.ID}
		}
	}
	return candidates, nil
}

// purgeArchive 按过期位置扫描 ID 并按租户分组。收集候选时不取原文，核验回调和删除同事务。
// 同批混入失败租户时继续处理其他租户，失败项仍然保留以便运维查证。
func (s pgStore) purgeArchive(ctx context.Context, before time.Time, limit int) (int64, error) {
	if s.guard == nil {
		return 0, errors.New("outbox: 归档清理缺少核验")
	}
	candidates, err := s.archivePage(ctx, before, limit)
	if err != nil {
		return 0, err
	}
	groups := make(map[uuid.UUID][]uuid.UUID)
	for _, c := range candidates {
		groups[c.TenantID] = append(groups[c.TenantID], c.ID)
	}
	var count int64
	var errs []error
	for tenant, ids := range groups {
		n, err := s.purgeTenant(ctx, tenant, ids, before)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		count += n
	}
	return count, errors.Join(errs...)
}

func (s pgStore) purgeTenant(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID, before time.Time) (int64, error) {
	if tenant == uuid.Nil {
		return 0, errors.New("outbox: 执行归档记录缺少租户")
	}
	ctx = db.WithTenant(ctx, tenant.String())
	var deleted int64
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		const scope = "SELECT set_config('" + db.SettingTenantID + "', ?, true), " +
			"set_config('" + db.SettingBypassRLS + "', 'off', true)"
		if err := tx.Exec(scope, tenant.String()).Error; err != nil {
			return fmt.Errorf("outbox: 设置归档租户: %w", err)
		}
		verified, err := s.approveArchive(ctx, tx, tenant, ids, before)
		if err != nil {
			return err
		}
		if len(verified) == 0 {
			return nil
		}
		res := tx.Exec(`DELETE FROM mq_outbox WHERE tenant_id=? AND id=ANY(?) AND published_at < ?
            AND subject LIKE 'rule.exec.%'`, tenant, db.Array(verified), before)
		if res.Error != nil {
			return fmt.Errorf("outbox: 清理归档原件: %w", res.Error)
		}
		if res.RowsAffected != int64(len(verified)) {
			return errors.New("outbox: 归档清理数目不符")
		}
		deleted = res.RowsAffected
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("outbox: 租户归档回收: %w", err)
	}
	return deleted, nil
}

func (s pgStore) approveArchive(ctx context.Context, tx *gorm.DB, tenant uuid.UUID,
	ids []uuid.UUID, before time.Time,
) ([]uuid.UUID, error) {
	var items []ArchiveItem
	if err := tx.Raw(`SELECT id,tenant_id,published_at,subject,payload AS data FROM mq_outbox
            WHERE tenant_id=? AND id=ANY(?) AND published_at < ? AND subject LIKE 'rule.exec.%'
            ORDER BY published_at, id FOR UPDATE SKIP LOCKED`,
		tenant, db.Array(ids), before).Scan(&items).Error; err != nil {
		return nil, fmt.Errorf("outbox: 锁定已发归档原件: %w", err)
	}
	verified := make([]uuid.UUID, 0, len(items))
	for _, item := range items {
		if item.TenantID != tenant || item.Subject != mq.RuleExecSubject(tenant) {
			return nil, fmt.Errorf("outbox: 执行归档 %s 的租户与路由不符", item.ID)
		}
		if err := s.guard(ctx, tx, item); err != nil {
			return nil, fmt.Errorf("outbox: 归档 %s 清理核验失败: %w", item.ID, err)
		}
		verified = append(verified, item.ID)
	}
	return verified, nil
}
