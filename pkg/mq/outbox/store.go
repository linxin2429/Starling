package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"gorm.io/gorm"

	"github.com/dengxinlin/iot-platform/pkg/db"
)

// record 是一条待发布的 outbox 记录。
type record struct {
	id       uuid.UUID
	subject  string
	header   nats.Header
	payload  []byte
	attempts int
	// bad 非空表示记录已损坏（如消息头无法解析），不可能发布成功。
	bad error
}

// outcome 是一条记录的发布结果。err 为 nil 表示已发布；否则 dead 为 true 时隔离该记录，
// 为 false 时在 retryAt 之后重试。
type outcome struct {
	id      uuid.UUID
	err     error
	retryAt time.Time
	dead    bool
}

// stats 是 outbox 积压统计。
type stats struct {
	// pending 为待发布（未隔离）的记录数。
	pending int64
	// oldest 为最老待发布记录的写入时间，没有时为零值。
	oldest time.Time
	// dead 为被隔离的记录数。
	dead int64
}

// store 抽象 Relay 的持久化操作，便于单元测试替换。
type store interface {
	// claim 在一个事务中锁定至多 limit 条到期的待发布记录，调用 publish 发布，再按结果标记，返回处理的记录数。
	claim(ctx context.Context, limit int, now func() time.Time, publish func([]record) []outcome) (int, error)
	// stats 返回积压统计。
	stats(ctx context.Context) (stats, error)
	// purgeOutbox 删除 published_at 早于 before 的记录，至多 limit 条。
	purgeOutbox(ctx context.Context, before time.Time, limit int) (int64, error)
	// purgeInbox 删除 processed_at 早于 before 的 inbox 记录，至多 limit 条。
	purgeInbox(ctx context.Context, before time.Time, limit int) (int64, error)
}

// errBadRecord 表示记录本身已损坏，不可能发布成功。
var errBadRecord = errors.New("outbox: 记录已损坏")

// maxErrorLen 是 last_error 的最大长度（按字节截断，保证 UTF-8 完整）。
const maxErrorLen = 1000

// pgStore 是基于 GORM 的 store 实现。db 为根连接（不处于事务中，通常为 (*db.DB).Gorm()），
// claim 自行开启短事务：FOR UPDATE SKIP LOCKED 的事务需要在同一连接上完成。
type pgStore struct{ db *gorm.DB }

// failures 汇总一批记录中失败的结果。
type failures struct {
	retryIDs  []uuid.UUID
	retryErrs []string
	retryAt   []time.Time
	deadIDs   []uuid.UUID
	deadErrs  []string
}

func (s pgStore) claim(ctx context.Context, limit int, now func() time.Time,
	publish func([]record) []outcome,
) (n int, err error) {
	tx := s.db.WithContext(ctx).Begin()
	if tx.Error != nil {
		return 0, fmt.Errorf("outbox: 开启事务: %w", tx.Error)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback() // 已有错误，回滚失败不再覆盖
		}
	}()
	recs, err := lockBatch(tx, limit, now())
	if err != nil || len(recs) == 0 {
		if err == nil {
			err = tx.Commit().Error
		}
		return 0, err
	}
	// err 是具名返回值：出错时由 defer 回滚，因此这里赋值而不是新声明。
	err = mark(tx, now(), publish(recs))
	if err != nil {
		return 0, err
	}
	err = tx.Commit().Error
	if err != nil {
		return 0, fmt.Errorf("outbox: 提交: %w", err)
	}
	return len(recs), nil
}

// mark 在事务中按发布结果标记记录：已发布、退避重试或隔离。
func mark(tx *gorm.DB, at time.Time, outcomes []outcome) error {
	var (
		published []uuid.UUID
		f         failures
	)
	for _, o := range outcomes {
		switch {
		case o.err == nil:
			published = append(published, o.id)
		case o.dead:
			f.deadIDs = append(f.deadIDs, o.id)
			f.deadErrs = append(f.deadErrs, truncate(o.err.Error()))
		default:
			f.retryIDs = append(f.retryIDs, o.id)
			f.retryErrs = append(f.retryErrs, truncate(o.err.Error()))
			f.retryAt = append(f.retryAt, o.retryAt)
		}
	}
	if len(published) > 0 {
		if err := tx.Exec(`UPDATE mq_outbox SET published_at = ? WHERE id = ANY(?)`,
			at, db.Array(published)).Error; err != nil {
			return fmt.Errorf("outbox: 标记已发布: %w", err)
		}
	}
	if len(f.retryIDs) > 0 {
		if err := tx.Exec(`UPDATE mq_outbox AS o
			SET attempts = o.attempts + 1, last_error = f.err, next_attempt_at = f.next
			FROM unnest(?::uuid[], ?::text[], ?::timestamptz[]) AS f(id, err, next) WHERE o.id = f.id`,
			db.Array(f.retryIDs), db.Array(f.retryErrs), db.Array(f.retryAt)).Error; err != nil {
			return fmt.Errorf("outbox: 记录发布失败: %w", err)
		}
	}
	if len(f.deadIDs) > 0 {
		if err := tx.Exec(`UPDATE mq_outbox AS o
			SET attempts = o.attempts + 1, last_error = f.err, next_attempt_at = NULL, dead_at = ?
			FROM unnest(?::uuid[], ?::text[]) AS f(id, err) WHERE o.id = f.id`,
			at, db.Array(f.deadIDs), db.Array(f.deadErrs)).Error; err != nil {
			return fmt.Errorf("outbox: 隔离无法发布的记录: %w", err)
		}
	}
	return nil
}

// truncate 把错误信息截断到 maxErrorLen 字节以内（不截断 UTF-8 字符）。
func truncate(msg string) string {
	if len(msg) <= maxErrorLen {
		return msg
	}
	cut := maxErrorLen
	for cut > 0 && !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return msg[:cut]
}

// lockBatch 按 id 顺序锁定一批到期的待发布记录（跳过被其他事务锁定、处于退避期或已隔离的记录）。
// 消息头无法解析的记录不中断整批，标记为损坏后由调用方隔离。
func lockBatch(tx *gorm.DB, limit int, now time.Time) ([]record, error) {
	rows, err := tx.Raw(`SELECT id, subject, headers, payload, attempts FROM mq_outbox
		WHERE published_at IS NULL AND dead_at IS NULL AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
		ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED`, now, limit).Rows()
	if err != nil {
		return nil, fmt.Errorf("outbox: 读取未发布记录: %w", err)
	}
	defer rows.Close()
	var recs []record
	for rows.Next() {
		var (
			r   record
			raw []byte
		)
		if err := rows.Scan(&r.id, &r.subject, &raw, &r.payload, &r.attempts); err != nil {
			return nil, fmt.Errorf("outbox: 读取记录: %w", err)
		}
		if err := json.Unmarshal(raw, &r.header); err != nil {
			r.bad = fmt.Errorf("%w: 解析消息头: %w", errBadRecord, err)
		}
		recs = append(recs, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: 读取未发布记录: %w", err)
	}
	return recs, nil
}

func (s pgStore) stats(ctx context.Context) (stats, error) {
	var (
		st     stats
		oldest *time.Time
	)
	err := s.db.WithContext(ctx).Raw(`SELECT count(id) FILTER (WHERE dead_at IS NULL),
			min(created_at) FILTER (WHERE dead_at IS NULL), count(id) FILTER (WHERE dead_at IS NOT NULL)
		FROM mq_outbox WHERE published_at IS NULL`).Row().Scan(&st.pending, &oldest, &st.dead)
	if err != nil {
		return stats{}, fmt.Errorf("outbox: 统计积压: %w", err)
	}
	if oldest != nil {
		st.oldest = *oldest
	}
	return st, nil
}

// Requeue 把被隔离的记录放回发布队列（清除 dead_at 与 next_attempt_at，attempts 归零），返回放回的记录数。
// ids 为空时放回全部被隔离的记录。用于修复根因（如补建 stream、调大 max_payload）后人工恢复，
// conn 可以是根连接或事务。
func Requeue(ctx context.Context, conn *gorm.DB, ids ...uuid.UUID) (int64, error) {
	res := conn.WithContext(ctx).Exec(`UPDATE mq_outbox SET dead_at = NULL, next_attempt_at = NULL, attempts = 0
		WHERE published_at IS NULL AND dead_at IS NOT NULL
			AND (cardinality(?::uuid[]) = 0 OR id = ANY(?))`, db.Array(ids), db.Array(ids))
	if res.Error != nil {
		return 0, fmt.Errorf("outbox: 放回被隔离的记录: %w", res.Error)
	}
	return res.RowsAffected, nil
}

func (s pgStore) purgeOutbox(ctx context.Context, before time.Time, limit int) (int64, error) {
	res := s.db.WithContext(ctx).Exec(`DELETE FROM mq_outbox WHERE id IN (
		SELECT id FROM mq_outbox WHERE published_at < ? ORDER BY published_at LIMIT ?)`, before, limit)
	if res.Error != nil {
		return 0, fmt.Errorf("outbox: 清理已发布记录: %w", res.Error)
	}
	return res.RowsAffected, nil
}

func (s pgStore) purgeInbox(ctx context.Context, before time.Time, limit int) (int64, error) {
	res := s.db.WithContext(ctx).Exec(`DELETE FROM mq_inbox WHERE (consumer, mid) IN (
		SELECT consumer, mid FROM mq_inbox WHERE processed_at < ? ORDER BY processed_at LIMIT ?)`, before, limit)
	if res.Error != nil {
		if db.SQLState(res.Error) == db.SQLStateUndefinedTable {
			return 0, nil // 服务未使用 mq_inbox（表不存在）：无需清理
		}
		return 0, fmt.Errorf("outbox: 清理 inbox 记录: %w", res.Error)
	}
	return res.RowsAffected, nil
}
