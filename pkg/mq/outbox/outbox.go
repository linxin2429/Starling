// Package outbox 实现事务性发件箱（MQ-38～MQ-43，设计文档 §5.6 领域事件）。
//
//   - SchemaUp / SchemaDown：mq_outbox 与 mq_inbox 的 DDL，供各服务的 goose 迁移引用，例如注册为 Go 迁移：
//
//     exec := func(q string) func(context.Context, *sql.Tx) error {
//     return func(ctx context.Context, tx *sql.Tx) error { _, err := tx.ExecContext(ctx, q); return err }
//     }
//     goose.NewGoMigration(20261108000000,
//     &goose.GoFunc{RunTx: exec(outbox.SchemaUp)}, &goose.GoFunc{RunTx: exec(outbox.SchemaDown)})
//
//   - Writer.Add：在业务事务中写入事件（消息头在写入时构造，traceparent 取自业务请求的 ctx，消费端可续接追踪）；
//
//   - Relay：经 pkg/leader 选主，只有 leader 批量读取未发布记录（FOR UPDATE SKIP LOCKED）、以记录 ID 作
//     Nats-Msg-Id 发布、收到 PubAck 后标记已发布，并定期清理已发布的 outbox 记录与过期的 inbox 记录。
//     发布失败的记录按失败次数指数退避（next_attempt_at），退避期内不参与拉取，不阻塞后续记录；
//     永久错误或失败次数达到 RelayConfig.MaxAttempts 的记录被隔离（dead_at），修复后用 Requeue 放回。
package outbox

import (
	"context"
	_ "embed" // 嵌入 DDL
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// SchemaUp 是创建 mq_outbox 与 mq_inbox 的 DDL（可重复执行）。
//
//go:embed schema/up.sql
var SchemaUp string

// SchemaDown 是删除 mq_outbox 与 mq_inbox 的 DDL（仅限本地与测试环境）。
//
//go:embed schema/down.sql
var SchemaDown string

// WriterOptions 定制 Writer。
type WriterOptions struct {
	// Service 为服务名，ce-source 默认取 /iot/<Service>；必填。
	Service string
	// Clock 为时间来源（ce-time 默认值与 created_at），默认系统时钟。
	Clock clock.Clock
	// IDs 为 mid 生成器，默认 UUIDv7。
	IDs idgen.Generator
}

// Writer 在业务事务中写入待发布事件。并发安全。
type Writer struct {
	builder *mq.Builder
	clock   clock.Clock
}

// NewWriter 创建写入器。
func NewWriter(opts WriterOptions) *Writer {
	c := opts.Clock
	if c == nil {
		c = clock.Real()
	}
	return &Writer{builder: mq.NewBuilder(opts.Service, c, opts.IDs), clock: c}
}

// Add 在 tx（业务事务，通常为 (*db.DB).Tx 的返回值）中写入一条事件：校验事件、构造完整消息头（含 traceparent），
// 与业务数据一起提交或回滚（MQ-38）。ev.ID 为空时生成 UUIDv7，作为记录 ID 与 mid。
func (w *Writer) Add(ctx context.Context, tx *gorm.DB, ev mq.Event) error {
	return w.AddAt(ctx, tx, ev, time.Time{})
}

// AddAt 在业务事务中登记事件。at 是最早尝试发布的时刻，零值表示立即可发。
// 消息的业务时间和发件箱创建时间都不受延迟影响。
func (w *Writer) AddAt(ctx context.Context, tx *gorm.DB, ev mq.Event, at time.Time) error {
	msg, err := w.builder.Build(ctx, &ev)
	if err != nil {
		return fmt.Errorf("outbox: %w", err)
	}
	headers, err := json.Marshal(msg.Header)
	if err != nil {
		return fmt.Errorf("outbox: 序列化消息头: %w", err)
	}
	var tenant any
	if ev.Tenant != uuid.Nil {
		tenant = ev.Tenant
	}
	columns := "id, tenant_id, subject, ce_type, headers, payload, created_at"
	values := "?, ?, ?, ?, ?, ?, ?"
	args := []any{ev.ID, tenant, msg.Subject, ev.Type, string(headers), msg.Data, w.clock.Now()}
	if !at.IsZero() {
		columns += ", next_attempt_at"
		values += ", ?"
		args = append(args, at)
	}
	err = tx.WithContext(ctx).Exec("INSERT INTO mq_outbox ("+columns+") VALUES ("+values+")", args...).Error
	if err != nil {
		return fmt.Errorf("outbox: 写入事件 %s: %w", ev.ID, err)
	}
	return nil
}
