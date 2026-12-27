package biz

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// 本文件实现 iam-audit 消费者的落库用例（设计第 6.7 节，ADR-0028）：校验 AUDIT 流上的审计记录，在记录租户的事务内
// 幂等写入原记录，平台人员的跨租户操作再在平台租户的事务内写一份副本。消息解码与 mq 语义的映射在 service 层。

// 审计记录各列的长度上限（字符，与 audit_log 的 CHECK 约束一致）。
const (
	auditMaxActorID      = 128
	auditMaxSessionID    = 64
	auditMaxResourceType = 128
	auditMaxResourceName = 512
	// auditMaxIDSkew 是记录 ID 的时间前缀与发生时间的最大偏差：GetAuditLog 按 ID 时间 ±1 天定位分区。
	auditMaxIDSkew = 24 * time.Hour
)

// auditTokenPattern 是主题各段与 source、action 的格式（与表的 CHECK 约束、pkg/audit 的发布侧校验一致）。
var auditTokenPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// AuditMessage 是一条待落库的审计消息：service 解码后的记录与消息头信息。
type AuditMessage struct {
	// Subject 为消息主题（audit.{svc}.{entity}.{action}）。
	Subject string
	// MessageID 为 ce-id（须等于记录 ID）。
	MessageID string
	// MessageTenant 为 ce-tenant；缺失或格式非法时为 uuid.Nil。
	MessageTenant uuid.UUID
	// Record 为消息体转换得到的记录。由生产方给出的字段之外，ReceivedAt、UpdatedAt、CreatedBy、UpdatedBy、
	// SourceID、OriginTenantID 由用例填写，调用方的取值被忽略。
	Record *AuditRecord
}

// AuditIngestConfig 是发生时间的接收窗口（audit.max_age、audit.max_future_skew）。
type AuditIngestConfig struct {
	// MaxAge 为发生时间早于接收时间的上限。
	MaxAge time.Duration
	// MaxFutureSkew 为发生时间晚于接收时间的上限。
	MaxFutureSkew time.Duration
}

// AuditIngest 是 iam-audit 消费者的落库用例。可并发使用。
type AuditIngest struct {
	tx       Transactor
	logs     AuditLogWriter
	metrics  AuditMetrics
	clock    Clock
	mirrorID MirrorIDFunc
	cfg      AuditIngestConfig
}

// NewAuditIngest 构造审计落库用例；mirrorID 派生平台租户副本的 ID（server 注入 audit.MirrorID）。
func NewAuditIngest(tx Transactor, logs AuditLogWriter, metrics AuditMetrics, clock Clock, mirrorID MirrorIDFunc,
	cfg AuditIngestConfig,
) *AuditIngest {
	return &AuditIngest{tx: tx, logs: logs, metrics: metrics, clock: clock, mirrorID: mirrorID, cfg: cfg}
}

// Reject 记录一条在进入用例之前就无法处理的消息（解码或转换失败）：计 rejected（按处理次数计，同 Ingest），
// 返回包装了 ErrAuditRejected 的错误。
func (a *AuditIngest) Reject(cause error) error {
	a.metrics.AuditRecord(AuditIngestRejected)
	return fmt.Errorf("%w: %w", ErrAuditRejected, cause)
}

// Ingest 校验并落库一批审计消息，结果与 ms 等长同序。结果指标按处理次数计：每条消息每次处理结束时记录一次（原记录与副本
// 合计一次），暂时性错误不记录，由重投后的处理记录；至少一次投递下，同一消息在结算失败后重投会再计一次（如 Ack 失败后重投
// 计 duplicate，DLQ 发布或 Term 失败后重投再计 rejected），进 DLQ 的消息数以 iot_mq_dlq_messages_total 为准：
//   - 校验失败或数据库拒绝：计 rejected，返回包装了 ErrAuditRejected 的错误（进 DLQ，不重试）；
//   - 原记录在记录租户的事务内以主键幂等写入，未插入时同一事务回查：本租户可见为 duplicate，不可见说明主键被其他租户的行
//     占用，计 duplicate_tenant_mismatch，确认消息且不写副本；
//   - 操作者租户为平台租户、记录租户不是平台租户时（原记录 inserted 或 duplicate），在平台租户的另一个事务内幂等写副本，
//     新写入时计 AuditMirrored；副本主键被其他租户占用时本条消息计 duplicate_tenant_mismatch；
//   - 其他错误原样返回（退避重试；原记录已提交时重投按 duplicate 处理并补写副本）。
//
// 不需要写副本的记录按租户分组，每个租户一个事务成批写入（见 storeGroup），一个租户失败不影响其他租户。
func (a *AuditIngest) Ingest(ctx context.Context, ms []AuditMessage) []error {
	errs := make([]error, len(ms))
	recs := make([]*AuditRecord, len(ms))
	var tenants []uuid.UUID
	groups := make(map[uuid.UUID][]int)
	for i, m := range ms {
		rec, err := a.prepare(m)
		if err != nil {
			errs[i] = a.Reject(err)
			continue
		}
		if needsMirror(rec) {
			errs[i] = a.store(ctx, rec)
			continue
		}
		recs[i] = rec
		if _, ok := groups[rec.TenantID]; !ok {
			tenants = append(tenants, rec.TenantID)
		}
		groups[rec.TenantID] = append(groups[rec.TenantID], i)
	}
	for _, tenant := range tenants {
		indexes := groups[tenant]
		group := make([]*AuditRecord, len(indexes))
		for j, i := range indexes {
			group[j] = recs[i]
		}
		for j, err := range a.storeGroup(ctx, tenant, group) {
			errs[indexes[j]] = err
		}
	}
	return errs
}

// errAuditConflict 使成批写入的事务回滚：部分记录的主键已存在，须逐条判定结果。
var errAuditConflict = errors.New("biz: 审计记录主键冲突")

// storeGroup 落库同一租户的一组记录，结果与 group 等长同序。先在一个事务内用一条语句写入，全部新写入时逐条计 inserted；
// 有主键冲突或被数据库拒绝时回滚，改为逐条写入以得出各条的结果；其他错误作用于整组（退避重试）。
func (a *AuditIngest) storeGroup(ctx context.Context, tenant uuid.UUID, group []*AuditRecord) []error {
	errs := make([]error, len(group))
	if len(group) > 1 {
		err := a.tx.InTx(ctx, tenant, func(ctx context.Context) error {
			n, err := a.logs.InsertAuditLogs(ctx, group)
			if err == nil && n != len(group) {
				err = errAuditConflict
			}
			return err
		})
		switch {
		case err == nil:
			for range group {
				a.metrics.AuditRecord(AuditIngestInserted)
			}
			return errs
		case !errors.Is(err, errAuditConflict) && !errors.Is(err, ErrAuditRejected):
			err = fmt.Errorf("成批写入租户 %s 的审计记录: %w", tenant, err)
			for i := range errs {
				errs[i] = err
			}
			return errs
		}
	}
	for i, rec := range group {
		errs[i] = a.store(ctx, rec)
	}
	return errs
}

// needsMirror 判断记录是否须在平台租户另存副本：平台租户的主体操作了其他租户的数据。
func needsMirror(rec *AuditRecord) bool {
	return rec.ActorTenantID == PlatformTenantID && rec.TenantID != PlatformTenantID
}

// store 落库一条已通过校验的记录（含副本），并计结果指标。
func (a *AuditIngest) store(ctx context.Context, rec *AuditRecord) error {
	result, err := a.insert(ctx, rec)
	if err == nil && result != AuditIngestTenantMismatch && needsMirror(rec) {
		result, err = a.mirror(ctx, rec, result)
	}
	if err != nil {
		if errors.Is(err, ErrAuditRejected) {
			a.metrics.AuditRecord(AuditIngestRejected)
		}
		return err
	}
	a.metrics.AuditRecord(result)
	return nil
}

// insert 在记录租户的事务内写入一行，返回 inserted、duplicate 或 duplicate_tenant_mismatch。
func (a *AuditIngest) insert(ctx context.Context, rec *AuditRecord) (string, error) {
	var result string
	err := a.tx.InTx(ctx, rec.TenantID, func(ctx context.Context) error {
		inserted, err := a.logs.InsertAuditLog(ctx, rec)
		if err != nil {
			return err
		}
		if inserted {
			result = AuditIngestInserted
			return nil
		}
		exists, err := a.logs.AuditLogExists(ctx, rec.TenantID, rec.ID, rec.CreatedAt)
		if err != nil {
			return err
		}
		result = AuditIngestTenantMismatch
		if exists {
			result = AuditIngestDuplicate
		}
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("写入租户 %s 的审计记录 %s: %w", rec.TenantID, rec.ID, err)
	}
	return result, nil
}

// mirror 在平台租户写入原记录的副本，返回本条消息的结果：副本主键被其他租户占用时为 duplicate_tenant_mismatch，
// 否则为原记录的结果 origin。
func (a *AuditIngest) mirror(ctx context.Context, rec *AuditRecord, origin string) (string, error) {
	m := *rec
	m.ID = a.mirrorID(rec.ID, PlatformTenantID)
	m.TenantID = PlatformTenantID
	m.SourceID = rec.ID
	m.OriginTenantID = rec.TenantID
	result, err := a.insert(ctx, &m)
	if err != nil {
		return "", err
	}
	switch result {
	case AuditIngestInserted:
		a.metrics.AuditMirrored()
	case AuditIngestTenantMismatch:
		return AuditIngestTenantMismatch, nil
	}
	return origin, nil
}

// prepare 校验消息并返回待写入的原记录（复制，不修改调用方的记录）。
func (a *AuditIngest) prepare(m AuditMessage) (*AuditRecord, error) {
	if m.Record == nil {
		return nil, errors.New("缺少审计记录")
	}
	rec := *m.Record
	if err := checkAuditSubject(m.Subject, &rec); err != nil {
		return nil, err
	}
	if err := checkAuditIdentity(m, &rec); err != nil {
		return nil, err
	}
	if err := checkAuditColumns(&rec); err != nil {
		return nil, err
	}
	now := a.clock.Now().UTC()
	// PostgreSQL 的 timestamptz 精度为微秒：先截断，使写入与回查使用同一个值。
	rec.CreatedAt = rec.CreatedAt.UTC().Truncate(time.Microsecond)
	if rec.CreatedAt.Before(now.Add(-a.cfg.MaxAge)) || rec.CreatedAt.After(now.Add(a.cfg.MaxFutureSkew)) {
		return nil, fmt.Errorf("发生时间 %s 不在接收窗口 [%s, %s] 内", rec.CreatedAt.Format(time.RFC3339Nano),
			now.Add(-a.cfg.MaxAge).Format(time.RFC3339Nano), now.Add(a.cfg.MaxFutureSkew).Format(time.RFC3339Nano))
	}
	rec.ReceivedAt, rec.UpdatedAt = now, now
	rec.CreatedBy, rec.UpdatedBy = AuditCreatedBy, AuditCreatedBy
	rec.SourceID, rec.OriginTenantID = uuid.Nil, uuid.Nil
	return &rec, nil
}

// checkAuditSubject 校验主题为 audit.{svc}.{entity}.{action}，且 source 等于第 2 段、action 等于第 4 段。
func checkAuditSubject(subject string, rec *AuditRecord) error {
	parts := strings.Split(subject, ".")
	if len(parts) != 4 || parts[0] != "audit" || !auditTokenPattern.MatchString(parts[1]) ||
		!auditTokenPattern.MatchString(parts[2]) || !auditTokenPattern.MatchString(parts[3]) {
		return fmt.Errorf("主题 %q 不是 audit.{svc}.{entity}.{action}", subject)
	}
	if rec.Source != parts[1] {
		return fmt.Errorf("source %q 与主题第 2 段 %q 不一致", rec.Source, parts[1])
	}
	if rec.Action != parts[3] {
		return fmt.Errorf("action %q 与主题末段 %q 不一致", rec.Action, parts[3])
	}
	return nil
}

// checkAuditIdentity 校验记录 ID、租户与操作者租户：ID 为 UUIDv7、等于 ce-id，且时间前缀与发生时间相差不超过 1 天；
// tenant_id 非空且等于 ce-tenant；actor_tenant_id 为空、等于 tenant_id 或为平台租户。
func checkAuditIdentity(m AuditMessage, rec *AuditRecord) error {
	idTime, ok := idgen.Timestamp(rec.ID)
	if !ok {
		return fmt.Errorf("记录 ID %s 不是 UUIDv7", rec.ID)
	}
	if ceID, err := uuid.Parse(m.MessageID); err != nil || ceID != rec.ID {
		return fmt.Errorf("记录 ID %s 与 ce-id %q 不一致", rec.ID, m.MessageID)
	}
	if rec.CreatedAt.IsZero() {
		return errors.New("缺少发生时间")
	}
	if d := idTime.Sub(rec.CreatedAt); d > auditMaxIDSkew || d < -auditMaxIDSkew {
		return fmt.Errorf("记录 ID 的时间 %s 与发生时间 %s 相差超过 1 天", idTime.Format(time.RFC3339Nano),
			rec.CreatedAt.UTC().Format(time.RFC3339Nano))
	}
	if rec.TenantID == uuid.Nil {
		return errors.New("缺少 tenant_id")
	}
	if rec.TenantID != m.MessageTenant {
		return fmt.Errorf("tenant_id %s 与 ce-tenant %s 不一致", rec.TenantID, m.MessageTenant)
	}
	switch rec.ActorTenantID {
	case uuid.Nil, rec.TenantID, PlatformTenantID:
	default:
		return fmt.Errorf("操作者租户 %s 既不是记录租户 %s 也不是平台租户", rec.ActorTenantID, rec.TenantID)
	}
	return nil
}

// checkAuditColumns 按 audit_log 的 CHECK 约束预先校验各列（不满足时数据库同样拒绝，预校验给出明确原因）。
func checkAuditColumns(rec *AuditRecord) error {
	switch rec.ActorType {
	case AuditActorUser, AuditActorApp, AuditActorService, AuditActorDevice, AuditActorUnspecified:
	default:
		return fmt.Errorf("操作者类型 %q 非法", rec.ActorType)
	}
	switch rec.Result {
	case LogResultSucceeded, LogResultFailed:
	default:
		return fmt.Errorf("结果 %q 非法", rec.Result)
	}
	if rec.ActorID == "" {
		return errors.New("缺少操作者 ID")
	}
	checks := []struct {
		name     string
		value    string
		min, max int
	}{
		{"actor_id", rec.ActorID, 1, auditMaxActorID},
		{"session_id", rec.SessionID, 0, auditMaxSessionID},
		{"resource_type", rec.ResourceType, 1, auditMaxResourceType},
		{"resource_name", rec.ResourceName, 0, auditMaxResourceName},
	}
	for _, c := range checks {
		if n := utf8.RuneCountInString(c.value); n < c.min || n > c.max {
			return fmt.Errorf("%s 长度 %d 不在 %d～%d 字符内", c.name, n, c.min, c.max)
		}
	}
	return nil
}
