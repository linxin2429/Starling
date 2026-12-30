package mq

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// IngestScriptReceiptSubject 是所有真实脚本池共用的处理凭证路由。
const IngestScriptReceiptSubject = "ingest.receipt.script"

// IngestReceiptSubject 返回原始上行分区的处理凭证路由。
func IngestReceiptSubject(p int) string { return "ingest.receipt." + strconv.Itoa(p) }

// RuleExecSubject 返回租户的规则执行摘要路由。
func RuleExecSubject(tenantID uuid.UUID) string { return "rule.exec." + idgen.Compact(tenantID) }

// RuleExecStream 返回执行归档队列。归档停顿不能占满普通任务队列。
func RuleExecStream(o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: StreamRuleExec, Description: "规则执行摘要（rule → data-writer）",
		Subjects: []string{"rule.exec.*"}, Retention: jetstream.WorkQueuePolicy,
		MaxAge: dataMaxAge, Discard: jetstream.DiscardNew, Duplicates: internalDuplicates,
	})
}

// IngestReceiptsStream 返回上行处理凭证队列。各脚本池凭证共同覆盖同一实际流序号。
func IngestReceiptsStream(o StreamOptions) jetstream.StreamConfig {
	return o.apply(jetstream.StreamConfig{
		Name: StreamIngestReceipts, Description: "上行处理凭证（processor → data-writer）",
		Subjects: []string{"ingest.receipt.*"}, Retention: jetstream.WorkQueuePolicy,
		MaxAge: dataMaxAge, Discard: jetstream.DiscardNew, Duplicates: internalDuplicates,
	})
}

// ProcPlanStream 返回固定来源代内首个规范化结果的条件存储。每个位置只能首次写入，
// 必须由维护者按已提交的关闭边界精确清理，不能设置自动到期。
func ProcPlanStream(epoch uuid.UUID, p int, o StreamOptions) jetstream.StreamConfig {
	cfg := conditionalStream(o)
	cfg.Name = PartitionStreamName(StreamProcPlan, p)
	cfg.Description = "上行规范化结果（临时条件存储）"
	cfg.AllowAtomicPublish = true
	cfg.Subjects = []string{"ingest.plan." + idgen.Compact(epoch) + "." + strconv.Itoa(p) + ".block.>"}
	cfg.DiscardNewPerSubject = true
	return cfg
}

const (
	// ProcGuardSlots 是每个来源分区在重启后复用的静态校验槽数。
	ProcGuardSlots = 64
	// ProcGuardMaxMsgSize 限制一条边界或校验记录的头和正文总长度。
	ProcGuardMaxMsgSize = 2 << 10
)

// ProcGuardStream 返回分区关闭边界与校验槽的独立存储。同一 subject 仅保留最后一次条件写入。
func ProcGuardStream(epoch uuid.UUID, o StreamOptions) jetstream.StreamConfig {
	cfg := conditionalStream(o)
	cfg.Name = StreamProcGuard
	cfg.MaxMsgSize = ProcGuardMaxMsgSize
	cfg.Description = "上行处理关闭边界与校验槽"
	prefix := "ingest.control." + idgen.Compact(epoch) + ".*."
	cfg.Subjects = []string{prefix + "guard", prefix + "verify.*"}
	cfg.DenyPurge = true
	return cfg
}

func conditionalStream(o StreamOptions) jetstream.StreamConfig {
	// JetStream 对未指定的去重窗口默认填 2 分钟。技术写入从不携带消息去重头。
	o.MaxAge = 0
	o.Storage = jetstream.FileStorage
	return o.apply(jetstream.StreamConfig{
		Retention: jetstream.LimitsPolicy, Discard: jetstream.DiscardNew, MaxMsgsPerSubject: 1,
		Duplicates: dataDuplicates, DenyDelete: true,
	})
}

// IsSubjectFull 只识别单个目标的条数上限。NATS 也用 10077 表示整条流字节耗尽，
// 未能确认的拒绝不得用来宣告单个目标投递失败。
func IsSubjectFull(err error) bool {
	e, ok := errors.AsType[*jetstream.APIError](err)
	return ok && e != nil && e.Code == 503 && e.ErrorCode == 10077 &&
		e.Description == "maximum messages per subject exceeded"
}

// ReplayMessage 按原服务持久化的补偿序号构造传输副本。调用者必须先锁定业务意图、授权和原始证据。
// 只接受首发消息，重复调用时同一序号仍使用同一个传输标识。
func ReplayMessage(original *nats.Msg, n int64) (*nats.Msg, error) {
	if original == nil || n <= 0 || original.Reply != "" || len(original.Data) == 0 {
		return nil, fmt.Errorf("%w: 补偿缺少首发消息或正序号", ErrInvalidEvent)
	}
	if err := checkMsg(original); err != nil {
		return nil, err
	}
	h := original.Header
	mid := h.Get(HeaderID)
	if id, err := idgen.Parse(mid); err != nil || id == uuid.Nil || mid != id.String() || h.Get(HeaderMsgID) != mid {
		return nil, fmt.Errorf("%w: 首发消息 ID 不一致", ErrInvalidEvent)
	}
	cloned := make(nats.Header, len(h)+1)
	for k, v := range h {
		if ambiguousHeader(k, v) {
			return nil, fmt.Errorf("%w: 原消息带有重放标记或歧义身份头", ErrInvalidEvent)
		}
		cloned[k] = slices.Clone(v)
	}
	seq := strconv.FormatInt(n, 10)
	set(cloned, HeaderReplay, seq)
	set(cloned, HeaderMsgID, mid+"-r"+seq)
	return &nats.Msg{Subject: original.Subject, Header: cloned, Data: slices.Clone(original.Data)}, nil
}

var sinkGroupPattern = regexp.MustCompile("^[a-z]([a-z0-9-]{0,29}[a-z0-9])?$")

// ValidSinkGroup 校验消息流与登录角色共用的组名，排除无登录权限组和确认收件箱保留名。
func ValidSinkGroup(group string) bool {
	return group != "app" && group != "confirmed" && sinkGroupPattern.MatchString(group)
}

func validateDeploymentStream(cfg *jetstream.StreamConfig) error {
	group, ok := strings.CutPrefix(cfg.Name, StreamSink+"_")
	if !ok {
		return nil
	}
	if !ValidSinkGroup(group) || len(cfg.Subjects) == 0 || !cfg.DiscardNewPerSubject ||
		cfg.MaxMsgsPerSubject <= 0 ||
		cfg.Discard != jetstream.DiscardNew || cfg.Retention != jetstream.WorkQueuePolicy {
		return fmt.Errorf("%w: SINK 分组、租户或逐目标限制无效", ErrStreamMismatch)
	}
	seen := make(map[string]bool, len(cfg.Subjects))
	for _, subject := range cfg.Subjects {
		token := strings.TrimSuffix(strings.TrimPrefix(subject, "sink."), ".>")
		id, err := idgen.FromCompact(token)
		if err != nil || id == uuid.Nil || subject != "sink."+idgen.Compact(id)+".>" || seen[subject] {
			return fmt.Errorf("%w: SINK 必须逐个列出不同的租户", ErrStreamMismatch)
		}
		seen[subject] = true
	}
	return nil
}

func ambiguousHeader(k string, v []string) bool {
	return strings.EqualFold(k, HeaderReplay) || (strings.EqualFold(k, HeaderID) && (k != HeaderID || len(v) != 1)) ||
		(strings.EqualFold(k, HeaderMsgID) && (k != HeaderMsgID || len(v) != 1))
}
