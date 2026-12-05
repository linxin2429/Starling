package biz

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 本文件实现 Idempotency-Key 的幂等（设计第 5.5、6.3、8.6 节，D10，API-82）：键格式、请求摘要、记录键、两级字节预算的判定、
// 状态机（处理中 p → 已完成 d / 结果未知 u，或释放）与按探针的结果分类。HTTP 细节（读请求体、缓冲响应、回放写回）在
// service 层。

// 协议常量（设计第 10 节「协议常量」）。
const (
	// IdempotencyKeyHeader 是幂等键请求头（INVALID_ARGUMENT 的 metadata header 取值）。
	IdempotencyKeyHeader = "Idempotency-Key"
	// IdempotencyKeyMaxLen 是幂等键的最大长度。
	IdempotencyKeyMaxLen = 128
	// IdempotencyLeaseMargin 是占位租期在请求截止时间之外的余量：租期 = 截止时间剩余 + 5 秒。
	IdempotencyLeaseMargin = 5 * time.Second
	// MetadataIdempotencyState 是幂等冲突与预算耗尽错误的 metadata 键。
	MetadataIdempotencyState = "idempotency_state"
	// MetadataRetryAfterMs 是建议的重试等待毫秒数（与 httpx.MetadataRetryAfterMs 相同）。
	MetadataRetryAfterMs = "retry_after_ms"

	// kib 是预算的计量单位（字节）。
	kib = 1024
	// recordOverheadBytes 是一条记录除响应体与 Content-Type 外的估算开销（哈希字段名、状态、owner、摘要、状态码与键）。
	recordOverheadBytes = 256
)

// idempotency_state 的取值（设计第 8.4 节）。
const (
	IdempotencyStateInProgress             = "in_progress"
	IdempotencyStateCompletedNotReplayable = "completed_not_replayable"
	IdempotencyStateOutcomeUnknown         = "outcome_unknown"
	IdempotencyStateQuotaExhausted         = "quota_exhausted"
)

// idempotency_requests 的 result（设计第 14 节）。
const (
	IdempotencyAcquired       = "acquired"
	IdempotencyReplayed       = "replayed"
	IdempotencyInProgress     = "in_progress"
	IdempotencyMismatch       = "mismatch"
	IdempotencyNotReplayable  = "not_replayable"
	IdempotencyOutcomeUnknown = "outcome_unknown"
	IdempotencyReleased       = "released"
	IdempotencyUnknown        = "unknown"
	IdempotencyTooLarge       = "too_large"
	IdempotencyOverQuota      = "over_quota"
	IdempotencyBytesOverQuota = "bytes_over_quota"
	IdempotencyRecordFailed   = "record_failed"
	IdempotencyUnavailable    = "unavailable"
)

// 幂等判定返回的错误（设计第 8.4 节）。IDEMPOTENCY_KEY_REUSED 见 ErrIdempotencyKeyReused，存储不可用见 ErrStateUnavailable。
var (
	// ErrIdempotencyKeyInvalid 表示 Idempotency-Key 格式非法（metadata header = Idempotency-Key）。
	ErrIdempotencyKeyInvalid = errorx.InvalidArgument(errorx.ReasonInvalidArgument,
		"Idempotency-Key 须为 1～128 位字母、数字或 . _ : -").WithMetadata(MetadataHeader, IdempotencyKeyHeader)
	// ErrIdempotencyInProgress 表示同一幂等键的首次请求仍在处理（409，Retry-After 1）。
	ErrIdempotencyInProgress = errorx.Aborted(errorx.ReasonConflict, "相同幂等键的请求仍在处理中，请稍后重试").
					WithMetadata(MetadataIdempotencyState, IdempotencyStateInProgress, MetadataRetryAfterSeconds, "1")
	// ErrIdempotencyNotReplayable 表示首次请求已完成，但结果含一次性凭据或未保存，不能回放（409）。
	ErrIdempotencyNotReplayable = errorx.Aborted(errorx.ReasonConflict, "相同幂等键的请求已完成，结果不可回放").
					WithMetadata(MetadataIdempotencyState, IdempotencyStateCompletedNotReplayable)
	// ErrIdempotencyOutcomeUnknown 表示首次请求的结果未知（后端可能已执行），客户端应先查询资源再换新键（409）。
	ErrIdempotencyOutcomeUnknown = errorx.Aborted(errorx.ReasonConflict, "相同幂等键的请求结果未知，请先查询资源确认").
					WithMetadata(MetadataIdempotencyState, IdempotencyStateOutcomeUnknown)
	// ErrIdempotencyQuotaExhausted 表示幂等记录的租户或全局预算已耗尽（429，另带 retry_after_ms），请求不转发。
	ErrIdempotencyQuotaExhausted = errorx.ResourceExhausted(errorx.ReasonRateLimited, "幂等记录配额已用尽，请稍后重试").
					WithMetadata(MetadataIdempotencyState, IdempotencyStateQuotaExhausted)
)

// IdempotencyState 是幂等记录的状态（设计第 6.3 节）。
type IdempotencyState string

// 幂等记录的状态。
const (
	IdempotencyPending IdempotencyState = "p"
	IdempotencyDone    IdempotencyState = "d"
	IdempotencyUnsure  IdempotencyState = "u"
)

// IdempotencyKey 是幂等记录的定位：租户（代租户为目标租户，32 位紧凑形式）与记录哈希（32 位十六进制）。
type IdempotencyKey struct {
	Tenant string
	Hash   string
}

// StoredResponse 是可回放的响应：状态码、Content-Type 与首次请求的原始响应体。
type StoredResponse struct {
	Status      int
	ContentType string
	Body        []byte
}

// IdempotencyRecord 是已存在的幂等记录。
type IdempotencyRecord struct {
	State  IdempotencyState
	Digest string
	// Replayable 只对已完成的记录有意义：true 时 Response 为首次请求的响应。
	Replayable bool
	Response   StoredResponse
}

// IdempotencyConfig 是幂等参数（配置 idempotency.ttl / max_response_bytes）。
type IdempotencyConfig struct {
	// TTL 为已完成与结果未知记录的保留时长。
	TTL time.Duration
	// MaxResponseBytes 为可保存的响应体上限，超过时只记「已完成、不可回放」。
	MaxResponseBytes int
}

// IdempotencyRequest 是一次带 Idempotency-Key 的已认证非 GET 请求。
type IdempotencyRequest struct {
	// Principal 为认证结果中的主体（可能已按代租户改写）。
	Principal *principal.Principal
	// Route 为匹配到的路由（方法、模板与 replayable）。
	Route Route
	// Key 为 Idempotency-Key 请求头的值（未校验）。
	Key string
	// Path、RawQuery、ContentType 与 Body 为请求的原始路径、原始查询串、Content-Type 与完整请求体（摘要输入）。
	Path        string
	RawQuery    string
	ContentType string
	Body        []byte
	// Deadline 为请求截止时间（租期 = 剩余时间 + IdempotencyLeaseMargin）。
	Deadline time.Time
}

// IdempotencyTicket 是一次成功占位：Finish 据此写入结果或释放。
type IdempotencyTicket struct {
	key        IdempotencyKey
	owner      string
	replayable bool
}

// IdempotencyOutcome 是已占位请求的处理结果（判定依据来自出站 stats 探针，设计第 8.6 节）。
type IdempotencyOutcome struct {
	// Sent 表示请求已写到后端连接上（*stats.OutPayload）。
	Sent bool
	// HeaderReceived 表示后端已发出响应头（*stats.InHeader）。后端返回错误状态时只发 trailer，收到响应头后的失败发生在本地。
	HeaderReceived bool
	// FromBackend 表示状态由后端给出（*stats.InTrailer），而不是本地超时或传输中断。
	FromBackend bool
	// Ended 表示后端调用已结束，Code 为最终状态码（*stats.End）。
	Ended bool
	// Code 为后端调用的最终状态码（取值与 gRPC codes 相同）。
	Code errorx.Code
	// Response 为写给客户端的响应。
	Response StoredResponse
}

// IdempotencyAction 是对已占位请求的处置。
type IdempotencyAction int

// 处置（设计第 8.6 节「结果分类」）。
const (
	// ActionComplete 为确定结果：写入「已完成」。
	ActionComplete IdempotencyAction = iota + 1
	// ActionRelease 为确定未执行：删除占位，可用同一键重试。
	ActionRelease
	// ActionMarkUnknown 为结果未知：写入「结果未知」，重复请求返回 outcome_unknown。
	ActionMarkUnknown
)

// ClassifyOutcome 按「请求是否已写到后端连接上」与「后端是否明确返回了表示未执行的状态」把结果分为三类：
//
//   - 请求未写出（失败发生在调用后端之前，或连接未就绪的快速 UNAVAILABLE）、后端明确返回（有 trailer）的
//     UNAUTHENTICATED / UNAVAILABLE / RESOURCE_EXHAUSTED / ABORTED / UNIMPLEMENTED → 释放；
//   - 后端返回的 2xx 与其余 4xx 类状态 → 已完成；
//   - 请求已写出后 DEADLINE_EXCEEDED、取消、没有 trailer 的失败（传输中断）、后端返回的 INTERNAL / UNKNOWN /
//     DATA_LOSS，以及调用成功但写给客户端的不是 2xx → 结果未知；
//   - 后端已发出响应头之后的失败（如响应超过客户端接收上限的本地 RESOURCE_EXHAUSTED）→ 结果未知：后端返回错误状态时
//     只发 trailer，收到响应头说明后端已执行完并给出了响应。
func ClassifyOutcome(o IdempotencyOutcome) IdempotencyAction {
	if !o.Sent {
		return ActionRelease
	}
	if !o.Ended {
		return ActionMarkUnknown
	}
	if o.Code != errorx.CodeOK && o.HeaderReceived {
		return ActionMarkUnknown // 后端已给出响应，失败发生在本地（如超过接收上限）
	}
	switch o.Code {
	case errorx.CodeOK:
		if o.Response.Status >= 200 && o.Response.Status < 300 {
			return ActionComplete
		}
		return ActionMarkUnknown
	case errorx.CodeUnauthenticated, errorx.CodeUnavailable, errorx.CodeResourceExhausted, errorx.CodeAborted,
		errorx.CodeUnimplemented:
		if o.FromBackend {
			return ActionRelease
		}
		return ActionMarkUnknown
	case errorx.CodeDeadlineExceeded, errorx.CodeCanceled, errorx.CodeInternal, errorx.CodeUnknown, errorx.CodeDataLoss:
		return ActionMarkUnknown
	default:
		if o.FromBackend {
			return ActionComplete
		}
		return ActionMarkUnknown
	}
}

// ValidIdempotencyKey 判断幂等键格式：1～128 位 A-Z a-z 0-9 . _ : -。
func ValidIdempotencyKey(key string) bool {
	if key == "" || len(key) > IdempotencyKeyMaxLen {
		return false
	}
	for i := range len(key) {
		c := key[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '.', c == '_', c == ':', c == '-':
		default:
			return false
		}
	}
	return true
}

// RequestDigest 返回请求摘要（设计第 8.6 节）：SHA-256（方法、路由模板、原始路径、按键排序的查询串、Content-Type、请求体），
// 各段带 8 字节长度前缀，64 位小写十六进制。
func RequestDigest(method, template, path, rawQuery, contentType string, body []byte) string {
	h := sha256.New()
	for _, s := range []string{method, template, path, canonicalQuery(rawQuery), contentType} {
		writeSegment(h, []byte(s))
	}
	writeSegment(h, body)
	return hex.EncodeToString(h.Sum(nil))
}

// canonicalQuery 把查询串按参数名稳定排序（同名参数保持原顺序）；参数保持原始编码，不解码。
func canonicalQuery(raw string) string {
	if raw == "" {
		return ""
	}
	pairs := strings.Split(raw, "&")
	name := func(p string) string { n, _, _ := strings.Cut(p, "="); return n }
	slices.SortStableFunc(pairs, func(a, b string) int { return strings.Compare(name(a), name(b)) })
	return strings.Join(pairs, "&")
}

func writeSegment(h hash.Hash, b []byte) {
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(b)))
	_, _ = h.Write(n[:]) // hash.Hash 的 Write 不会返回错误
	_, _ = h.Write(b)
}

// recordHash 返回记录哈希：SHA-256（主体类型、主体 ID、本人租户、HTTP 方法、路由模板、键）前 32 位十六进制。不同主体使用
// 同一个键互不影响。
func recordHash(p *principal.Principal, route Route, key string) string {
	home := p.TenantID
	if p.HomeTenantID != "" {
		home = p.HomeTenantID
	}
	h := sha256.New()
	for _, s := range []string{p.Type.String(), p.ID, home, route.Method, route.Template, key} {
		writeSegment(h, []byte(s))
	}
	return hex.EncodeToString(h.Sum(nil))[:32]
}

// Idempotency 是幂等用例（设计第 5.5 节）：Begin 校验键、查询预算并占位，或返回回放 / 冲突；Finish 按结果分类写入或释放。
// 可并发使用。
type Idempotency struct {
	store   IdempotencyStore
	budget  IdempotencyBudget
	metrics IdempotencyMetrics
	clock   clock.Clock
	cfg     IdempotencyConfig
}

// NewIdempotency 创建幂等用例。
func NewIdempotency(store IdempotencyStore, budget IdempotencyBudget, metrics IdempotencyMetrics, clk clock.Clock,
	cfg IdempotencyConfig,
) (*Idempotency, error) {
	if store == nil || budget == nil || metrics == nil || clk == nil {
		return nil, errors.New("apigw: 幂等需要记录存储、预算、指标与时钟")
	}
	if cfg.TTL <= 0 || cfg.MaxResponseBytes <= 0 {
		return nil, errors.New("apigw: 幂等参数非法（ttl、max_response_bytes 须为正数）")
	}
	return &Idempotency{store: store, budget: budget, metrics: metrics, clock: clk, cfg: cfg}, nil
}

// Begin 处理一次带 Idempotency-Key 的请求：键非法返回 INVALID_ARGUMENT；预算任一级耗尽返回 RATE_LIMITED
// （quota_exhausted，不占位）；占位成功返回 ticket（调用方转发后必须调用 Finish）；记录已完成且可回放时返回首次响应；
// 其余返回 IDEMPOTENCY_KEY_REUSED（摘要不同）或 CONFLICT（处理中、不可回放、结果未知）。存储失败返回 ErrStateUnavailable 类
// 错误（不转发）。result 为本次计入 idempotency_requests 的结果（访问日志的 idempotency 字段）；键非法与缺少主体不计指标，
// result 为空。
func (u *Idempotency) Begin(ctx context.Context, req IdempotencyRequest,
) (ticket *IdempotencyTicket, replay *StoredResponse, result string, err error) {
	p := req.Principal
	if p == nil || p.TenantID == "" || p.ID == "" || req.Deadline.IsZero() {
		return nil, nil, "", errorx.Internal(errorx.ReasonInternal, "幂等处理缺少主体或截止时间")
	}
	if !ValidIdempotencyKey(req.Key) {
		return nil, nil, "", ErrIdempotencyKeyInvalid
	}
	key := IdempotencyKey{Tenant: compactID(p.TenantID), Hash: recordHash(p, req.Route, req.Key)}
	digest := RequestDigest(req.Route.Method, req.Route.Template, req.Path, req.RawQuery, req.ContentType, req.Body)
	retryAfter, ok, err := u.budget.Check(ctx, key.Tenant)
	if err != nil {
		return nil, nil, u.count(IdempotencyUnavailable), err
	}
	if !ok {
		ms := int64(math.Ceil(float64(retryAfter) / float64(time.Millisecond)))
		retry := strconv.FormatInt(max(ms, 1), 10)
		return nil, nil, u.count(IdempotencyOverQuota),
			ErrIdempotencyQuotaExhausted.WithMetadata(MetadataRetryAfterMs, retry)
	}
	// owner 是本次占位的随机标识（crypto/rand.Text，26 位 base32），complete、mark_unknown 与 release 据此识别本次占位
	owner := rand.Text()
	lease := req.Deadline.Sub(u.clock.Now()) + IdempotencyLeaseMargin
	rec, acquired, err := u.store.Acquire(ctx, key, owner, digest, lease)
	if err != nil {
		return nil, nil, u.count(IdempotencyUnavailable), err
	}
	if acquired {
		return &IdempotencyTicket{key: key, owner: owner, replayable: req.Route.Replayable}, nil,
			u.count(IdempotencyAcquired), nil
	}
	replay, result, err = u.existing(rec, digest)
	return nil, replay, result, err
}

// existing 按已存在的记录给出回放或冲突：摘要不同优先（任一状态），其余按状态。
func (u *Idempotency) existing(rec IdempotencyRecord, digest string) (*StoredResponse, string, error) {
	switch {
	case rec.Digest != digest:
		return nil, u.count(IdempotencyMismatch), ErrIdempotencyKeyReused
	case rec.State == IdempotencyPending:
		return nil, u.count(IdempotencyInProgress), ErrIdempotencyInProgress
	case rec.State == IdempotencyDone && rec.Replayable:
		resp := rec.Response
		return &resp, u.count(IdempotencyReplayed), nil
	case rec.State == IdempotencyDone:
		return nil, u.count(IdempotencyNotReplayable), ErrIdempotencyNotReplayable
	case rec.State == IdempotencyUnsure:
		return nil, u.count(IdempotencyOutcomeUnknown), ErrIdempotencyOutcomeUnknown
	default:
		return nil, u.count(IdempotencyUnavailable),
			fmt.Errorf("%w: 幂等记录状态 %q 非法", ErrStateUnavailable, rec.State)
	}
}

// count 计入一次幂等结果并原样返回。
func (u *Idempotency) count(result string) string {
	u.metrics.IdempotencyRequest(result)
	return result
}

// Finish 按 ClassifyOutcome 写入「已完成」「结果未知」或释放占位。ctx 不应随客户端断开取消（调用方传入与请求解耦的 ctx）。
// result 为本次最后计入 idempotency_requests 的结果（released、unknown、too_large、bytes_over_quota 或 record_failed）；
// 可回放的正常完成不另计，result 为空。
//
// complete 或 mark_unknown 写入失败时计 record_failed 并返回错误：占位在租期后消失，此后的重试可能重复执行（R-5）。release
// 失败同样返回错误，但不计任何结果：占位保留到租期结束（期间重复请求得到 in_progress），不会导致重复执行。调用方对错误记录
// ERROR 日志，响应照常写回客户端。
func (u *Idempotency) Finish(ctx context.Context, t *IdempotencyTicket, o IdempotencyOutcome) (string, error) {
	switch ClassifyOutcome(o) {
	case ActionRelease:
		// 释放失败只会让占位保留到租期结束（期间重复请求得到 in_progress），不会导致重复执行，因此不计 record_failed；
		// data 层已计 state_store_errors。owner 不一致（租期已到期）时无需释放，按已释放计
		if _, err := u.store.Release(ctx, t.key, t.owner); err != nil {
			return "", fmt.Errorf("apigw: 释放幂等占位: %w", err)
		}
		return u.count(IdempotencyReleased), nil
	case ActionMarkUnknown:
		// 预算不足仍写入：释放会让重试再次执行后端（每个在途请求至多超出一条记录），因此忽略 Charge 的 ok
		if _, err := u.budget.Charge(ctx, t.key.Tenant, 1); err != nil {
			return u.recordFailed("扣减幂等预算", err)
		}
		done, err := u.store.MarkUnknown(ctx, t.key, t.owner, u.cfg.TTL)
		if err := lostOrErr(done, err); err != nil {
			return u.recordFailed("写入结果未知记录", err)
		}
		return u.count(IdempotencyUnknown), nil
	default:
		return u.complete(ctx, t, o.Response)
	}
}

// complete 写入「已完成」：路由可回放、响应体不超过上限且两级预算足够时保存响应；否则只记已完成（扣 1 KiB），预算不足时
// 仍写入（每个在途请求至多超出一条记录）。返回值同 Finish。
func (u *Idempotency) complete(ctx context.Context, t *IdempotencyTicket, resp StoredResponse) (string, error) {
	var keep *StoredResponse
	var result string
	switch {
	case !t.replayable:
	case len(resp.Body) > u.cfg.MaxResponseBytes:
		result = u.count(IdempotencyTooLarge)
	default:
		keep = &resp
	}
	if keep != nil {
		ok, err := u.budget.Charge(ctx, t.key.Tenant, recordKiB(resp))
		if err != nil {
			return u.recordFailed("扣减幂等预算", err)
		}
		if !ok {
			result = u.count(IdempotencyBytesOverQuota)
			keep = nil
		}
	}
	if keep == nil {
		if _, err := u.budget.Charge(ctx, t.key.Tenant, 1); err != nil {
			return u.recordFailed("扣减幂等预算", err)
		}
	}
	done, err := u.store.Complete(ctx, t.key, t.owner, keep, u.cfg.TTL)
	if err := lostOrErr(done, err); err != nil {
		return u.recordFailed("写入已完成记录", err)
	}
	return result, nil
}

// errLeaseLost 表示写入时占位已不属于本次请求（租期已到期）。
var errLeaseLost = errors.New("apigw: 幂等占位已过期或被重新占位")

func lostOrErr(done bool, err error) error {
	if err != nil {
		return err
	}
	if !done {
		return errLeaseLost
	}
	return nil
}

// recordFailed 计入 record_failed 并返回包装后的错误。
func (u *Idempotency) recordFailed(what string, err error) (string, error) {
	return u.count(IdempotencyRecordFailed), fmt.Errorf("apigw: %s: %w", what, err)
}

// recordKiB 返回保存响应的记录的预算扣减量：max(1, ceil(记录字节 / 1 KiB))。
func recordKiB(resp StoredResponse) int {
	n := len(resp.Body) + len(resp.ContentType) + recordOverheadBytes
	return max(1, (n+kib-1)/kib)
}
