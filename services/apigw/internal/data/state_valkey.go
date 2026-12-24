package data

import (
	"context"
	"crypto/rand"
	_ "embed" // Lua 脚本以 go:embed 内嵌
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// Valkey 状态表的键（设计第 7.1 节）。吊销条目与纪元以 hash tag {rev} 固定在同一个 slot（ADR-0031 约定 1、6），
// 封禁标记 _synced 与条目同在一个哈希中：数据丢失时标记一并丢失。ID 一律为 32 位小写十六进制紧凑形式。
const (
	// KeyEpoch 为吊销表纪元（同时是 AK/SK nonce 表的恢复纪元）。
	KeyEpoch = revPrefix + "epoch"
	// KeyTenantStates 为租户封禁哈希：字段 <tenant32> → "<状态>:<aggregate_version>"，另有 _synced 与 _gen。
	KeyTenantStates = "iot:apigw:tenant:states"

	revPrefix         = "iot:apigw:{rev}:"
	sessionKeyPrefix  = revPrefix + "sid:"
	userVerKeyPrefix  = revPrefix + "uv:"
	fieldSynced       = "_synced"
	fieldGen          = "_gen"
	revokedMarkerBody = "1"
)

// ErrDurabilityInsufficient 表示 WAITAOF 返回的本地或副本落盘计数低于要求（ADR-0031 约定 7）。
var ErrDurabilityInsufficient = errors.New("apigw: WAITAOF 落盘计数不足")

// stateValkeyCallTimeout 是每一次 Valkey 状态调用（含取连接、建连重拨与命令重试）的上限（设计 D4）：超时与其他错误一律
// 按 UNAVAILABLE 处理。等待落盘的写入另加 state_store.waitaof_timeout。
const stateValkeyCallTimeout = 200 * time.Millisecond

// SessionKey 返回会话吊销条目的键 iot:apigw:{rev}:sid:<tenant32>:<sid32>。
func SessionKey(tenant, session uuid.UUID) string {
	return sessionKeyPrefix + idgen.Compact(tenant) + ":" + idgen.Compact(session)
}

// UserVersionKey 返回 uv 下限的键 iot:apigw:{rev}:uv:<tenant32>:<user32>。
func UserVersionKey(tenant, user uuid.UUID) string {
	return userVerKeyPrefix + idgen.Compact(tenant) + ":" + idgen.Compact(user)
}

// Lua 脚本（单键，设计第 7.1 节）。
var (
	//go:embed lua/revocation_epoch.lua
	luaEpoch string
	//go:embed lua/revocation_uv.lua
	luaUserVersion string
	//go:embed lua/tenant_merge.lua
	luaTenantMerge string
	//go:embed lua/tenant_begin.lua
	luaTenantBegin string
	//go:embed lua/tenant_finish.lua
	luaTenantFinish string

	scriptEpoch        = redis.NewScript(luaEpoch)
	scriptTenantMerge  = redis.NewScript(luaTenantMerge)
	scriptTenantBegin  = redis.NewScript(luaTenantBegin)
	scriptTenantFinish = redis.NewScript(luaTenantFinish)
)

// 纪元脚本的模式。
const (
	epochModeNX  = "nx"
	epochModeSet = "set"
)

// StateStoreConfig 是状态表写入的持久性参数（ADR-0031 约定 7）。
type StateStoreConfig struct {
	// DurableReplicas 为 WAITAOF 要求的副本落盘数（state_store.durable_replicas）。
	DurableReplicas int
	// WAITAOFTimeout 为 WAITAOF 的等待上限（state_store.waitaof_timeout）。
	WAITAOFTimeout time.Duration
}

// StateStore 以 Valkey 实现 biz.StateReader、biz.EpochStore、biz.RevocationWriter 与 biz.TenantStateStore。
// rdb 用于请求路径与重建（读超时 200ms）；wrdb 用于需要等待 WAITAOF 的写入（读超时须覆盖 waitaof_timeout），
// 写入与 WAITAOF 在同一连接上以 pipeline 发送（Cluster 下经 MasterForKey 取键所在节点）。可并发使用。
type StateStore struct {
	rdb     redis.UniversalClient
	wrdb    redis.UniversalClient
	metrics *Metrics
	cfg     StateStoreConfig
}

var (
	_ biz.StateReader      = (*StateStore)(nil)
	_ biz.EpochStore       = (*StateStore)(nil)
	_ biz.RevocationWriter = (*StateStore)(nil)
	_ biz.TenantStateStore = (*StateStore)(nil)
)

// NewStateStore 创建 Valkey 状态表。
func NewStateStore(rdb, wrdb redis.UniversalClient, metrics *Metrics, cfg StateStoreConfig) (*StateStore, error) {
	if rdb == nil || wrdb == nil || metrics == nil {
		return nil, errors.New("apigw: 状态表需要 Valkey 客户端与指标")
	}
	if cfg.DurableReplicas < 0 || cfg.WAITAOFTimeout <= 0 {
		return nil, errors.New("apigw: 状态表的 WAITAOF 参数非法")
	}
	return &StateStore{rdb: rdb, wrdb: wrdb, metrics: metrics, cfg: cfg}, nil
}

// unavailable 计数并把 Valkey 错误包装为 biz.ErrStateUnavailable（fail closed）。
func (s *StateStore) unavailable(op, what string, err error) error {
	s.metrics.StateStoreError(op)
	return fmt.Errorf("%w: %s: %w", biz.ErrStateUnavailable, what, err)
}

// ReadState 实现 biz.StateReader：一次 pipeline 读取会话吊销标记、uv 下限、纪元与封禁字段（含 _synced）。
// Cluster 下 go-redis 按节点拆分并行发送（最多两个分片）。
func (s *StateStore) ReadState(ctx context.Context, q biz.StateQuery) (biz.StateSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, stateValkeyCallTimeout)
	defer cancel()
	pipe := s.rdb.Pipeline()
	var (
		revoked *redis.IntCmd
		userVer *redis.StringCmd
		epoch   *redis.StringCmd
	)
	if q.Session != nil {
		revoked = pipe.Exists(ctx, SessionKey(q.Session.TenantID, q.Session.SessionID))
		userVer = pipe.Get(ctx, UserVersionKey(q.Session.TenantID, q.Session.UserID))
	}
	if q.Epoch {
		epoch = pipe.Get(ctx, KeyEpoch)
	}
	fields := make([]string, 0, len(q.Tenants)+1)
	fields = append(fields, fieldSynced)
	for _, t := range q.Tenants {
		fields = append(fields, idgen.Compact(t))
	}
	states := pipe.HMGet(ctx, KeyTenantStates, fields...)
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return biz.StateSnapshot{}, s.unavailable(OpRead, "读取认证状态", err)
	}
	snap, err := decodeSnapshot(revoked, userVer, epoch, states, q.Tenants)
	if err != nil {
		return biz.StateSnapshot{}, s.unavailable(OpRead, "解析认证状态", err)
	}
	return snap, nil
}

// decodeSnapshot 解析 pipeline 的结果（GET 不存在为 redis.Nil）。
func decodeSnapshot(revoked *redis.IntCmd, userVer, epoch *redis.StringCmd, states *redis.SliceCmd,
	tenants []uuid.UUID,
) (biz.StateSnapshot, error) {
	var snap biz.StateSnapshot
	if revoked != nil {
		n, err := revoked.Result()
		if err != nil {
			return snap, err
		}
		snap.SessionRevoked = n > 0
		v, err := optionalInt(userVer)
		if err != nil {
			return snap, fmt.Errorf("uv 下限: %w", err)
		}
		snap.MinUserVersion = v
	}
	if epoch != nil {
		ms, err := optionalInt(epoch)
		if err != nil {
			return snap, fmt.Errorf("纪元: %w", err)
		}
		if epoch.Err() == nil {
			snap.Epoch, snap.EpochPresent = time.UnixMilli(ms), true
		}
	}
	vals, err := states.Result()
	if err != nil {
		return snap, err
	}
	snap.Synced = vals[0] != nil
	snap.Tenants = make(map[uuid.UUID]biz.TenantEntry, len(tenants))
	for i, t := range tenants {
		raw, ok := vals[i+1].(string)
		if !ok {
			continue
		}
		e, err := parseTenantEntry(raw)
		if err != nil {
			return snap, fmt.Errorf("租户 %s 的封禁条目 %q: %w", t, raw, err)
		}
		snap.Tenants[t] = e
	}
	return snap, nil
}

// optionalInt 解析可能不存在的十进制整数值；不存在时为 0。
func optionalInt(cmd *redis.StringCmd) (int64, error) {
	v, err := cmd.Result()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(v, 10, 64)
}

// parseTenantEntry 解析 "<状态>:<aggregate_version>"。
func parseTenantEntry(raw string) (biz.TenantEntry, error) {
	st, ver, ok := strings.Cut(raw, ":")
	if !ok {
		return biz.TenantEntry{}, errors.New("格式应为 <状态>:<版本>")
	}
	status, err := strconv.Atoi(st)
	if err != nil || (biz.TenantStatus(status) != biz.TenantActive && biz.TenantStatus(status) != biz.TenantDisabled) {
		return biz.TenantEntry{}, fmt.Errorf("状态 %q 非法", st)
	}
	v, err := strconv.ParseInt(ver, 10, 64)
	if err != nil {
		return biz.TenantEntry{}, fmt.Errorf("版本 %q 非法", ver)
	}
	return biz.TenantEntry{Status: biz.TenantStatus(status), Version: v}, nil
}

// InitEpoch 实现 biz.EpochStore：纪元缺失时以 SET NX 写入 Valkey TIME（请求路径，不等待落盘）。
func (s *StateStore) InitEpoch(ctx context.Context) (time.Time, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, stateValkeyCallTimeout)
	defer cancel()
	res, err := scriptEpoch.Run(ctx, s.rdb, []string{KeyEpoch}, epochModeNX).Slice()
	if err != nil {
		return time.Time{}, false, s.unavailable(OpWrite, "初始化吊销表纪元", err)
	}
	epoch, created, err := decodeEpoch(res)
	if err != nil {
		return time.Time{}, false, s.unavailable(OpWrite, "初始化吊销表纪元", err)
	}
	return epoch, created, nil
}

// ResetEpoch 实现 biz.EpochStore：覆盖纪元并在同一连接上等待 WAITAOF。
func (s *StateStore) ResetEpoch(ctx context.Context) (time.Time, error) {
	var res *redis.Cmd
	err := s.durableWrite(ctx, KeyEpoch, func(ctx context.Context, pipe redis.Pipeliner) {
		res = pipe.Eval(ctx, luaEpoch, []string{KeyEpoch}, epochModeSet)
	})
	if err != nil {
		return time.Time{}, s.unavailable(OpWrite, "覆盖吊销表纪元", err)
	}
	vals, err := res.Slice()
	if err == nil {
		var epoch time.Time
		if epoch, _, err = decodeEpoch(vals); err == nil {
			return epoch, nil
		}
	}
	return time.Time{}, s.unavailable(OpWrite, "覆盖吊销表纪元", err)
}

// decodeEpoch 解析纪元脚本的返回值 {毫秒数, 是否写入}。
func decodeEpoch(vals []any) (time.Time, bool, error) {
	if len(vals) != 2 {
		return time.Time{}, false, fmt.Errorf("纪元脚本返回 %d 项", len(vals))
	}
	s, ok1 := vals[0].(string)
	created, ok2 := vals[1].(int64)
	ms, err := strconv.ParseInt(s, 10, 64)
	if !ok1 || !ok2 || err != nil {
		return time.Time{}, false, fmt.Errorf("纪元脚本返回值非法：%v", vals)
	}
	return time.UnixMilli(ms), created == 1, nil
}

// ApplyRevocation 实现 biz.RevocationWriter：每个会话 SET 1 PX ttl，uv 取最大值后 SET PX ttl，最后 WAITAOF；
// 全部键带 {rev}，在同一节点的同一连接上发送。
func (s *StateStore) ApplyRevocation(ctx context.Context, r biz.Revocation, ttl time.Duration) error {
	err := s.durableWrite(ctx, KeyEpoch, func(ctx context.Context, pipe redis.Pipeliner) {
		for _, sid := range r.SessionIDs {
			pipe.Set(ctx, SessionKey(r.TenantID, sid), revokedMarkerBody, ttl)
		}
		if r.RefreshAllowed {
			pipe.Eval(ctx, luaUserVersion, []string{UserVersionKey(r.TenantID, r.UserID)},
				strconv.FormatInt(r.MinUserVersion, 10), ttl.Milliseconds())
		}
	})
	if err != nil {
		return s.unavailable(OpWrite, "写入吊销条目", err)
	}
	return nil
}

// MergeEvent 实现 biz.TenantStateStore：单个租户按版本合并（带跳变上限）后 WAITAOF。
func (s *StateStore) MergeEvent(ctx context.Context, rec biz.TenantRecord, maxJump int64) (biz.MergeResult, error) {
	var res *redis.Cmd
	err := s.durableWrite(ctx, KeyTenantStates, func(ctx context.Context, pipe redis.Pipeliner) {
		res = pipe.Eval(ctx, luaTenantMerge, []string{KeyTenantStates}, mergeArgs(maxJump, rec)...)
	})
	if err != nil {
		return 0, s.unavailable(OpWrite, "合并租户状态事件", err)
	}
	results, err := res.Int64Slice()
	if err != nil || len(results) != 1 {
		return 0, s.unavailable(OpWrite, "合并租户状态事件", fmt.Errorf("脚本返回值非法: %v, %w", results, err))
	}
	switch results[0] {
	case 1:
		return biz.MergeApplied, nil
	case 2:
		return biz.MergeRejectedJump, nil
	default:
		return biz.MergeStale, nil
	}
}

// mergeArgs 构造合并脚本的参数：跳变上限，之后每个租户依次为字段、状态与版本。
func mergeArgs(maxJump int64, recs ...biz.TenantRecord) []any {
	args := make([]any, 0, 1+3*len(recs))
	args = append(args, maxJump)
	for _, r := range recs {
		args = append(args, idgen.Compact(r.TenantID), int(r.Entry.Status), strconv.FormatInt(r.Entry.Version, 10))
	}
	return args
}

// BeginRebuild 实现 biz.TenantStateStore。
func (s *StateStore) BeginRebuild(ctx context.Context) (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("生成重建标识: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, stateValkeyCallTimeout)
	defer cancel()
	gen, err := scriptTenantBegin.Run(ctx, s.rdb, []string{KeyTenantStates}, hex.EncodeToString(b)).Text()
	if err != nil {
		return "", s.unavailable(OpWrite, "开始重建租户状态表", err)
	}
	return gen, nil
}

// MergeRebuildPage 实现 biz.TenantStateStore：一页结果按版本合并（不设跳变上限）。
func (s *StateStore) MergeRebuildPage(ctx context.Context, recs []biz.TenantRecord) error {
	ctx, cancel := context.WithTimeout(ctx, stateValkeyCallTimeout)
	defer cancel()
	if err := scriptTenantMerge.Run(ctx, s.rdb, []string{KeyTenantStates}, mergeArgs(0, recs...)...).Err(); err != nil {
		return s.unavailable(OpWrite, "合并租户状态列表", err)
	}
	return nil
}

// FinishRebuild 实现 biz.TenantStateStore。
func (s *StateStore) FinishRebuild(ctx context.Context, gen string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, stateValkeyCallTimeout)
	defer cancel()
	n, err := scriptTenantFinish.Run(ctx, s.rdb, []string{KeyTenantStates}, gen).Int64()
	if err != nil {
		return false, s.unavailable(OpWrite, "完成重建租户状态表", err)
	}
	return n == 1, nil
}

// TenantSyncedAt 读取上次全量同步时间，供消费者启动时判定缺口。字段缺失时没有可依赖的同步水位。
func (s *StateStore) TenantSyncedAt(ctx context.Context) (time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, stateValkeyCallTimeout)
	defer cancel()
	ms, err := s.rdb.HGet(ctx, KeyTenantStates, fieldSynced).Int64()
	if errors.Is(err, redis.Nil) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, s.unavailable(OpRead, "读取租户状态同步时间", err)
	}
	return time.UnixMilli(ms), nil
}

// Invalidate 实现 biz.TenantStateStore：删除 _synced 与 _gen 后 WAITAOF。
func (s *StateStore) Invalidate(ctx context.Context) error {
	err := s.durableWrite(ctx, KeyTenantStates, func(ctx context.Context, pipe redis.Pipeliner) {
		pipe.HDel(ctx, KeyTenantStates, fieldSynced, fieldGen)
	})
	if err != nil {
		return s.unavailable(OpWrite, "使租户状态表失效", err)
	}
	return nil
}

// durableWrite 在 key 所在节点的同一连接上以 pipeline 发送 write 中的命令与 WAITAOF 1 <durable_replicas> <timeout>，
// 任一命令失败或本地、副本落盘计数不足即返回错误（ADR-0031 约定 7）。调用上限为 200ms + waitaof_timeout。
func (s *StateStore) durableWrite(ctx context.Context, key string,
	write func(ctx context.Context, pipe redis.Pipeliner),
) error {
	ctx, cancel := context.WithTimeout(ctx, stateValkeyCallTimeout+s.cfg.WAITAOFTimeout)
	defer cancel()
	node, err := s.nodeFor(ctx, key)
	if err != nil {
		return err
	}
	pipe := node.Pipeline()
	write(ctx, pipe)
	wait := pipe.Do(ctx, "WAITAOF", 1, s.cfg.DurableReplicas, s.cfg.WAITAOFTimeout.Milliseconds())
	if _, err := pipe.Exec(ctx); err != nil {
		return err
	}
	counts, err := wait.Int64Slice()
	if err != nil {
		return fmt.Errorf("WAITAOF: %w", err)
	}
	if len(counts) != 2 || counts[0] < 1 || counts[1] < int64(s.cfg.DurableReplicas) {
		return fmt.Errorf("%w：本地与副本为 %v，要求 1 与 %d", ErrDurabilityInsufficient, counts, s.cfg.DurableReplicas)
	}
	return nil
}

// nodeFor 返回执行写入的节点：Cluster 下为 key 所在 slot 的主节点，其余部署为客户端本身。
func (s *StateStore) nodeFor(ctx context.Context, key string) (redis.Cmdable, error) {
	if cc, ok := s.wrdb.(*redis.ClusterClient); ok {
		n, err := cc.MasterForKey(ctx, key)
		if err != nil {
			return nil, fmt.Errorf("定位 %s 所在节点: %w", key, err)
		}
		return n, nil
	}
	return s.wrdb, nil
}
