package mqttspike

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// DefaultKeyPrefix 是会话注册表的 key 前缀（设计文档 §5.5：connector 独占 iot:sess:*）。
const DefaultKeyPrefix = "iot:sess:"

// claimScript 是会话写入的 Lua CAS：只有新 epoch 严格大于已登记的 epoch 时才写入。
// KEYS[1] 为会话 hash；ARGV 为 epoch、node、conn。返回 {是否写入, 旧节点, 旧 epoch}。
var claimScript = redis.NewScript(`
local cur = redis.call('HMGET', KEYS[1], 'epoch', 'node')
local epoch = tonumber(ARGV[1])
if cur[1] and tonumber(cur[1]) >= epoch then
  return {0, cur[2] or '', cur[1]}
end
redis.call('HSET', KEYS[1], 'epoch', ARGV[1], 'node', ARGV[2], 'conn', ARGV[3])
return {1, cur[2] or '', cur[1] or '0'}
`)

// releaseScript 是会话删除的 Lua CAS：只有已登记的 epoch 仍是自己的 epoch 时才删除，
// 被接管的旧连接断开时不会误删新会话。KEYS[1] 为会话 hash，ARGV[1] 为 epoch。返回删除的条数。
var releaseScript = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'epoch') == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`)

// Session 是注册表中的一条会话。
type Session struct {
	// ClientID 为 MQTT ClientId。
	ClientID string
	// Node 为持有会话的节点 ID。
	Node string
	// Epoch 为会话 epoch，每次上线单调递增。
	Epoch int64
	// Conn 为节点内的连接 ID。
	Conn string
}

// ClaimResult 是一次写入的结果。
type ClaimResult struct {
	// Won 为 true 表示写入成功（本次 epoch 最新）；false 表示注册表中已有更大或相等的 epoch。
	Won bool
	// PrevNode 与 PrevEpoch 为写入前登记的会话；PrevNode 为空表示之前没有会话。
	PrevNode  string
	PrevEpoch int64
}

// Registry 是 Valkey 会话注册表。并发安全。
type Registry struct {
	rdb    redis.UniversalClient
	prefix string
}

// NewRegistry 创建会话注册表；prefix 为空时使用 DefaultKeyPrefix。
func NewRegistry(rdb redis.UniversalClient, prefix string) *Registry {
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}
	return &Registry{rdb: rdb, prefix: prefix}
}

// 会话 hash 与 epoch 计数器使用相同的 hash tag，Valkey 集群下落在同一个槽。
func (r *Registry) sessionKey(clientID string) string { return r.prefix + "{" + clientID + "}" }

func (r *Registry) epochKey(clientID string) string { return r.prefix + "{" + clientID + "}:epoch" }

// NextEpoch 用 INCR 生成新的 epoch。计数器不随会话删除，保证同一 ClientId 的 epoch 永远递增。
func (r *Registry) NextEpoch(ctx context.Context, clientID string) (int64, error) {
	n, err := r.rdb.Incr(ctx, r.epochKey(clientID)).Result()
	if err != nil {
		return 0, fmt.Errorf("mqttspike: 生成 epoch: %w", err)
	}
	return n, nil
}

// Claim 以 Lua CAS 写入会话。
func (r *Registry) Claim(ctx context.Context, s Session) (ClaimResult, error) {
	res, err := claimScript.Run(ctx, r.rdb, []string{r.sessionKey(s.ClientID)},
		strconv.FormatInt(s.Epoch, 10), s.Node, s.Conn).Slice()
	if err != nil {
		return ClaimResult{}, fmt.Errorf("mqttspike: 写入会话: %w", err)
	}
	if len(res) != 3 {
		return ClaimResult{}, fmt.Errorf("mqttspike: 写入会话返回 %d 个值", len(res))
	}
	won, ok1 := res[0].(int64)
	node, ok2 := res[1].(string)
	prev, ok3 := res[2].(string)
	if !ok1 || !ok2 || !ok3 {
		return ClaimResult{}, fmt.Errorf("mqttspike: 写入会话返回值类型异常：%v", res)
	}
	prevEpoch, err := strconv.ParseInt(prev, 10, 64)
	if err != nil {
		return ClaimResult{}, fmt.Errorf("mqttspike: 解析旧 epoch: %w", err)
	}
	return ClaimResult{Won: won == 1, PrevNode: node, PrevEpoch: prevEpoch}, nil
}

// Release 以 Lua CAS 删除自己的会话；返回是否删除（epoch 已被更新的会话取代时为 false）。
func (r *Registry) Release(ctx context.Context, clientID string, epoch int64) (bool, error) {
	n, err := releaseScript.Run(ctx, r.rdb, []string{r.sessionKey(clientID)}, strconv.FormatInt(epoch, 10)).Int()
	if err != nil {
		return false, fmt.Errorf("mqttspike: 删除会话: %w", err)
	}
	return n == 1, nil
}

// Get 读取会话；不存在时 ok 为 false。
func (r *Registry) Get(ctx context.Context, clientID string) (s Session, ok bool, err error) {
	vals, err := r.rdb.HMGet(ctx, r.sessionKey(clientID), "epoch", "node", "conn").Result()
	if err != nil {
		return Session{}, false, fmt.Errorf("mqttspike: 读取会话: %w", err)
	}
	return parseSession(clientID, vals)
}

// GetMany 用一次 pipeline 读取多个会话；结果与 clientIDs 一一对应，不存在的会话 Epoch 为 0。
func (r *Registry) GetMany(ctx context.Context, clientIDs []string) ([]Session, error) {
	cmds := make([]*redis.SliceCmd, len(clientIDs))
	_, err := r.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i, id := range clientIDs {
			cmds[i] = p.HMGet(ctx, r.sessionKey(id), "epoch", "node", "conn")
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("mqttspike: 批量读取会话: %w", err)
	}
	out := make([]Session, len(clientIDs))
	for i, cmd := range cmds {
		s, _, err := parseSession(clientIDs[i], cmd.Val())
		if err != nil {
			return nil, err
		}
		out[i] = s
	}
	return out, nil
}

// errBadSession 表示注册表中的会话字段格式异常。
var errBadSession = errors.New("mqttspike: 会话字段格式异常")

func parseSession(clientID string, vals []any) (Session, bool, error) {
	if len(vals) != 3 || vals[0] == nil {
		return Session{ClientID: clientID}, false, nil
	}
	epochStr, ok1 := vals[0].(string)
	node, ok2 := vals[1].(string)
	conn, ok3 := vals[2].(string)
	if !ok1 || !ok2 || !ok3 {
		return Session{}, false, fmt.Errorf("%w：%v", errBadSession, vals)
	}
	epoch, err := strconv.ParseInt(epochStr, 10, 64)
	if err != nil {
		return Session{}, false, fmt.Errorf("%w：epoch=%q", errBadSession, epochStr)
	}
	return Session{ClientID: clientID, Node: node, Epoch: epoch, Conn: conn}, true, nil
}
