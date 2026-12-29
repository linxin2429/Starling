package registry

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

var (
	//go:embed lua/claim.lua
	claimScript string
	//go:embed lua/release.lua
	releaseScript string
	//go:embed lua/reconcile.lua
	reconcileScript string
	//go:embed lua/watermark.lua
	watermarkScript string
	//go:embed lua/lower_watermark.lua
	lowerScript string
)

const (
	epochTTL     = int64(30 * 24 * time.Hour / time.Second)
	watermarkTTL = int64((7*24*time.Hour + 10*time.Minute) / time.Second)
)

type nodeWrite struct{ *redis.Cmd }

// NoRetry 禁止应答未知时重发节点写入。重发成功也不能排除首次尝试仍在途。
// MOVED 和 ASK 仍按集群协议重定向。
func (nodeWrite) NoRetry() bool { return true }

func (r *Registry) writeOnce(ctx context.Context, args ...any) *redis.Cmd {
	cmd := redis.NewCmd(ctx, args...)
	if cmd.Name() == "eval" {
		cmd.SetFirstKeyPos(3)
	} else {
		cmd.SetFirstKeyPos(1)
	}
	if err := r.client.Process(ctx, nodeWrite{cmd}); err != nil {
		cmd.SetErr(err)
	}
	return cmd
}

// Claim 原子检查代号与吊销水位，按 Valkey 的微秒时间下限分配 epoch 并覆盖旧会话。
// 返回错误时不得自动重试。调用方必须将该 ClientId 放入核对表。
func (r *Registry) Claim(ctx context.Context, s biz.Session, g biz.Generation) (biz.Claim, error) {
	k := key(s.Key)
	slot := cache.Slot(k)
	replacement := idgen.Compact(idgen.New())
	op, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	cmd := r.writeOnce(op, "eval", claimScript, 4, k, session.EpochKey(s.ProductKey, s.DeviceName),
		watermarkKey(s.Device), generationKey(slot), g.Token, replacement, s.Revision, epochTTL, s.ClientID(),
		s.Node, idgen.Compact(s.TenantID), idgen.Compact(s.ProductID), idgen.Compact(s.DeviceID),
		s.ConnectTime.UnixMilli(), s.MQTTVersion)
	if err := cmd.Err(); err != nil {
		return biz.Claim{}, fmt.Errorf("registry: 会话登记: %w", err)
	}
	fields, err := cmd.StringSlice()
	if err != nil {
		return biz.Claim{}, fmt.Errorf("registry: 登记返回: %w", err)
	}
	result, err := decodeClaim(fields)
	if err != nil {
		return biz.Claim{}, fmt.Errorf("registry: 登记返回: %w", err)
	}
	if result.Status == biz.Stale {
		if fields[1] == replacement {
			// 缺失时已由登记脚本初始化；再以同值 CAS 写入并确认落盘，不覆盖期间的改写。
			genKey := generationKey(slot)
			const pin = "if redis.call('GET',KEYS[1])==ARGV[1] then redis.call('SET',KEYS[1],ARGV[1]) end return 1"
			if _, err := r.persist(ctx, genKey, pin, []string{genKey}, replacement); err != nil {
				return biz.Claim{}, err
			}
		}
		r.observe(slot, g, fields[1])
	}
	return result, nil
}

func (r *Registry) observe(slot int, g biz.Generation, token string) {
	v := &r.generation[slot]
	prev := v.Load()
	if prev == nil || *prev == g {
		v.CompareAndSwap(prev, &biz.Generation{Token: token, Since: r.clock.Now()})
	}
}

func decodeClaim(fields []string) (biz.Claim, error) {
	if len(fields) < 2 {
		return biz.Claim{}, errors.New("登记字段缺失")
	}
	c := biz.Claim{Status: biz.Status(fields[0])}
	var err error
	switch c.Status {
	case biz.Stale:
		_, err = idgen.FromCompact(fields[1])
	case biz.Revoked:
		c.Watermark, err = strconv.ParseInt(fields[1], 10, 64)
	case biz.Superseded:
		c.PriorEpoch, err = strconv.ParseInt(fields[1], 10, 64)
	case biz.Registered:
		if len(fields) != 4 {
			return biz.Claim{}, errors.New("缺失旧会话信息")
		}
		c.Epoch, err = strconv.ParseInt(fields[1], 10, 64)
		if err == nil && fields[2] != "" {
			c.PriorNode = fields[3]
			c.PriorEpoch, err = strconv.ParseInt(fields[2], 10, 64)
		}
	default:
		err = errors.New("未知登记返回状态")
	}
	return c, err
}

// Index 在登记之前或对账开始时将设备加入节点索引。
func (r *Registry) Index(ctx context.Context, node string, keys []biz.Key) error {
	if len(keys) == 0 {
		return nil
	}
	args := make([]any, 0, len(keys)+2)
	args = append(args, "sadd", session.NodeSessionsKey(node))
	for _, k := range keys {
		args = append(args, k.ClientID())
	}
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	if err := r.writeOnce(ctx, args...).Err(); err != nil {
		return fmt.Errorf("registry: 写节点会话索引: %w", err)
	}
	return nil
}

// Release 比较 epoch 和节点后删除条目，仅在该节点没有新会话时移除索引成员。
// 登记明确失败时可以传入 epoch=0，仅清理索引。
func (r *Registry) Release(ctx context.Context, s biz.Session) error {
	op, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	node, err := r.writeOnce(op, "eval", releaseScript, 1, key(s.Key), s.Epoch, s.Node).Text()
	if err != nil {
		return fmt.Errorf("registry: 删除会话: %w", err)
	}
	if node == s.Node {
		return nil
	}
	return r.Unindex(ctx, s.Node, s.ClientID())
}

// Unindex 从宕机节点的索引删除已不属于它的设备。
func (r *Registry) Unindex(ctx context.Context, node, clientID string) error {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	if err := r.writeOnce(ctx, "srem", session.NodeSessionsKey(node), clientID).Err(); err != nil {
		return fmt.Errorf("registry: 移除会话索引成员: %w", err)
	}
	return nil
}

// Reconcile 复核并按需修复条目。计数器、水位或现有会话阻止旧会话复活。
func (r *Registry) Reconcile(ctx context.Context, s biz.Session) (biz.Status, error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer cancel()
	encoded := session.Encode(session.Session{
		TenantID: s.TenantID, ProductID: s.ProductID, DeviceID: s.DeviceID, Epoch: s.Epoch,
		Node: s.Node, ConnectionID: s.ConnectionID(), Revision: s.Revision,
		ConnectTime: s.ConnectTime, MQTTVersion: s.MQTTVersion,
	})
	args := make([]any, 0, 10+2*len(encoded))
	args = append(args, "eval", reconcileScript, 3, key(s.Key),
		session.EpochKey(s.ProductKey, s.DeviceName), watermarkKey(s.Device),
		s.Epoch, s.Node, epochTTL, s.Revision)
	for field, value := range encoded {
		args = append(args, field, value)
	}
	state, err := r.writeOnce(ctx, args...).Text()
	if err != nil {
		return "", fmt.Errorf("registry: 复核会话: %w", err)
	}
	return biz.Status(state), nil
}

// Watermark 将水位提升至至少为给定 revision 并确认落盘。只返回受该事件影响的会话。
// 条目可能属于同名新设备，必须复核租户、设备 ID 与实际使用的 revision。
func (r *Registry) Watermark(ctx context.Context, d biz.Device) (biz.Session, bool, error) {
	k := key(d.Key)
	cmd, err := r.persist(ctx, k, watermarkScript, []string{k, watermarkKey(d)}, d.Revision, watermarkTTL)
	if err != nil {
		return biz.Session{}, false, err
	}
	values, err := cmd.StringSlice()
	if err != nil {
		return biz.Session{}, false, fmt.Errorf("registry: 水位返回: %w", err)
	}
	if len(values) == 0 {
		return biz.Session{}, false, nil
	}
	if len(values) != 5 {
		return biz.Session{}, false, session.ErrInvalidSession
	}
	if values[0] != idgen.Compact(d.TenantID) || values[1] != idgen.Compact(d.DeviceID) {
		return biz.Session{}, false, nil
	}
	revision, err := strconv.ParseInt(values[2], 10, 64)
	if err != nil {
		return biz.Session{}, false, fmt.Errorf("registry: 对比 revision: %w", err)
	}
	if revision >= d.Revision {
		return biz.Session{}, false, nil
	}
	epoch, err := strconv.ParseInt(values[4], 10, 64)
	if err != nil {
		return biz.Session{}, false, fmt.Errorf("registry: 解析 epoch: %w", err)
	}
	d.Revision = revision
	return biz.Session{Device: d, Node: values[3], Epoch: epoch}, true, nil
}

// LowerWatermark 以权威数据纠偏。只有水位仍为 rejected 时才会更换代号。
func (r *Registry) LowerWatermark(ctx context.Context, d biz.Device, rejected int64) (bool, error) {
	k := watermarkKey(d)
	slot := cache.Slot(k)
	gen := r.Generation(d.Key)
	token := idgen.Compact(idgen.New())
	cmd, err := r.persist(ctx, k, lowerScript, []string{k, generationKey(slot)}, rejected, d.Revision, token)
	if err != nil {
		return false, err
	}
	n, err := cmd.Int()
	if err != nil {
		return false, fmt.Errorf("registry: 水位纠偏: %w", err)
	}
	if n == 1 {
		r.observe(slot, gen, token)
	}
	return n == 1, nil
}
