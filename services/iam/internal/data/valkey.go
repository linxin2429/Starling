package data

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// Valkey 登录状态的 key 前缀（设计第 8.5 节；ACL 用户 iam 只能访问 iot:iam:*）。
const (
	keyCaptcha     = "iot:iam:cap:"
	keyFailures    = "iot:iam:lf:"
	keyIPFailures  = "iot:iam:lfi:"
	keyLock        = "iot:iam:lk:"
	ipFailureTTL   = 15 * time.Minute
	hashPrefixSize = 16 // HMAC 前 16 字节（32 位十六进制）
)

// authValkeyCallTimeout 是认证路径单次 Valkey 调用（登录状态与限流，含取连接、建连重拨与命令重试）的时间上限。
// Valkey 拒绝连接或不响应时，go-redis 的建连重拨（每次 100ms 间隔、dial_timeout 5s）与命令重试会让单条命令耗时数秒，
// 直到连续建连失败达到池大小才快速失败；超过上限即按不可用降级（D5、D7），使登录、验证码与刷新在调用方超时之前完成。
// 已建立连接上的读写不受 context 约束（未启用 ContextTimeoutEnabled），由 iam 默认配置的 cache.read_timeout /
// write_timeout 约束。
const authValkeyCallTimeout = 250 * time.Millisecond

// withAuthValkeyTimeout 返回带 authValkeyCallTimeout 上限的 context（不延长调用方更早的截止时间）。
func withAuthValkeyTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, authValkeyCallTimeout)
}

// LoginState 实现 biz.LoginStateStore：key 中只出现 HMAC 后的租户键、登录名与 IP；验证码只存答案的 HMAC。
// key_hash_key 与 captcha.key 各自独立（一钥一用）。Valkey 错误包装为 biz.ErrStateUnavailable。
type LoginState struct {
	rdb        redis.UniversalClient
	keyHashKey []byte
	captchaKey []byte
	clock      clock.Clock
}

var _ biz.LoginStateStore = (*LoginState)(nil)

// NewLoginState 创建登录状态存储。
func NewLoginState(rdb redis.UniversalClient, keyHashKey, captchaKey []byte, clk clock.Clock) *LoginState {
	return &LoginState{rdb: rdb, keyHashKey: keyHashKey, captchaKey: captchaKey, clock: clk}
}

// hash 返回 HMAC-SHA256(key_hash_key, 用途标签 ‖ 0x00 ‖ 小写值) 的前 32 位十六进制。
func (s *LoginState) hash(label, value string) string {
	mac := hmac.New(sha256.New, s.keyHashKey)
	mac.Write([]byte(label))
	mac.Write([]byte{0})
	mac.Write([]byte(strings.ToLower(value)))
	return hex.EncodeToString(mac.Sum(nil)[:hashPrefixSize])
}

// subjectKey 返回 {tkey}:{uhash}：租户存在时租户键为其 ID 的紧凑十六进制，否则为编码的 HMAC（与存在时对称）。
func (s *LoginState) subjectKey(sub biz.LoginSubject) string {
	tkey := s.hash("tenant-code", sub.TenantCode)
	if sub.TenantID != [16]byte{} {
		tkey = idgen.Compact(sub.TenantID)
	}
	return tkey + ":" + s.hash("username", sub.Username)
}

func unavailable(op string, err error) error {
	return fmt.Errorf("%s: %w: %w", op, biz.ErrStateUnavailable, err)
}

// SaveCaptcha 实现 biz.LoginStateStore。
func (s *LoginState) SaveCaptcha(ctx context.Context, captchaID, answer string, ttl time.Duration) error {
	ctx, cancel := withAuthValkeyTimeout(ctx)
	defer cancel()
	if err := s.rdb.Set(ctx, keyCaptcha+captchaID, s.captchaMAC(captchaID, answer), ttl).Err(); err != nil {
		return unavailable("保存验证码", err)
	}
	return nil
}

func (s *LoginState) captchaMAC(captchaID, answer string) string {
	return hex.EncodeToString(crypto.HMACSHA256(s.captchaKey, []byte(captchaID), []byte{0},
		[]byte(strings.ToLower(strings.TrimSpace(answer)))))
}

// VerifyCaptcha 实现 biz.LoginStateStore：GETDEL 保证一次性，常量时间比较。
func (s *LoginState) VerifyCaptcha(ctx context.Context, captchaID, answer string) (bool, error) {
	ctx, cancel := withAuthValkeyTimeout(ctx)
	defer cancel()
	stored, err := s.rdb.GetDel(ctx, keyCaptcha+captchaID).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, unavailable("校验验证码", err)
	}
	return crypto.EqualString(stored, s.captchaMAC(captchaID, answer)), nil
}

// Failures 实现 biz.LoginStateStore。
func (s *LoginState) Failures(ctx context.Context, sub biz.LoginSubject) (int, error) {
	return s.getInt(ctx, keyFailures+s.subjectKey(sub), "读取失败计数")
}

// AddFailure 实现 biz.LoginStateStore。
func (s *LoginState) AddFailure(ctx context.Context, sub biz.LoginSubject, window time.Duration) (int, error) {
	return s.incr(ctx, keyFailures+s.subjectKey(sub), window, "递增失败计数")
}

// IPFailures 实现 biz.LoginStateStore。
func (s *LoginState) IPFailures(ctx context.Context, ip string) (int, error) {
	return s.getInt(ctx, keyIPFailures+s.hash("ip", ip), "读取 IP 失败计数")
}

// AddIPFailure 实现 biz.LoginStateStore。
func (s *LoginState) AddIPFailure(ctx context.Context, ip string) (int, error) {
	return s.incr(ctx, keyIPFailures+s.hash("ip", ip), ipFailureTTL, "递增 IP 失败计数")
}

// LockedUntil 实现 biz.LoginStateStore。
func (s *LoginState) LockedUntil(ctx context.Context, sub biz.LoginSubject) (time.Time, bool, error) {
	ctx, cancel := withAuthValkeyTimeout(ctx)
	defer cancel()
	v, err := s.rdb.Get(ctx, keyLock+s.subjectKey(sub)).Result()
	if errors.Is(err, redis.Nil) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, unavailable("读取锁标记", err)
	}
	ms, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("锁标记格式非法: %w", err)
	}
	until := time.UnixMilli(ms).UTC()
	if !until.After(s.clock.Now()) {
		return time.Time{}, false, nil
	}
	return until, true, nil
}

// Lock 实现 biz.LoginStateStore：同一事务（MULTI）中写锁标记并删除失败计数。
func (s *LoginState) Lock(ctx context.Context, sub biz.LoginSubject, until time.Time) error {
	ttl := until.Sub(s.clock.Now())
	if ttl <= 0 {
		return nil
	}
	key := s.subjectKey(sub)
	ctx, cancel := withAuthValkeyTimeout(ctx)
	defer cancel()
	_, err := s.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, keyLock+key, strconv.FormatInt(until.UnixMilli(), 10), ttl)
		p.Del(ctx, keyFailures+key)
		return nil
	})
	if err != nil {
		return unavailable("写锁标记", err)
	}
	return nil
}

// ClearFailures 实现 biz.LoginStateStore。
func (s *LoginState) ClearFailures(ctx context.Context, sub biz.LoginSubject) error {
	ctx, cancel := withAuthValkeyTimeout(ctx)
	defer cancel()
	if err := s.rdb.Del(ctx, keyFailures+s.subjectKey(sub)).Err(); err != nil {
		return unavailable("清除失败计数", err)
	}
	return nil
}

// Unlock 实现 biz.LoginStateStore。
func (s *LoginState) Unlock(ctx context.Context, sub biz.LoginSubject) error {
	key := s.subjectKey(sub)
	ctx, cancel := withAuthValkeyTimeout(ctx)
	defer cancel()
	if err := s.rdb.Del(ctx, keyLock+key, keyFailures+key).Err(); err != nil {
		return unavailable("解除锁定", err)
	}
	return nil
}

func (s *LoginState) getInt(ctx context.Context, key, op string) (int, error) {
	ctx, cancel := withAuthValkeyTimeout(ctx)
	defer cancel()
	n, err := s.rdb.Get(ctx, key).Int()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, unavailable(op, err)
	}
	return n, nil
}

// incr 递增计数并在首次设置过期时间（EXPIRE NX），同一事务中执行。
func (s *LoginState) incr(ctx context.Context, key string, ttl time.Duration, op string) (int, error) {
	ctx, cancel := withAuthValkeyTimeout(ctx)
	defer cancel()
	var n *redis.IntCmd
	_, err := s.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		n = p.Incr(ctx, key)
		p.ExpireNX(ctx, key, ttl)
		return nil
	})
	if err != nil {
		return 0, unavailable(op, err)
	}
	return int(n.Val()), nil
}
