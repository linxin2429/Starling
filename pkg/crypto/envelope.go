package crypto

import (
	"context"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/dengxinlin/iot-platform/pkg/clock"
)

// ErrInvalidAAD 表示信封加密的 AAD 缺少必填字段。
var ErrInvalidAAD = errors.New("crypto: AAD 的租户、表名、列名、行 ID 均不能为空")

const (
	fieldAADLabel = "iot-field-v1"
	dekAADLabel   = "iot-dek-v1"
	// currentVersion 是缓存中「租户当前 DEK」条目使用的占位版本号（真实版本号从 1 开始）。
	currentVersion uint32 = 0
)

// AAD 是字段密文绑定的上下文（SEC-22）：解密时必须提供与加密时完全相同的值，
// 防止密文在行、列、表或租户之间被替换。
type AAD struct {
	// TenantID 为数据所属租户，同时决定使用哪个租户的 DEK。
	TenantID string
	// Table 为表名，如 devices。
	Table string
	// Column 为列名（不含 _cipher 后缀），如 secret。
	Column string
	// RowID 为行 ID（UUIDv7 字符串）。
	RowID string
}

func (a AAD) validate() error {
	if a.TenantID == "" || a.Table == "" || a.Column == "" || a.RowID == "" {
		return ErrInvalidAAD
	}
	return nil
}

// encode 以长度前缀编码 AAD，保证不同字段组合不会编码成相同字节。
func (a AAD) encode() []byte {
	return lengthPrefixed(fieldAADLabel, a.TenantID, a.Table, a.Column, a.RowID)
}

// dekContext 是 wrapped DEK 绑定的上下文：租户 + DEK 版本，防止 wrapped DEK 被挪用到其他租户或版本。
func dekContext(tenantID string, version uint32) []byte {
	return lengthPrefixed(dekAADLabel, tenantID, strconv.FormatUint(uint64(version), 10))
}

func lengthPrefixed(parts ...string) []byte {
	n := 0
	for _, p := range parts {
		n += 4 + len(p)
	}
	out := make([]byte, 0, n)
	for _, p := range parts {
		out = binary.BigEndian.AppendUint32(out, uint32(len(p))) //nolint:gosec // 字段长度远小于 4 GiB
		out = append(out, p...)
	}
	return out
}

// EnvelopeConfig 是信封加密配置。
type EnvelopeConfig struct {
	// CacheSize 为解密后 DEK 的内存缓存条目上限，默认 1024。
	CacheSize int `koanf:"cache_size"`
	// CacheTTL 为 DEK 在内存中的缓存时长，默认 5m；也决定其他实例轮换 DEK 后本实例改用新版本的最长延迟。
	CacheTTL time.Duration `koanf:"cache_ttl"`
	// LoadTimeout 为一次加载（读取、创建、Unwrap）租户 DEK 的超时，默认 10s。
	// 加载与调用方的 ctx 解耦（并发调用合并为一次），因此需要独立的超时上界。
	LoadTimeout time.Duration `koanf:"load_timeout"`
}

// DefaultEnvelopeConfig 返回默认配置。
func DefaultEnvelopeConfig() EnvelopeConfig {
	return EnvelopeConfig{CacheSize: 1024, CacheTTL: 5 * time.Minute, LoadTimeout: 10 * time.Second}
}

// Envelope 实现按租户隔离 DEK 的信封加密：
//
//   - 首次为租户加密时由 KMS 生成 DEK，wrapped 形式写入 DEKStore（并发创建时以先写入者为准）；
//   - 字段使用租户当前 DEK 做 AES-256-GCM 加密，密文头带 DEK 版本号；
//   - KEK 轮换后用 RewrapDEKs 批量升级 wrapped DEK；DEK 轮换后用 NeedsReencrypt / Reencrypt 迁移旧数据。
//
// 并发加载同一 DEK 时合并为一次，加载使用 context.WithoutCancel 加 LoadTimeout，
// 单个调用方取消只会让它自己提前返回，不影响合并进来的其他调用。Envelope 可并发使用。
type Envelope struct {
	kms         KMS
	store       DEKStore
	clk         clock.Clock
	cache       *aeadCache
	sf          singleflight.Group
	loadTimeout time.Duration

	// afterCacheMiss 仅供测试：调用方查缓存未命中、进入 singleflight 之前调用。
	afterCacheMiss func()
}

// NewEnvelope 创建信封加密器。
func NewEnvelope(kms KMS, store DEKStore, clk clock.Clock, cfg EnvelopeConfig) (*Envelope, error) {
	if kms == nil || store == nil || clk == nil {
		return nil, errors.New("crypto: Envelope 的 kms、store、clock 不能为空")
	}
	if cfg.CacheSize <= 0 || cfg.CacheTTL <= 0 || cfg.LoadTimeout <= 0 {
		return nil, errors.New("crypto: Envelope 的缓存大小、缓存时长与加载超时必须为正数")
	}
	return &Envelope{
		kms: kms, store: store, clk: clk, cache: newAEADCache(clk, cfg.CacheSize, cfg.CacheTTL),
		loadTimeout: cfg.LoadTimeout,
	}, nil
}

// Encrypt 用租户当前 DEK 加密 plaintext，返回密文与 DEK 版本号（保存为 key_version 列）。
func (e *Envelope) Encrypt(ctx context.Context, aad AAD, plaintext []byte) ([]byte, uint32, error) {
	if err := aad.validate(); err != nil {
		return nil, 0, err
	}
	aead, ver, err := e.current(ctx, aad.TenantID, true)
	if err != nil {
		return nil, 0, err
	}
	return seal(aead, ver, plaintext, aad.encode()), ver, nil
}

// Decrypt 按密文头中的 DEK 版本解密并校验 AAD；AAD 不匹配或密文被篡改时返回 ErrDecrypt。
func (e *Envelope) Decrypt(ctx context.Context, aad AAD, ciphertext []byte) ([]byte, error) {
	if err := aad.validate(); err != nil {
		return nil, err
	}
	ver, err := CiphertextVersion(ciphertext)
	if err != nil {
		return nil, err
	}
	if ver == currentVersion {
		return nil, ErrCiphertextMalformed
	}
	aead, err := e.version(ctx, aad.TenantID, ver)
	if err != nil {
		return nil, err
	}
	return open(aead, ciphertext, aad.encode())
}

// NeedsReencrypt 判断密文是否使用了租户当前 DEK 以外的版本（DEK 轮换后需要重加密）。
// 只读操作：租户还没有 DEK 时不会创建，而是返回包装了 ErrDEKNotFound 的错误（此时密文本身也无法解密）。
func (e *Envelope) NeedsReencrypt(ctx context.Context, tenantID string, ciphertext []byte) (bool, error) {
	if tenantID == "" {
		return false, ErrInvalidAAD
	}
	ver, err := CiphertextVersion(ciphertext)
	if err != nil {
		return false, err
	}
	if ver == currentVersion {
		return false, ErrCiphertextMalformed
	}
	_, cur, err := e.current(ctx, tenantID, false)
	if err != nil {
		return false, err
	}
	return ver != cur, nil
}

// Reencrypt 解密后用租户当前 DEK 重新加密，返回新密文与新版本号；供 iotctl 的重加密任务逐行迁移。
func (e *Envelope) Reencrypt(ctx context.Context, aad AAD, ciphertext []byte) ([]byte, uint32, error) {
	pt, err := e.Decrypt(ctx, aad, ciphertext)
	if err != nil {
		return nil, 0, err
	}
	defer clear(pt)
	return e.Encrypt(ctx, aad, pt)
}

// RotateDEK 为租户生成新版本的 DEK 并立即作为当前版本，返回新版本号。
// 并发轮换时只有一个新版本会被创建，其余调用返回该版本。旧版本保留用于解密，直到数据全部重加密。
func (e *Envelope) RotateDEK(ctx context.Context, tenantID string) (uint32, error) {
	if tenantID == "" {
		return 0, ErrInvalidAAD
	}
	next := uint32(1)
	cur, err := e.store.Current(ctx, tenantID)
	switch {
	case err == nil:
		next = cur.Version + 1
	case !errors.Is(err, ErrDEKNotFound):
		return 0, fmt.Errorf("crypto: 读取租户当前 DEK: %w", err)
	}
	aead, ver, err := e.create(ctx, tenantID, next)
	if err != nil {
		return 0, err
	}
	e.cache.put(dekKey{tenantID, ver}, aead, ver)
	e.cache.putIfNotOlder(dekKey{tenantID, currentVersion}, aead, ver)
	return ver, nil
}

// RewrapDEKs 把 KEK 版本落后于 KMS 当前版本的全部 wrapped DEK 用 KMS Rewrap 升级，每批最多 batchSize 条，
// 返回升级的数量。KEK 轮换后由 iotctl 或维护任务调用；可重复执行，中断后重跑会从剩余记录继续。
func (e *Envelope) RewrapDEKs(ctx context.Context, batchSize int) (int, error) {
	if batchSize <= 0 {
		return 0, errors.New("crypto: batchSize 必须为正数")
	}
	cur, err := e.kms.CurrentVersion(ctx)
	if err != nil {
		return 0, fmt.Errorf("crypto: 读取 KEK 当前版本: %w", err)
	}
	total := 0
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		stale, err := e.store.ListStale(ctx, cur, batchSize)
		if err != nil {
			return total, fmt.Errorf("crypto: 列出待 Rewrap 的 DEK: %w", err)
		}
		if len(stale) == 0 {
			return total, nil
		}
		for _, d := range stale {
			if err := e.rewrapOne(ctx, d, cur); err != nil {
				return total, err
			}
			total++
		}
	}
}

func (e *Envelope) rewrapOne(ctx context.Context, d *WrappedDEK, cur uint32) error {
	wrapped, err := e.kms.Rewrap(ctx, d.Wrapped, dekContext(d.TenantID, d.Version))
	if err != nil {
		return fmt.Errorf("crypto: Rewrap 租户 %s 的 DEK v%d: %w", d.TenantID, d.Version, err)
	}
	kv, err := e.kms.WrappedVersion(wrapped)
	if err != nil {
		return fmt.Errorf("crypto: 解析 Rewrap 结果的 KEK 版本: %w", err)
	}
	if kv < cur {
		// 防止 KMS 未升级版本时无限循环
		return fmt.Errorf("crypto: Rewrap 后 KEK 版本 %d 仍低于当前版本 %d", kv, cur)
	}
	if err := e.store.UpdateWrapped(ctx, d.TenantID, d.Version, wrapped, kv); err != nil {
		return fmt.Errorf("crypto: 保存 Rewrap 后的 DEK: %w", err)
	}
	return nil
}

type aeadResult struct {
	aead    cipher.AEAD
	version uint32
}

// current 返回租户当前 DEK；不存在时 create 为 true 则创建版本 1，否则返回包装了 ErrDEKNotFound 的错误。
func (e *Envelope) current(ctx context.Context, tenantID string, create bool) (cipher.AEAD, uint32, error) {
	key := dekKey{tenantID, currentVersion}
	if aead, ver, ok := e.cache.get(key); ok {
		return aead, ver, nil
	}
	if e.afterCacheMiss != nil {
		e.afterCacheMiss()
	}
	kind := "cur"
	if !create {
		kind = "cur-ro"
	}
	// 缓存在合并的加载函数内复查与写入：所有等待的调用方都已取消时，加载结果同样进入缓存；
	// 调用方查缓存未命中、而上一次加载恰好在它进入 singleflight 之前完成时，复查命中，不重复加载。
	v, err := e.load(ctx, sfKey(kind, tenantID, currentVersion), func(ctx context.Context) (any, error) {
		if aead, ver, ok := e.cache.get(key); ok {
			return aeadResult{aead, ver}, nil
		}
		aead, ver, err := e.loadCurrent(ctx, tenantID, create)
		if err != nil {
			return aeadResult{}, err
		}
		e.cache.put(dekKey{tenantID, ver}, aead, ver)
		// 只在版本不低于已缓存版本时覆盖：避免与 RotateDEK 交错时把当前版本写回旧版本
		aead, ver = e.cache.putIfNotOlder(key, aead, ver)
		return aeadResult{aead, ver}, nil
	})
	if err != nil {
		return nil, 0, err
	}
	r, _ := v.(aeadResult)
	return r.aead, r.version, nil
}

// loadCurrent 从存储读取（必要时创建）租户当前 DEK 并解包。
func (e *Envelope) loadCurrent(ctx context.Context, tenantID string, create bool) (cipher.AEAD, uint32, error) {
	d, err := e.store.Current(ctx, tenantID)
	if errors.Is(err, ErrDEKNotFound) && create {
		return e.create(ctx, tenantID, 1)
	}
	if err != nil {
		return nil, 0, fmt.Errorf("crypto: 读取租户当前 DEK: %w", err)
	}
	aead, err := e.unwrap(ctx, d)
	return aead, d.Version, err
}

// version 返回租户指定版本的 DEK。
func (e *Envelope) version(ctx context.Context, tenantID string, ver uint32) (cipher.AEAD, error) {
	key := dekKey{tenantID, ver}
	if aead, _, ok := e.cache.get(key); ok {
		return aead, nil
	}
	if e.afterCacheMiss != nil {
		e.afterCacheMiss()
	}
	v, err := e.load(ctx, sfKey("ver", tenantID, ver), func(ctx context.Context) (any, error) {
		if aead, _, ok := e.cache.get(key); ok {
			return aead, nil
		}
		d, err := e.store.Get(ctx, tenantID, ver)
		if err != nil {
			return nil, fmt.Errorf("crypto: 读取租户 DEK v%d: %w", ver, err)
		}
		aead, err := e.unwrap(ctx, d)
		if err != nil {
			return nil, err
		}
		e.cache.put(key, aead, ver) // 在加载函数内复查与写缓存，原因见 current
		return aead, nil
	})
	if err != nil {
		return nil, err
	}
	aead, _ := v.(cipher.AEAD)
	return aead, nil
}

// load 合并同一 key 的并发加载。加载使用 context.WithoutCancel(ctx) 加 LoadTimeout，
// 不受首个调用方取消的影响；调用方的 ctx 先结束时返回其错误，加载在后台继续（至多 LoadTimeout）。
func (e *Envelope) load(ctx context.Context, key string, fn func(context.Context) (any, error)) (any, error) {
	ch := e.sf.DoChan(key, func() (any, error) {
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.loadTimeout)
		defer cancel()
		return fn(loadCtx)
	})
	select {
	case res := <-ch:
		return res.Val, res.Err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// create 生成并保存租户指定版本的 DEK；该版本已被其他实例创建时改用已有的。
func (e *Envelope) create(ctx context.Context, tenantID string, ver uint32) (cipher.AEAD, uint32, error) {
	pt, wrapped, err := e.kms.GenerateDataKey(ctx, dekContext(tenantID, ver))
	if err != nil {
		return nil, 0, fmt.Errorf("crypto: 生成租户 DEK: %w", err)
	}
	defer clear(pt)
	kv, err := e.kms.WrappedVersion(wrapped)
	if err != nil {
		return nil, 0, fmt.Errorf("crypto: 解析 wrapped DEK 的 KEK 版本: %w", err)
	}
	err = e.store.Create(ctx, &WrappedDEK{
		TenantID: tenantID, Version: ver, Wrapped: wrapped, KEKVersion: kv, CreatedAt: e.clk.Now().UTC(),
	})
	if errors.Is(err, ErrDEKExists) {
		d, gerr := e.store.Get(ctx, tenantID, ver)
		if gerr != nil {
			return nil, 0, fmt.Errorf("crypto: 读取并发创建的 DEK: %w", gerr)
		}
		aead, uerr := e.unwrap(ctx, d)
		return aead, ver, uerr
	}
	if err != nil {
		return nil, 0, fmt.Errorf("crypto: 保存租户 DEK: %w", err)
	}
	aead, err := newAEAD(pt)
	if err != nil {
		return nil, 0, fmt.Errorf("crypto: KMS 返回的 DEK 非法: %w", err)
	}
	return aead, ver, nil
}

func (e *Envelope) unwrap(ctx context.Context, d *WrappedDEK) (cipher.AEAD, error) {
	pt, err := e.kms.Unwrap(ctx, d.Wrapped, dekContext(d.TenantID, d.Version))
	if err != nil {
		return nil, fmt.Errorf("crypto: 解密租户 DEK v%d: %w", d.Version, err)
	}
	defer clear(pt)
	aead, err := newAEAD(pt)
	if err != nil {
		return nil, fmt.Errorf("crypto: 租户 DEK v%d 非法: %w", d.Version, err)
	}
	return aead, nil
}

func sfKey(kind, tenantID string, ver uint32) string {
	return string(lengthPrefixed(kind, tenantID, strconv.FormatUint(uint64(ver), 10)))
}
