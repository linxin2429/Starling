package crypto

import (
	"context"
	"errors"
)

// ErrDEKNotCached 表示当前租户的数据密钥未就绪或已过缓存期限。事务内遇到此错误应回滚并在事务外重新准备。
var ErrDEKNotCached = errors.New("crypto: 租户当前 DEK 尚未缓存或已经过期")

// Prepare 在进入业务事务前准备当前租户的信封加密能力。首次使用时按 Encrypt 的规则创建租户 DEK。
// 此操作不固定密钥版本，不延长现有缓存条目的期限。
func (e *Envelope) Prepare(ctx context.Context, tenantID string) error {
	if tenantID == "" {
		return ErrInvalidAAD
	}
	_, _, err := e.current(ctx, tenantID, true)
	return err
}

// EncryptCached 仅用缓存中仍然有效的当前租户 DEK 加密，不访问 KMS 或 DEKStore。
// 适用于已持有事务锁的短操作。缓存因淘汰、到期而未命中时返回 ErrDEKNotCached，禁止在事务中回退到 Encrypt。
func (e *Envelope) EncryptCached(aad AAD, plaintext []byte) ([]byte, uint32, error) {
	if err := aad.validate(); err != nil {
		return nil, 0, err
	}
	aead, ver, ok := e.cache.get(dekKey{aad.TenantID, currentVersion})
	if !ok {
		return nil, 0, ErrDEKNotCached
	}
	return seal(aead, ver, plaintext, aad.encode()), ver, nil
}

// PrepareVersion 在事务外加载指定租户和版本的 DEK，只读且不创建新版本。
func (e *Envelope) PrepareVersion(ctx context.Context, tenantID string, version uint32) error {
	if tenantID == "" {
		return ErrInvalidAAD
	}
	if version == currentVersion {
		return ErrCiphertextMalformed
	}
	_, err := e.version(ctx, tenantID, version)
	return err
}

// DecryptCached 仅在密文对应的 DEK 仍在缓存有效期内时解密并校验 AAD。
// 缓存未命中时必须退出事务再调用 PrepareVersion，禁止持锁访问密钥存储。
func (e *Envelope) DecryptCached(aad AAD, ciphertext []byte) ([]byte, error) {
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
	aead, _, ok := e.cache.get(dekKey{aad.TenantID, ver})
	if !ok {
		return nil, ErrDEKNotCached
	}
	return open(aead, ciphertext, aad.encode())
}
