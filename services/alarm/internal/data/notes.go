package data

import (
	"context"
	"fmt"

	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// Notes 对运维备注使用独立的租户信封密钥。
type Notes struct{ Envelope *crypto.Envelope }

func noteAAD(tenant, id string) crypto.AAD {
	return crypto.AAD{TenantID: tenant, Table: "alarm_record", Column: "note", RowID: id}
}

// Seal 仅将备注绑定到本租户的不可变流水，不允许跨记录迁移。
func (n Notes) Seal(ctx context.Context, tenant, id, body string) ([]byte, int, error) {
	cipher, version, err := n.Envelope.Encrypt(ctx, noteAAD(tenant, id), []byte(body))
	if err != nil {
		return nil, 0, fmt.Errorf("alarm: 保护操作说明: %w", err)
	}
	return cipher, int(version), nil
}

// Open 首先核对单独存储的密钥版本，再认证并解密。
func (n Notes) Open(ctx context.Context, tenant, id string, cipher []byte, version int) (string, error) {
	v, err := crypto.CiphertextVersion(cipher)
	if err != nil || int(v) != version {
		return "", biz.ErrHistory
	}
	body, err := n.Envelope.Decrypt(ctx, noteAAD(tenant, id), cipher)
	if err != nil {
		return "", fmt.Errorf("alarm: 验证操作说明: %w", err)
	}
	return string(body), nil
}
