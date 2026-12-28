package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

func scriptAAD(tenant, id string) crypto.AAD {
	return crypto.AAD{TenantID: tenant, Table: "rule_script", Column: "source", RowID: id}
}

// Protect 在事务前分配脚本行身份和密文，所有版本只能引用相同规则、节点及摘要的原文。
func (s *Store) Protect(ctx context.Context, tenant, _ string, scripts []catalog.Script) ([]catalog.Protected, error) {
	out := make([]catalog.Protected, len(scripts))
	for i, p := range scripts {
		id := idgen.NewString()
		ciphertext, version, err := s.Envelope.Encrypt(ctx, scriptAAD(tenant, id), []byte(p.Source))
		if err != nil {
			return nil, err
		}
		out[i] = catalog.Protected{
			ID:      id,
			NodeID:  p.NodeID,
			Digest:  p.Digest,
			Cipher:  ciphertext,
			Version: int64(version),
		}
	}
	return out, nil
}

// SaveScripts 不覆盖之前保存的密文，发布和恢复按不可变引用定位。
func (s *Store) SaveScripts(ctx context.Context, r catalog.Rule, scripts []catalog.Protected) error {
	owner := "user:" + r.Updater
	for _, item := range scripts {
		q := s.DB.Conn(ctx).Exec(`INSERT INTO rule_script
    (id,tenant_id,rule_id,node_id,source_sha256,source_cipher,key_version,created_at,updated_at,created_by,updated_by)
    VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,rule_id,node_id,source_sha256) DO NOTHING`,
			item.ID, r.TenantID, r.ID, item.NodeID, item.Digest, item.Cipher,
			item.Version, r.UpdatedAt, r.UpdatedAt, owner, owner)
		if err := db.MapError(q.Error); err != nil {
			return err
		}
	}
	return nil
}

// Script 解密后重新校验摘要，无法证明属于该节点时不返回明文。
func (s *Store) Script(ctx context.Context, tenant, rule, node, digest string) (string, error) {
	var row struct {
		ID           string
		SourceCipher []byte
	}
	err := s.InTx(ctx, tenant, func(ctx context.Context) error {
		return found(s.DB.Conn(ctx).Raw(`SELECT id,source_cipher FROM rule_script WHERE tenant_id=?
   AND rule_id=? AND node_id=? AND source_sha256=?`, tenant, rule, node, digest).Scan(&row))
	})
	if err != nil {
		return "", err
	}
	source, err := s.Envelope.Decrypt(ctx, scriptAAD(tenant, row.ID), row.SourceCipher)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(source)
	if hex.EncodeToString(sum[:]) != digest {
		return "", catalog.ErrIncomplete
	}
	return string(source), nil
}
