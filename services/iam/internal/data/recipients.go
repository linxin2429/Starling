package data

import (
	"context"
	"encoding/json/v2"
	"fmt"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// recipientMatchesSQL 每个选择器最多取 501 个有资格的用户，按 ID 合并后再取 501。
// 任一选择器超限，合并后的不同用户仍至少 501 人；未超限时保留所有命中下标。
// 传入的是受验证的 UUID、固定种类和布尔数组。按部门路径的闭开区间匹配，物化区间边界使索引在 RLS 下生效。
const recipientMatchesSQL = `
WITH selectors AS MATERIALIZED (
 SELECT id, kind, descendants, (ord - 1)::integer AS idx
 FROM unnest(?::uuid[], ?::text[], ?::boolean[]) WITH ORDINALITY AS s(id,kind,descendants,ord)
), bounds AS MATERIALIZED (
 SELECT s.idx, root.path AS lo, left(root.path, -1) || '0' AS hi
 FROM selectors s JOIN department root ON root.tenant_id = ? AND root.id = s.id
 WHERE s.kind = 'department' AND s.descendants
)
SELECT u.id, u.revision, jsonb_agg(s.idx ORDER BY s.idx) AS indexes
FROM selectors s
CROSS JOIN LATERAL (
 SELECT p.id, p.revision FROM iam_user p
  WHERE s.kind = 'user' AND p.tenant_id = ? AND p.id = s.id
    AND p.state = 'active' AND p.deleted_at IS NULL
 UNION ALL
 SELECT p.id, p.revision FROM role_binding rb
   JOIN role r ON r.tenant_id = rb.tenant_id AND r.id = rb.role_id
   JOIN iam_user p ON p.tenant_id = rb.tenant_id AND p.id = rb.subject_id
  WHERE s.kind = 'role' AND rb.tenant_id = ? AND rb.role_id = s.id AND rb.subject_type = 'user'
    AND p.state = 'active' AND p.deleted_at IS NULL
 UNION ALL
 SELECT p.id, p.revision FROM department d
   JOIN iam_user p ON p.tenant_id = d.tenant_id AND p.department_id = d.id
  WHERE s.kind = 'department' AND NOT s.descendants AND d.tenant_id = ? AND d.id = s.id
    AND p.state = 'active' AND p.deleted_at IS NULL
 UNION ALL
 SELECT p.id, p.revision FROM bounds b
   JOIN department d ON d.tenant_id = ? AND d.path >= b.lo AND d.path < b.hi
   JOIN iam_user p ON p.tenant_id = d.tenant_id AND p.department_id = d.id
  WHERE b.idx = s.idx AND p.state = 'active' AND p.deleted_at IS NULL
 ORDER BY id LIMIT ?
) u
GROUP BY u.id, u.revision
ORDER BY u.id LIMIT ?`

// MatchRecipients 返回经过租户、用户状态和成员关系过滤的有界名单，不读取任何联系方式。
func (r *GrantRepo) MatchRecipients(ctx context.Context, tid uuid.UUID, selectors []biz.RecipientSelector) (
	[]biz.RecipientMatch, error,
) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	ids := make([]uuid.UUID, len(selectors))
	kinds := make([]string, len(selectors))
	descendants := make([]bool, len(selectors))
	for i, s := range selectors {
		ids[i], kinds[i], descendants[i] = s.ID, string(s.Kind), s.IncludeDescendants
	}
	var rows []struct {
		ID       uuid.UUID `gorm:"column:id"`
		Revision int64     `gorm:"column:revision"`
		Indexes  []byte    `gorm:"column:indexes"`
	}
	err = tx.Raw(recipientMatchesSQL, db.Array(ids), db.Array(kinds), db.Array(descendants),
		tid, tid, tid, tid, tid, biz.MaxRecipients+1, biz.MaxRecipients+1).Scan(&rows).Error
	if err != nil {
		return nil, wrap("匹配通知收件人", err)
	}
	out := make([]biz.RecipientMatch, len(rows))
	for i := range rows {
		out[i] = biz.RecipientMatch{UserID: rows[i].ID, Revision: rows[i].Revision}
		if err := json.Unmarshal(rows[i].Indexes, &out[i].Indexes); err != nil {
			return nil, fmt.Errorf("解析收件人选择器下标: %w", err)
		}
	}
	return out, nil
}

// RecipientContacts 仅在名单已通过数量校验并与重试范围求交后，读取单个指定字段的密文。
func (r *GrantRepo) RecipientContacts(ctx context.Context, tid uuid.UUID, ids []uuid.UUID, fields biz.RecipientFields) (
	map[uuid.UUID]biz.SealedPII, error,
) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var column string
	switch fields {
	case biz.RecipientEmail:
		column = "email_cipher"
	case biz.RecipientPhone:
		column = "phone_cipher"
	default:
		return nil, biz.InvalidField("requested_fields", "不支持的收件人字段")
	}
	var rows []userModel
	err = tx.Select("id", column).Where("tenant_id = ? AND id = ANY(?) AND state = 'active' AND deleted_at IS NULL",
		tid, db.Array(ids)).Find(&rows).Error
	if err != nil {
		return nil, wrap("读取收件人密文", err)
	}
	out := make(map[uuid.UUID]biz.SealedPII, len(rows))
	for i := range rows {
		row := &rows[i]
		out[row.ID] = biz.SealedPII{EmailCipher: row.EmailCipher, PhoneCipher: row.PhoneCipher}
	}
	return out, nil
}
