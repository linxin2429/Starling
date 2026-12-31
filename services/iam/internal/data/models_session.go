package data

import (
	"fmt"
	"net/netip"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// sessionModel 对应 session（T4；表结构见迁移 20261111010400_create_session.sql）。经 database/sql 读取时 text[] 与 inet
// 以文本格式返回：auth_methods 用 textArray 解码，client_ip 读为字符串（写入时同样传字符串，由 PostgreSQL 转换）。
type sessionModel struct {
	ID                 uuid.UUID  `gorm:"column:id;primaryKey"`
	TenantID           uuid.UUID  `gorm:"column:tenant_id"`
	UserID             uuid.UUID  `gorm:"column:user_id"`
	IdentityProviderID *uuid.UUID `gorm:"column:identity_provider_id"`
	State              string     `gorm:"column:state"`
	AuthMethods        textArray  `gorm:"column:auth_methods"`
	ClientIP           *string    `gorm:"column:client_ip"`
	UserAgent          string     `gorm:"column:user_agent"`
	RefreshSalt        []byte     `gorm:"column:refresh_salt"`
	RefreshGeneration  int64      `gorm:"column:refresh_generation"`
	RefreshedAt        time.Time  `gorm:"column:refreshed_at"`
	IdleExpireAt       time.Time  `gorm:"column:idle_expire_at"`
	AbsoluteExpireAt   time.Time  `gorm:"column:absolute_expire_at"`
	RevokedAt          *time.Time `gorm:"column:revoked_at"`
	RevokeReason       *string    `gorm:"column:revoke_reason"`
	Revision           int64      `gorm:"column:revision"`
	CreatedAt          time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt          time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy          string     `gorm:"column:created_by"`
	UpdatedBy          string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (sessionModel) TableName() string { return "session" }

// sessionColumns 是 session 的全部列（读取与写入共用，禁止 SELECT *）。
var sessionColumns = []string{
	"id", "tenant_id", "user_id", "state", "auth_methods", "client_ip", "user_agent", "refresh_salt",
	"refresh_generation", "refreshed_at", "idle_expire_at", "absolute_expire_at", "revoked_at", "revoke_reason",
	"revision", "created_at", "updated_at", "created_by", "updated_by", "identity_provider_id",
}

// sessionToRow 把领域会话转换为模型（时间统一为 UTC）。
func sessionToRow(s *biz.Session) sessionModel {
	row := sessionModel{
		ID: s.ID, TenantID: s.TenantID, UserID: s.UserID, State: string(s.State), AuthMethods: textArray(s.AuthMethods),
		ClientIP: sessionIPColumn(s.ClientIP), UserAgent: s.UserAgent, RefreshSalt: s.RefreshSalt,
		RefreshGeneration: s.RefreshGeneration, RefreshedAt: s.RefreshedAt.UTC(), IdleExpireAt: s.IdleExpireAt.UTC(),
		AbsoluteExpireAt: s.AbsoluteExpireAt.UTC(), Revision: s.Revision, CreatedAt: s.CreatedAt.UTC(),
		UpdatedAt: s.UpdatedAt.UTC(), CreatedBy: s.CreatedBy, UpdatedBy: s.UpdatedBy,
	}
	if s.RevokedAt != nil {
		at := s.RevokedAt.UTC()
		row.RevokedAt = &at
	}
	if s.RevokeReason != "" {
		reason := s.RevokeReason
		row.RevokeReason = &reason
	}
	return row
}

// sessionFromRow 把模型转换为领域会话；client_ip 不是合法地址时报错（不返回半成品）。
func sessionFromRow(row *sessionModel) (*biz.Session, error) {
	s := &biz.Session{
		ID: row.ID, TenantID: row.TenantID, UserID: row.UserID, State: biz.SessionState(row.State),
		AuthMethods: []string(row.AuthMethods), UserAgent: row.UserAgent, RefreshSalt: row.RefreshSalt,
		RefreshGeneration: row.RefreshGeneration, RefreshedAt: row.RefreshedAt, IdleExpireAt: row.IdleExpireAt,
		AbsoluteExpireAt: row.AbsoluteExpireAt, RevokedAt: row.RevokedAt, RevokeReason: deref(row.RevokeReason),
		Revision: row.Revision, CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt, CreatedBy: row.CreatedBy,
		UpdatedBy: row.UpdatedBy,
	}
	if row.ClientIP != nil {
		ip, err := netip.ParseAddr(*row.ClientIP)
		if err != nil {
			return nil, fmt.Errorf("会话 %s 的客户端 IP 非法: %w", row.ID, err)
		}
		s.ClientIP = ip
	}
	return s, nil
}

func sessionsFromRows(rows []sessionModel) ([]*biz.Session, error) {
	out := make([]*biz.Session, 0, len(rows))
	for i := range rows {
		s, err := sessionFromRow(&rows[i])
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

// sessionIPColumn 把 IP 转换为 inet 列的文本值（无效地址写 NULL）。
func sessionIPColumn(ip netip.Addr) *string {
	if !ip.IsValid() {
		return nil
	}
	v := ip.String()
	return &v
}
