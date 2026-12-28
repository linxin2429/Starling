package data

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// GrantRepo 读取强复核的主体投影、角色、组织与密钥归属，所有查询加入同一个只读事务。
type GrantRepo struct{ d *Data }

// NewGrantRepo 创建授权复核仓储。
func NewGrantRepo(d *Data) *GrantRepo { return &GrantRepo{d: d} }

type grantRow struct {
	ID             uuid.UUID `gorm:"column:id"`
	PrincipalEpoch int64     `gorm:"column:principal_epoch"`
	UserVersion    int64     `gorm:"column:authz_version"`
	DepartmentID   uuid.UUID `gorm:"column:department_id"`
	Revision       int64     `gorm:"column:revision"`
	Scopes         textArray `gorm:"column:scopes"`
}

// ReadGrants 实现 biz.GrantReader。查询次数按主体种类固定，不按检查项或角色逐个回源。
func (r *GrantRepo) ReadGrants(ctx context.Context, tid uuid.UUID, ids biz.GrantIDs) (*biz.GrantMaterial, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	out := &biz.GrantMaterial{
		Identities: make(map[biz.GrantSubject]*biz.GrantIdentity), Keys: map[uuid.UUID]biz.GrantKey{},
		Departments: make(map[uuid.UUID]*biz.Department),
	}
	if len(ids.Users) > 0 {
		var rows []grantRow
		err = tx.Table("iam_user").Select("id, principal_epoch, department_id, authz_version").
			Where("tenant_id = ? AND id = ANY(?) AND state = 'active' AND deleted_at IS NULL",
				tid, db.Array(ids.Users)).
			Find(&rows).Error
		if err != nil {
			return nil, wrap("读取授权用户", err)
		}
		indexSubjects(out, biz.SubjectUser, rows)
	}
	if ids.SelfOnly {
		return out, nil
	}
	if len(ids.Apps) > 0 {
		if err := readGrantApps(tx, tid, ids, out); err != nil {
			return nil, err
		}
	}
	if len(out.Identities) == 0 {
		return out, nil
	}
	if err := r.fillGrants(ctx, tid, ids, out); err != nil {
		return nil, err
	}
	return out, nil
}

func indexSubjects(out *biz.GrantMaterial, kind biz.SubjectType, rows []grantRow) {
	for i := range rows {
		row := &rows[i]
		out.Identities[biz.GrantSubject{Type: kind, ID: row.ID}] = &biz.GrantIdentity{
			PrincipalEpoch: row.PrincipalEpoch, UserVersion: row.UserVersion, DepartmentID: row.DepartmentID,
			AppRevision: row.Revision, Scopes: row.Scopes,
		}
	}
}

func readGrantApps(tx *gorm.DB, tid uuid.UUID, ids biz.GrantIDs, out *biz.GrantMaterial) error {
	var rows []grantRow
	err := tx.Table("app AS a").
		Select("a.id, a.principal_epoch, a.revision, a.scopes, u.department_id, u.authz_version").
		Joins("JOIN iam_user AS u ON u.tenant_id = a.tenant_id AND u.id = a.owner_user_id").
		Where("a.tenant_id = ? AND a.id = ANY(?) AND a.state = 'active'", tid, db.Array(ids.Apps)).
		Where("u.state = 'active' AND u.deleted_at IS NULL").Find(&rows).Error
	if err != nil {
		return wrap("读取授权应用和负责人", err)
	}
	indexSubjects(out, biz.SubjectApp, rows)
	var keys []accessKeyModel
	err = tx.Select("id", "app_id", "expire_at").
		Where("tenant_id = ? AND app_id = ANY(?) AND id = ANY(?)", tid, db.Array(ids.Apps), db.Array(ids.Keys)).
		Find(&keys).Error
	if err != nil {
		return wrap("读取授权密钥归属", err)
	}
	for i := range keys {
		k := &keys[i]
		out.Keys[k.ID] = biz.GrantKey{AppID: k.AppID, ExpireAt: k.ExpireAt}
	}
	return nil
}

func (r *GrantRepo) fillGrants(ctx context.Context, tid uuid.UUID, ids biz.GrantIDs, out *biz.GrantMaterial) error {
	roles := NewRoleRepo(r.d)
	users, err := roles.SubjectRoleIDs(ctx, tid, biz.SubjectUser, ids.Users)
	if err != nil {
		return err
	}
	apps, err := roles.SubjectRoleIDs(ctx, tid, biz.SubjectApp, ids.Apps)
	if err != nil {
		return err
	}
	bindings := map[biz.SubjectType]map[uuid.UUID][]uuid.UUID{biz.SubjectUser: users, biz.SubjectApp: apps}
	roleIDs := map[uuid.UUID]struct{}{}
	deptIDs := map[uuid.UUID]struct{}{}
	for key, s := range out.Identities {
		if s.DepartmentID != uuid.Nil {
			deptIDs[s.DepartmentID] = struct{}{}
		}
		for _, id := range bindings[key.Type][key.ID] {
			roleIDs[id] = struct{}{}
		}
	}
	all, err := roles.GetRoles(ctx, tid, slices.Collect(maps.Keys(roleIDs)), biz.LockNone)
	if err != nil {
		return err
	}
	indexed := make(map[uuid.UUID]*biz.Role, len(all))
	for _, role := range all {
		indexed[role.ID] = role
		for _, id := range role.CustomDepartmentIDs {
			deptIDs[id] = struct{}{}
		}
	}
	for key, s := range out.Identities {
		for _, id := range bindings[key.Type][key.ID] {
			role := indexed[id]
			if role == nil {
				return fmt.Errorf("iam: 主体绑定的角色 %s 不存在", id)
			}
			s.Roles = append(s.Roles, role)
		}
	}
	deps, err := NewDepartmentRepo(r.d).GetDepartments(ctx, tid, slices.Collect(maps.Keys(deptIDs)), biz.LockNone)
	if err != nil {
		return err
	}
	for _, d := range deps {
		out.Departments[d.ID] = d
	}
	return nil
}
