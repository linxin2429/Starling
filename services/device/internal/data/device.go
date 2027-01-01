package data

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 设备仓储（设计第 6.1～6.4、8.2 节）。全部查询带显式的 tenant_id 条件并排除已删除的行（RLS 之外的第二道约束）；
// 读取设备时左连接连接状态（只用于取列，不参与过滤，第 5.5.2 节）。

// deviceSelectColumns 是读取设备的列（别名 d 为设备、dc 为连接状态）。
var exportColumns = "d." + strings.Join(deviceBaseColumns, ", d.") +
	", dc.state AS conn_state, dc.change_time AS conn_change_time, dc.reason AS conn_reason, " +
	"dc.protocol AS conn_protocol, dc.epoch AS conn_epoch"

var deviceSelectColumns = exportColumns + ", d.gateway_id, d.gateway_changed_at," +
	" gw.org_id AS gateway_org, gw.created_by AS gateway_creator"

// deviceFrom 是读取设备的 FROM 子句。
const exportFrom = " FROM device d LEFT JOIN device_connectivity dc" +
	" ON dc.tenant_id = d.tenant_id AND dc.device_id = d.id"

const deviceFrom = exportFrom + liveGatewayJoin

// 兼容滚动升级期间旧副本删除网关留下的归属。
const liveGatewayJoin = " LEFT JOIN device gw ON gw.tenant_id = d.tenant_id" +
	" AND gw.id = d.gateway_id AND gw.deleted_at IS NULL"

// deviceInsertOrder 是多行写入的列顺序：每行以 id（driver.Valuer）开头，避免 GORM 把紧跟左括号的 []byte 参数展开。
var deviceInsertOrder = []string{
	"id", "tenant_id", "product_id", "product_key", "name", "display_name", "enabled", "activate_time", "secret_cipher",
	"key_version", "credential_revision", "tags", "org_id", "longitude", "latitude", "altitude", "coordinate_system",
	"revision", "created_at", "updated_at", "created_by", "updated_by",
}

// deviceRow 是读取设备的一行：设备列与连接状态列（没有连接状态行时为 NULL）。
type deviceRow struct {
	// Device 为设备列（具名的嵌入字段：GORM 跳过未导出的匿名字段）。
	Device         deviceModel `gorm:"embedded"`
	ConnState      *string     `gorm:"column:conn_state"`
	ConnEpoch      *int64      `gorm:"column:conn_epoch"`
	ConnChangeTime *time.Time  `gorm:"column:conn_change_time"`
	ConnReason     *string     `gorm:"column:conn_reason"`
	ConnProtocol   *string     `gorm:"column:conn_protocol"`
	GatewayOrg     *uuid.UUID  `gorm:"column:gateway_org"`
	GatewayCreator *string     `gorm:"column:gateway_creator"`
}

// DeviceRepo 实现 biz.DeviceRepo（业务池）。
type DeviceRepo struct{ d *Data }

var _ biz.DeviceRepo = (*DeviceRepo)(nil)

// NewDeviceRepo 创建设备仓储；d 为业务池的数据层。
func NewDeviceRepo(d *Data) *DeviceRepo { return &DeviceRepo{d: d} }

func deviceNotFound(id uuid.UUID) error {
	return biz.ErrDeviceNotFound.WithMetadata("device", biz.DeviceResourceName(id))
}

// returning 返回 RETURNING 子句（列名来自列清单，禁止 RETURNING *）。
func returning(columns ...string) clause.Returning {
	cols := make([]clause.Column, len(columns))
	for i, c := range columns {
		cols[i] = clause.Column{Name: c}
	}
	return clause.Returning{Columns: cols}
}

// storedNow 返回截断到 PostgreSQL 时间精度（微秒）的当前时间：写入后直接由 Go 值返回的设备与之后读出的相同。
func storedNow(d *Data) time.Time { return d.now().Truncate(time.Microsecond) }

// GetDevice 实现 biz.DeviceRepo。
func (r *DeviceRepo) GetDevice(ctx context.Context, tenantID, id uuid.UUID, lock biz.LockMode,
) (*biz.Device, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	sql := "SELECT " + deviceSelectColumns + deviceFrom + " WHERE d.tenant_id = ? AND d.id = ? AND d.deleted_at IS NULL"
	switch lock {
	case biz.LockNone:
	case biz.LockUpdate:
		var locked []uuid.UUID
		err := tx.Raw("SELECT id FROM device WHERE tenant_id=? AND id=? AND deleted_at IS NULL FOR UPDATE",
			tenantID, id).Scan(&locked).Error
		if err != nil {
			return nil, wrap("锁定设备", err)
		}
		if len(locked) == 0 {
			return nil, deviceNotFound(id)
		}
	case biz.LockDelete:
		return r.lockForDeletion(ctx, tx, tenantID, id)
	default:
		return nil, fmt.Errorf("device: 未知的行锁模式 %d", lock)
	}
	var rows []deviceRow
	if err := tx.Raw(sql, tenantID, id).Scan(&rows).Error; err != nil {
		return nil, wrap("读取设备", err)
	}
	if len(rows) == 0 {
		return nil, deviceNotFound(id)
	}
	return deviceFromRow(&rows[0])
}

// InsertDevices 实现 biz.DeviceRepo。
func (r *DeviceRepo) InsertDevices(ctx context.Context, devices []*biz.Device, secrets []biz.SealedSecret,
) ([]*biz.Device, error) {
	if len(devices) != len(secrets) || len(devices) == 0 {
		return nil, fmt.Errorf("device: 写入 %d 台设备却给出 %d 个密钥", len(devices), len(secrets))
	}
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	now := storedNow(r.d)
	tuple := "(?" + strings.Repeat(", ?", len(deviceInsertOrder)-1) + ")"
	values := make([]string, 0, len(devices))
	args := make([]any, 0, len(devices)*len(deviceInsertOrder))
	rows := make([]deviceModel, len(devices))
	for i, dv := range devices {
		row, err := deviceToModel(dv)
		if err != nil {
			return nil, err
		}
		row.CreatedAt, row.UpdatedAt = now, now
		if row.KeyVersion, err = keyVersion(secrets[i].KeyVersion); err != nil {
			return nil, err
		}
		row.SecretCipher = secrets[i].Cipher
		rows[i] = row
		values = append(values, tuple)
		args = append(args, row.ID, row.TenantID, row.ProductID, row.ProductKey, row.Name, row.DisplayName, row.Enabled,
			row.ActivateTime, row.SecretCipher, row.KeyVersion, row.CredentialRevision, row.Tags, row.OrgID,
			row.Longitude, row.Latitude, row.Altitude, row.CoordinateSystem, row.Revision, row.CreatedAt,
			row.UpdatedAt, row.CreatedBy, row.UpdatedBy)
	}
	var inserted []uuid.UUID
	err = tx.Raw("INSERT INTO device ("+strings.Join(deviceInsertOrder, ", ")+") VALUES "+strings.Join(values, ", ")+
		" ON CONFLICT (tenant_id, product_id, name) WHERE deleted_at IS NULL DO NOTHING RETURNING id", args...).
		Scan(&inserted).Error
	if err != nil {
		return nil, wrap("创建设备", err)
	}
	ok := make(map[uuid.UUID]bool, len(inserted))
	for _, id := range inserted {
		ok[id] = true
	}
	out := make([]*biz.Device, 0, len(inserted))
	for i := range rows {
		if !ok[rows[i].ID] {
			continue
		}
		dv, err := deviceFromModel(&rows[i])
		if err != nil {
			return nil, err
		}
		out = append(out, dv)
	}
	return out, nil
}

// update 更新未删除设备的列并 revision + 1、记录 updated_at / updated_by，返回更新后的设备（不含连接状态）。
func (r *DeviceRepo) update(ctx context.Context, tenantID, id uuid.UUID, cols map[string]any, op string,
) (*biz.Device, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	cols["revision"] = gorm.Expr("revision + 1")
	cols["updated_at"] = r.d.now()
	cols["updated_by"] = biz.CreatedBy(ctx)
	var row deviceModel
	res := tx.Model(&row).Clauses(returning(deviceColumns...)).
		Where("tenant_id = ? AND id = ? AND deleted_at IS NULL", tenantID, id).Updates(cols)
	if res.Error != nil {
		return nil, wrap(op, res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, deviceNotFound(id)
	}
	return deviceFromModel(&row)
}

// UpdateSettings 实现 biz.DeviceRepo。
func (r *DeviceRepo) UpdateSettings(ctx context.Context, dv *biz.Device) (*biz.Device, error) {
	row, err := deviceToModel(dv)
	if err != nil {
		return nil, err
	}
	out, err := r.update(ctx, dv.TenantID, dv.ID, map[string]any{
		"display_name": row.DisplayName, "tags": row.Tags, "org_id": row.OrgID, "longitude": row.Longitude,
		"latitude": row.Latitude, "altitude": row.Altitude, "coordinate_system": row.CoordinateSystem,
	}, "更新设备")
	if err != nil {
		return nil, err
	}
	out.Connectivity = dv.Connectivity
	out.GatewayID, out.AttachTime, out.GatewayOwner = dv.GatewayID, dv.AttachTime, dv.GatewayOwner
	return out, nil
}

// SetEnabled 实现 biz.DeviceRepo。
func (r *DeviceRepo) SetEnabled(ctx context.Context, tenantID, id uuid.UUID, enabled bool) (*biz.Device, error) {
	return r.update(ctx, tenantID, id, map[string]any{"enabled": enabled}, "更新设备启用状态")
}

// UpdateSecret 实现 biz.DeviceRepo。
func (r *DeviceRepo) UpdateSecret(ctx context.Context, tenantID, id uuid.UUID, secret biz.SealedSecret,
) (*biz.Device, error) {
	ver, err := keyVersion(secret.KeyVersion)
	if err != nil {
		return nil, err
	}
	return r.update(ctx, tenantID, id, map[string]any{
		"secret_cipher": secret.Cipher, "key_version": ver,
		"credential_revision": gorm.Expr("credential_revision + 1"),
	}, "重置设备密钥")
}

// GetSecrets 实现 biz.DeviceRepo。
func (r *DeviceRepo) GetSecrets(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID,
) ([]biz.DeviceSecretRecord, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []deviceModel
	err = tx.Raw("SELECT "+strings.Join(deviceInsertColumns, ", ")+
		" FROM device WHERE tenant_id = ? AND id = ANY(?) AND deleted_at IS NULL", tenantID, db.Array(ids)).
		Scan(&rows).Error
	if err != nil {
		return nil, wrap("读取设备密钥", err)
	}
	out := make([]biz.DeviceSecretRecord, 0, len(rows))
	for i := range rows {
		dv, err := deviceFromModel(&rows[i])
		if err != nil {
			return nil, err
		}
		if rows[i].KeyVersion == nil || *rows[i].KeyVersion < 1 {
			return nil, fmt.Errorf("设备 %s 的密钥版本不合法", rows[i].ID)
		}
		out = append(out, biz.DeviceSecretRecord{Device: dv, Sealed: biz.SealedSecret{
			Cipher: rows[i].SecretCipher, KeyVersion: uint32(*rows[i].KeyVersion),
		}})
	}
	return out, nil
}

// SoftDeleteDevice 实现 biz.DeviceRepo（第 6.1 节的加锁顺序；调用方已对设备行 FOR UPDATE）。
func (r *DeviceRepo) SoftDeleteDevice(ctx context.Context, tenantID, id uuid.UUID) (*biz.Device, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var groups []uuid.UUID
	err = tx.Raw(`SELECT g.id FROM device_group g JOIN device_group_member m ON m.tenant_id = g.tenant_id AND
m.group_id = g.id WHERE m.tenant_id = ? AND m.device_id = ? AND g.deleted_at IS NULL ORDER BY g.id FOR UPDATE OF g`,
		tenantID, id).Scan(&groups).Error
	if err != nil {
		return nil, wrap("锁定设备所在的分组", err)
	}
	if len(groups) > 0 {
		err = tx.Exec(`WITH removed AS (
  DELETE FROM device_group_member WHERE tenant_id = ? AND device_id = ? RETURNING group_id
), counted AS (SELECT group_id, count(*) AS n FROM removed GROUP BY group_id)
UPDATE device_group g SET member_count = g.member_count - counted.n, member_count_v2 = g.member_count - counted.n
FROM counted
WHERE g.tenant_id = ? AND g.id = counted.group_id AND g.id = ANY(?)`,
			tenantID, id, tenantID, db.Array(groups)).Error
		if err != nil {
			return nil, wrap("删除设备的分组成员", err)
		}
	}
	now := storedNow(r.d)
	var detached int64
	err = tx.Raw(`WITH cleared AS (
DELETE FROM device_connectivity WHERE tenant_id = ? AND device_id = ?
), detached AS (
UPDATE device SET gateway_id=NULL, gateway_changed_at=?, topology_request_at=GREATEST(topology_request_at,?),
revision=revision+1,updated_at=?,updated_by=? WHERE tenant_id=? AND gateway_id=? AND deleted_at IS NULL RETURNING id)
SELECT count(*) FROM detached`, tenantID, id, now, now, now, biz.CreatedBy(ctx), tenantID, id).Row().Scan(&detached)
	if err != nil {
		return nil, wrap("删除设备的连接状态并解除归属", err)
	}
	deleted, err := r.update(ctx, tenantID, id, map[string]any{
		"deleted_at": now, "secret_cipher": nil, "key_version": nil, "gateway_id": nil,
	}, "删除设备")
	if err != nil {
		return nil, err
	}
	deleted.DetachedCount = detached
	return deleted, nil
}

// keyVersion 把 DEK 版本转换为 integer 列的值。DEK 版本从 1 递增，超出 int32 说明加密器返回了异常版本：返回错误使写入
// 失败，不写入与实际所用版本不符的 key_version（轮换与重加密按该列判定）。
func keyVersion(v uint32) (*int32, error) {
	if v > math.MaxInt32 {
		return nil, fmt.Errorf("device: DEK 版本 %d 超出 key_version 列的范围", v)
	}
	n := int32(v)
	return &n, nil
}

// deviceToModel 把设备转换为模型（不含密文、时间与 deleted_at）。
func deviceToModel(dv *biz.Device) (deviceModel, error) {
	tags, err := encodeTags(dv.Tags)
	if err != nil {
		return deviceModel{}, err
	}
	row := deviceModel{
		ID: dv.ID, TenantID: dv.TenantID, ProductID: dv.ProductID, ProductKey: dv.ProductKey, Name: dv.Name,
		DisplayName: dv.DisplayName, Enabled: dv.Enabled, ActivateTime: utcPtr(dv.ActivateTime),
		CredentialRevision: dv.CredentialRevision, Tags: tags, OrgID: uuidPtr(dv.OrgID), Revision: dv.Revision,
		CreatedBy: dv.CreatedBy, UpdatedBy: dv.UpdatedBy,
	}
	if loc := dv.Location; loc != nil {
		cs := string(loc.CoordinateSystem)
		row.Longitude, row.Latitude, row.Altitude, row.CoordinateSystem = &loc.Longitude, &loc.Latitude,
			&loc.Altitude, &cs
	}
	return row, nil
}

// deviceFromModel 把模型转换为设备（不含连接状态）。
func deviceFromModel(row *deviceModel) (*biz.Device, error) {
	tags, err := decodeTags(row.Tags)
	if err != nil {
		return nil, fmt.Errorf("设备 %s 的标签: %w", row.ID, err)
	}
	dv := &biz.Device{
		ID: row.ID, TenantID: row.TenantID, ProductID: row.ProductID, ProductKey: row.ProductKey, Name: row.Name,
		DeviceSettings: biz.DeviceSettings{DisplayName: row.DisplayName, Tags: tags, OrgID: derefUUID(row.OrgID)},
		Enabled:        row.Enabled, ActivateTime: utcPtr(row.ActivateTime), CredentialRevision: row.CredentialRevision,
		Revision: row.Revision, CreatedAt: row.CreatedAt.UTC(), UpdatedAt: row.UpdatedAt.UTC(),
		CreatedBy: row.CreatedBy, UpdatedBy: row.UpdatedBy,
	}
	if row.Longitude != nil && row.Latitude != nil && row.CoordinateSystem != nil {
		loc := &biz.Location{
			Longitude: *row.Longitude, Latitude: *row.Latitude,
			CoordinateSystem: biz.CoordinateSystem(*row.CoordinateSystem),
		}
		if row.Altitude != nil {
			loc.Altitude = *row.Altitude
		}
		dv.Location = loc
	}
	return dv, nil
}

// deviceFromRow 把读取的一行转换为设备（含连接状态）。
func deviceFromRow(row *deviceRow) (*biz.Device, error) {
	dv, err := deviceFromModel(&row.Device)
	if err != nil {
		return nil, err
	}
	if row.ConnState != nil && row.ConnChangeTime != nil && row.ConnEpoch != nil {
		dv.Connectivity = &biz.Connectivity{
			State: biz.ConnState(*row.ConnState), ChangeTime: row.ConnChangeTime.UTC(), Reason: deref(row.ConnReason),
			Protocol: deref(row.ConnProtocol), Epoch: *row.ConnEpoch,
		}
	}
	if row.GatewayCreator != nil {
		dv.GatewayID = derefUUID(row.Device.GatewayID)
		dv.AttachTime = utcPtr(row.Device.GatewayChangedAt)
		dv.GatewayOwner = biz.Owner{
			TenantID: dv.TenantID, OrgID: derefUUID(row.GatewayOrg), CreatedBy: *row.GatewayCreator,
		}
	}
	return dv, nil
}

// encodeTags 把标签编码为 jsonb 文本（nil 为 {}）。
func encodeTags(tags map[string]string) (string, error) {
	if len(tags) == 0 {
		return "{}", nil
	}
	b, err := json.Marshal(tags)
	if err != nil {
		return "", fmt.Errorf("编码设备标签: %w", err)
	}
	return string(b), nil
}

// decodeTags 解码 jsonb 文本中的标签（空对象为 nil）。
func decodeTags(raw string) (map[string]string, error) {
	var tags map[string]string
	if err := json.Unmarshal([]byte(raw), &tags); err != nil {
		return nil, err
	}
	if len(tags) == 0 {
		return nil, nil
	}
	return tags, nil
}

func utcPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

func uuidPtr(id uuid.UUID) *uuid.UUID {
	if id == uuid.Nil {
		return nil
	}
	return &id
}

func derefUUID(id *uuid.UUID) uuid.UUID {
	if id == nil {
		return uuid.Nil
	}
	return *id
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
