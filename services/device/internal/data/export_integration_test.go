//go:build integration

package data

import (
	"context"
	"reflect"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/db"
)

// 本文件把未导出的模型与数据范围 SQL 暴露给外部测试包（data_test）的集成测试，只在 -tags integration 的测试中编译。

// ModelSample 是一张表的样例行：Row 为模型指针，Empty 返回同类型的空模型，Columns 为读回的列（模型的列清单）。
type ModelSample struct {
	Table   string
	Row     any
	Empty   func() any
	Columns []string
}

// ModelSamples 返回每个 GORM 模型的样例行：同一张表的样例合起来使每个可空列至少有一次非空值（jsonb 取 PostgreSQL 的
// 规范输出形式，时间截断到微秒，日期为 UTC 零点）。
func ModelSamples(tenant uuid.UUID, now time.Time) []ModelSample {
	now = now.UTC().Truncate(time.Microsecond)
	later := now.Add(time.Minute)
	day := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	id := func() uuid.UUID { return uuid.Must(uuid.NewV7()) }
	f64 := func(v float64) *float64 { return &v }
	str := func(s string) *string { return &s }
	i32 := func(v int32) *int32 { return &v }
	ref := func(u uuid.UUID) *uuid.UUID { return &u }
	return []ModelSample{
		{"device", &deviceModel{
			ID: id(), TenantID: tenant, ProductID: id(), ProductKey: "a1B2c3D4e5F", Name: "dev-0001",
			DisplayName: "一号设备", Enabled: false, ActivateTime: &now, SecretCipher: []byte{1, 2, 3},
			GatewayID: ref(id()), GatewayChangedAt: &now, TopologyRequestAt: &later,
			KeyVersion: i32(2), CredentialRevision: 3, Tags: `{"region": "sh"}`, OrgID: ref(id()),
			Longitude: f64(120.5), Latitude: f64(30.25), Altitude: f64(12.5), CoordinateSystem: str("gcj02"),
			Revision: 4, DeletedAt: &later, CreatedAt: now, UpdatedAt: later, CreatedBy: "user:u1", UpdatedBy: "app:a1",
			CreateSource: "registration", RegisteredAt: &now,
		}, func() any { return &deviceModel{} }, slices.Concat(deviceInsertColumns, []string{"deleted_at", "create_source", "registered_at"})},
		{"device_connectivity", &connectivityModel{
			ID: id(), TenantID: tenant, DeviceID: id(), State: "sleeping", Epoch: 9, Reason: "keepalive_timeout",
			Protocol: "mqtt", ChangeTime: now, CreatedAt: now, UpdatedAt: later, CreatedBy: "system:device",
			UpdatedBy: "system:device",
		}, func() any { return &connectivityModel{} }, connectivityColumns},
		{"device_product_state", &productStateModel{
			ID: id(), TenantID: tenant, ProductID: id(), ProductKey: "a1B2c3D4e5F", TombstoneTime: &later,
			ProductDeleteTime: &now, CreatedAt: now, UpdatedAt: later, CreatedBy: "user:u1", UpdatedBy: "system:device",
		}, func() any { return &productStateModel{} }, productStateColumns},
		{"device_group", &groupModel{
			ID: id(), TenantID: tenant, DisplayName: "动态分组", Description: "说明", Type: "dynamic",
			Filter: str(`state = STATE_ONLINE`), MemberCountV2: new(int64), Revision: 2, DeletedAt: &later, CreatedAt: now,
			UpdatedAt: later, CreatedBy: "user:u1", UpdatedBy: "user:u2",
		}, func() any { return &groupModel{} }, slices.Concat(groupColumns, []string{"deleted_at", "member_count_v2"})},
		{"device_group_member", &groupMemberModel{
			ID: id(), TenantID: tenant, GroupID: id(), DeviceID: id(), CreatedAt: now, UpdatedAt: later,
			CreatedBy: "user:u1", UpdatedBy: "user:u1",
		}, func() any { return &groupMemberModel{} }, groupMemberColumns},
		{"device_tenant_usage", &usageModel{
			ID: id(), TenantID: tenant, DeviceCount: 10, GroupCount: 2, ActiveTaskCount: 1, UploadDay: &day,
			UploadCount: 3, ExportDay: &day, ExportCount: 4, CreatedAt: now, UpdatedAt: later, CreatedBy: "user:u1",
			UpdatedBy: "user:u1", DeviceCountV2: new(int64(10)), GroupCountV2: new(int64(2)),
			ActiveTaskCountV2: new(int64(1)), UploadCountV2: new(int64(3)), ExportCountV2: new(int64(4)),
		}, func() any { return &usageModel{} }, usageColumns},
		{"device_task", &taskModel{
			ID: id(), TenantID: tenant, Kind: "import", State: "running", PendingState: str("failed"),
			ProgressPercent: 40, Step: 3, Attempt: 2, CancelRequested: true, Params: `{"product": "p"}`,
			Checkpoint: `{"cursor": 1}`, Result: `{"created_count": 5}`, Error: str(`{"code": 8}`), StartTime: &now,
			ProgressTime: later, CreatedAt: now, UpdatedAt: later, CreatedBy: "user:u1", UpdatedBy: "system:device",
		}, func() any { return &taskModel{} }, taskColumns},
		{"device_import_row", &importRowModel{
			ID: id(), TenantID: tenant, TaskID: id(), RowNumber: 7, RowNumberV2: new(int64(7)),
			DeviceName: "dev-0007", DisplayName: "七号",
			Tags: `{"line": "a"}`, Longitude: f64(1), Latitude: f64(2), Altitude: f64(3), CoordinateSystem: str("wgs84"),
			Status: "created", Reason: nil, Detail: str("ok"), DeviceID: ref(id()), CreatedAt: now, UpdatedAt: later,
			CreatedBy: "system:device", UpdatedBy: "system:device",
		}, func() any { return &importRowModel{} }, slices.Concat(importRowColumns, []string{"row_number_v2"})},
		// 受 CHECK 约束互斥的可空列由第二个样例覆盖：终态任务的 end_time（终态才有结束时间）、无效行的 reason
		{"device_task", &taskModel{
			ID: id(), TenantID: tenant, Kind: "export", State: "failed", ProgressPercent: 100, Step: 5, Attempt: 1,
			Params: `{"filter": ""}`, Checkpoint: `{}`, Result: `{}`, Error: str(`{"code": 13}`), StartTime: &now,
			EndTime: &later, ProgressTime: later, CreatedAt: now, UpdatedAt: later, CreatedBy: "app:a1",
			UpdatedBy: "system:device",
		}, func() any { return &taskModel{} }, taskColumns},
		{"device_import_row", &importRowModel{
			ID: id(), TenantID: tenant, TaskID: id(), RowNumber: 8, DeviceName: "bad name", Tags: `{}`,
			Status: "invalid", Reason: str("DEVICE_NAME_INVALID"), Detail: str("device_name"), CreatedAt: now,
			UpdatedAt: later, CreatedBy: "system:device", UpdatedBy: "system:device",
		}, func() any { return &importRowModel{} }, slices.Concat(importRowColumns, []string{"row_number_v2"})},
	}
}

// NormalizeTimes 把模型中全部 time.Time 与 *time.Time 字段转为 UTC（pgx 按本地时区返回 timestamptz）。
func NormalizeTimes(model any) {
	v := reflect.ValueOf(model).Elem()
	for i := range v.NumField() {
		switch f := v.Field(i); x := f.Interface().(type) {
		case time.Time:
			f.Set(reflect.ValueOf(x.UTC()))
		case *time.Time:
			if x != nil {
				u := x.UTC()
				f.Set(reflect.ValueOf(&u))
			}
		}
	}
}

// VisibleDeviceIDs 以数据范围条件查询租户内未删除的设备 ID（pool 为业务池，ctx 须带租户）。
func VisibleDeviceIDs(ctx context.Context, pool *db.DB, f authz.ScopeFilter) ([]uuid.UUID, error) {
	cond, err := scopeCondition(f)
	if err != nil {
		return nil, err
	}
	var ids []uuid.UUID
	err = pool.InTx(ctx, func(ctx context.Context) error {
		return pool.Conn(ctx).Raw("SELECT d.id FROM device d WHERE d.tenant_id = ? AND d.deleted_at IS NULL AND "+
			cond.SQL, append([]any{f.TenantID}, cond.Args...)...).Scan(&ids).Error
	}, db.ReadOnly())
	return ids, err
}
