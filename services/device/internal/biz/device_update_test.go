package biz_test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

var deviceID = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000d1")

// expectLocked 期望以 FOR UPDATE 读取设备并返回 cur。
func (e *deviceEnv) expectLocked(cur *biz.Device) {
	e.devices.EXPECT().GetDevice(gomock.Any(), testTenant, cur.ID, biz.LockUpdate).Return(cur, nil)
}

// expectUpdated 期望写入设置并返回 revision + 1 的结果。
func (e *deviceEnv) expectUpdated(got **biz.Device) {
	e.devices.EXPECT().UpdateSettings(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, d *biz.Device) (*biz.Device, error) {
			*got = d
			out := d.Clone()
			out.Revision++
			return out, nil
		})
}

func TestUpdateDevice(t *testing.T) {
	t.Parallel()
	t.Run("display_name_only", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		cur := device(deviceID, deptA, testUser)
		cur.DisplayName, cur.Tags = "旧", map[string]string{"a": "1"}
		e.expectLocked(cur)
		var written *biz.Device
		e.expectUpdated(&written)
		var audits []biz.AuditEntry
		e.captureAudit(&audits)
		out, err := e.uc.Update(adminCtx(), biz.UpdateDeviceInput{
			TenantID: testTenant, ID: deviceID, Fields: []string{biz.FieldDisplayName},
			Values: biz.DeviceSettings{DisplayName: "新"},
		})
		require.NoError(t, err)
		assert.Equal(t, "新", written.DisplayName)
		assert.Equal(t, map[string]string{"a": "1"}, written.Tags, "掩码外的字段不变")
		assert.Equal(t, deptA, written.OrgID)
		assert.Equal(t, int64(4), out.Revision)
		require.Equal(t, []string{"device.updated"}, actions(audits))
		assert.Equal(t, []string{biz.FieldDisplayName}, audits[0].ChangedFields)
		assert.Equal(t, &biz.DevicePatchAudit{
			ID: deviceID, Fields: []string{biz.FieldDisplayName}, DeviceSettings: biz.DeviceSettings{DisplayName: "旧"},
		}, audits[0].Old)
		assert.Equal(t, &biz.DevicePatchAudit{
			ID: deviceID, Fields: []string{biz.FieldDisplayName}, DeviceSettings: biz.DeviceSettings{DisplayName: "新"},
		}, audits[0].New)
	})
	t.Run("tags_audit_only_changed_keys", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		cur := device(deviceID, uuid.Nil, testUser)
		cur.Tags = map[string]string{"keep": "x", "drop": "1", "edit": "2"}
		e.expectLocked(cur)
		var written *biz.Device
		e.expectUpdated(&written)
		var audits []biz.AuditEntry
		e.captureAudit(&audits)
		_, err := e.uc.Update(adminCtx(), biz.UpdateDeviceInput{
			TenantID: testTenant, ID: deviceID, Fields: []string{biz.FieldTags},
			Values: biz.DeviceSettings{Tags: map[string]string{"keep": "x", "edit": "3", "add": "4"}},
		})
		require.NoError(t, err)
		old, ok := audits[0].Old.(*biz.DevicePatchAudit)
		require.True(t, ok)
		updated, ok := audits[0].New.(*biz.DevicePatchAudit)
		require.True(t, ok)
		assert.Equal(t, map[string]string{"drop": "1", "edit": "2"}, old.Tags)
		assert.Equal(t, map[string]string{"edit": "3", "add": "4"}, updated.Tags)
	})
	t.Run("tags_4KiB_audit_not_empty", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.expectLocked(device(deviceID, uuid.Nil, testUser))
		var written *biz.Device
		e.expectUpdated(&written)
		var audits []biz.AuditEntry
		e.captureAudit(&audits)
		tags := map[string]string{}
		for i := range 16 {
			tags["k"+string(rune('a'+i))+"xx"] = strings.Repeat("v", 252)
		}
		_, err := e.uc.Update(adminCtx(), biz.UpdateDeviceInput{
			TenantID: testTenant, ID: deviceID, Fields: []string{biz.FieldTags}, Values: biz.DeviceSettings{Tags: tags},
		})
		require.NoError(t, err)
		updated, ok := audits[0].New.(*biz.DevicePatchAudit)
		require.True(t, ok)
		assert.Equal(t, tags, updated.Tags, "合计 4 KiB 的标签完整记入审计")
	})
	t.Run("unchanged_is_noop", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		cur := device(deviceID, deptA, testUser)
		cur.DisplayName = "同"
		e.expectLocked(cur)
		out, err := e.uc.Update(adminCtx(), biz.UpdateDeviceInput{
			TenantID: testTenant, ID: deviceID, Fields: []string{biz.FieldDisplayName, biz.FieldDepartment},
			Values: biz.DeviceSettings{DisplayName: "同", OrgID: deptA},
		})
		require.NoError(t, err)
		assert.Same(t, cur, out, "无写入、etag 不变、无审计")
	})
	t.Run("star_clears_for_self_caller", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		cur := device(deviceID, deptB, testUser)
		cur.DisplayName, cur.Tags = "x", map[string]string{"a": "1"}
		cur.Location = &biz.Location{Longitude: 1, Latitude: 2, CoordinateSystem: biz.CoordWGS84}
		e.expectLocked(cur)
		var written *biz.Device
		e.expectUpdated(&written)
		e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
		_, err := e.uc.Update(userCtx(principal.ScopeSelf), biz.UpdateDeviceInput{
			TenantID: testTenant, ID: deviceID, Fields: biz.DeviceUpdatableFields,
		})
		require.NoError(t, err)
		assert.Equal(t, biz.DeviceSettings{}, written.DeviceSettings, "* 清空未提供的四个字段")
	})
	t.Run("star_clearing_department_rejected_for_department_scope", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		_, err := e.uc.Update(userCtx(principal.ScopeOrg, deptA), biz.UpdateDeviceInput{
			TenantID: testTenant, ID: deviceID, Fields: biz.DeviceUpdatableFields,
		})
		assert.Equal(t, "DEVICE_DEPARTMENT_INVALID", reasonOf(err))
		assert.Empty(t, e.txCalls)
	})
	t.Run("department_outside_scope", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		_, err := e.uc.Update(userCtx(principal.ScopeOrgAndBelow, deptA), biz.UpdateDeviceInput{
			TenantID: testTenant, ID: deviceID, Fields: []string{biz.FieldDepartment},
			Values: biz.DeviceSettings{OrgID: deptB},
		})
		assert.Equal(t, "DEVICE_DEPARTMENT_INVALID", reasonOf(err))
	})
	t.Run("invalid_tags", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		_, err := e.uc.Update(adminCtx(), biz.UpdateDeviceInput{
			TenantID: testTenant, ID: deviceID, Fields: []string{biz.FieldTags},
			Values: biz.DeviceSettings{Tags: map[string]string{"sys_a": "1"}},
		})
		assert.Equal(t, map[string]string{"device.tags.sys_a": biz.RuleReservedKey}, fieldOf(t, err))
	})
	t.Run("invalid_location", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		_, err := e.uc.Update(adminCtx(), biz.UpdateDeviceInput{
			TenantID: testTenant, ID: deviceID, Fields: []string{biz.FieldLocation},
			Values: biz.DeviceSettings{Location: &biz.Location{Latitude: 91, CoordinateSystem: biz.CoordWGS84}},
		})
		assert.Equal(t, map[string]string{"device.location": biz.RuleOutOfRange}, fieldOf(t, err))
	})
}

// TestWriteBOLAAndEtag 覆盖写操作的可见性与 etag：不可见的设备一律 DEVICE_NOT_FOUND（先于 etag 判定），etag 不符为 CONFLICT，
// 两者都不写入、不发布事件、不写审计（mock 未设置写入期望，任何写入都会失败）。
func TestWriteBOLAAndEtag(t *testing.T) {
	t.Parallel()
	ops := map[string]func(uc *biz.DeviceUsecase, ctx context.Context, rev int64) error{
		"update": func(uc *biz.DeviceUsecase, ctx context.Context, rev int64) error {
			_, err := uc.Update(ctx, biz.UpdateDeviceInput{
				TenantID: testTenant, ID: deviceID, ExpectedRevision: rev, Fields: []string{biz.FieldDisplayName},
				Values: biz.DeviceSettings{DisplayName: "x"},
			})
			return err
		},
		"enable": func(uc *biz.DeviceUsecase, ctx context.Context, rev int64) error {
			_, err := uc.Enable(ctx, testTenant, deviceID, rev)
			return err
		},
		"disable": func(uc *biz.DeviceUsecase, ctx context.Context, rev int64) error {
			_, err := uc.Disable(ctx, testTenant, deviceID, rev)
			return err
		},
		"delete": func(uc *biz.DeviceUsecase, ctx context.Context, rev int64) error {
			return uc.Delete(ctx, testTenant, deviceID, rev)
		},
	}
	for name, op := range ops {
		lock := biz.LockUpdate
		if name == "delete" {
			lock = biz.LockDelete
		}
		t.Run(name+"_invisible", func(t *testing.T) {
			t.Parallel()
			e := newDeviceEnv(t)
			e.devices.EXPECT().GetDevice(gomock.Any(), testTenant, deviceID, lock).Return(device(deviceID, deptB, otherUser), nil)
			err := op(e.uc, userCtx(principal.ScopeOrgAndBelow, deptA), 99)
			assert.Equal(t, "DEVICE_NOT_FOUND", reasonOf(err))
		})
		t.Run(name+"_etag_conflict", func(t *testing.T) {
			t.Parallel()
			e := newDeviceEnv(t)
			e.devices.EXPECT().GetDevice(gomock.Any(), testTenant, deviceID, lock).Return(device(deviceID, deptA, otherUser), nil)
			err := op(e.uc, adminCtx(), 2)
			assert.Equal(t, errorx.ReasonConflict, reasonOf(err))
		})
	}
}

func TestEnableDisableDevice(t *testing.T) {
	t.Parallel()
	t.Run("noop_when_already_in_state", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		cur := device(deviceID, uuid.Nil, testUser)
		e.expectLocked(cur)
		out, err := e.uc.Enable(adminCtx(), testTenant, deviceID, 3)
		require.NoError(t, err)
		assert.Same(t, cur, out)
		disabled := device(deviceID, uuid.Nil, testUser)
		disabled.Enabled = false
		e.expectLocked(disabled)
		out, err = e.uc.Disable(adminCtx(), testTenant, deviceID, 0)
		require.NoError(t, err)
		assert.Same(t, disabled, out)
	})
	tests := []struct {
		name     string
		enable   bool
		payloads []string
		action   string
	}{
		{"disable", false, []string{"biz.DeviceChanged", "biz.DeviceAccessRevoked"}, "device.disabled"},
		{"enable", true, []string{"biz.DeviceChanged"}, "device.enabled"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newDeviceEnv(t)
			cur := device(deviceID, uuid.Nil, testUser)
			cur.Enabled = !tt.enable
			cur.Connectivity = &biz.Connectivity{State: biz.ConnOnline, ChangeTime: testNow}
			e.expectLocked(cur)
			e.devices.EXPECT().SetEnabled(gomock.Any(), testTenant, deviceID, tt.enable).DoAndReturn(
				func(context.Context, uuid.UUID, uuid.UUID, bool) (*biz.Device, error) {
					out := device(deviceID, uuid.Nil, testUser)
					out.Enabled, out.Revision = tt.enable, 4
					return out, nil
				})
			var events []biz.Event
			e.captureEvents(&events)
			var audits []biz.AuditEntry
			e.captureAudit(&audits)
			fn := e.uc.Disable
			if tt.enable {
				fn = e.uc.Enable
			}
			out, err := fn(adminCtx(), testTenant, deviceID, 3)
			require.NoError(t, err)
			assert.Equal(t, tt.payloads, payloads(events))
			for _, ev := range events {
				assert.Equal(t, int64(4), ev.AggregateVersion)
			}
			assert.Equal(t, []string{tt.action}, actions(audits))
			assert.Same(t, cur, audits[0].Old)
			assert.Equal(t, biz.ConnOnline, out.Connectivity.State, "响应保留连接状态")
		})
	}
}

func TestDeleteDevice(t *testing.T) {
	t.Parallel()
	e := newDeviceEnv(t)
	cur := device(deviceID, deptA, testUser)
	e.devices.EXPECT().GetDevice(gomock.Any(), testTenant, deviceID, biz.LockDelete).Return(cur, nil)
	deleted := cur.Clone()
	deleted.Revision = 4
	deleted.UpdatedAt = testNow.Add(1)
	e.devices.EXPECT().SoftDeleteDevice(gomock.Any(), testTenant, deviceID).Return(deleted, nil)
	var events []biz.Event
	e.captureEvents(&events)
	var audits []biz.AuditEntry
	e.captureAudit(&audits)
	e.usage.EXPECT().RemoveDevices(gomock.Any(), testTenant, 1).Return(nil)
	require.NoError(t, e.uc.Delete(userCtx(principal.ScopeOrgAndBelow, deptA), testTenant, deviceID, 3))
	assert.Equal(t, []string{"biz.DeviceDeleted", "biz.DeviceChanged", "biz.DeviceAccessRevoked"}, payloads(events))
	del, ok := events[0].Payload.(biz.DeviceDeleted)
	require.True(t, ok)
	assert.Equal(t, biz.CauseUser, del.Cause)
	assert.Equal(t, deleted.UpdatedAt, del.DeleteTime)
	changed, ok := events[1].Payload.(biz.DeviceChanged)
	require.True(t, ok)
	assert.Equal(t, biz.ChangeDeleted, changed.Change)
	revoked, ok := events[2].Payload.(biz.DeviceAccessRevoked)
	require.True(t, ok)
	assert.Equal(t, biz.RevokeDeleted, revoked.Reason)
	for _, ev := range events {
		assert.Equal(t, int64(4), ev.AggregateVersion)
	}
	assert.Equal(t, []string{"device.deleted"}, actions(audits))
	assert.Same(t, cur, audits[0].Old)
	assert.Equal(t, map[string]int{"deleted:user": 1}, e.metrics.counts)
}

func TestDeleteDeviceRollsBackOnUsageFailure(t *testing.T) {
	t.Parallel()
	e := newDeviceEnv(t)
	e.devices.EXPECT().GetDevice(gomock.Any(), testTenant, deviceID, biz.LockDelete).Return(device(deviceID, uuid.Nil, testUser), nil)
	e.devices.EXPECT().SoftDeleteDevice(gomock.Any(), testTenant, deviceID).Return(device(deviceID, uuid.Nil, testUser), nil)
	e.events.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil)
	e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
	e.usage.EXPECT().RemoveDevices(gomock.Any(), testTenant, 1).Return(errBoom)
	require.ErrorIs(t, e.uc.Delete(adminCtx(), testTenant, deviceID, 0), errBoom)
	assert.Empty(t, e.metrics.counts)
}
