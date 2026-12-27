package data

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 设备仓储的 SQL 由集成测试在真实库上验证；这里覆盖模型转换、SQL 组装、指标与密钥加解密的分支。

func TestDeviceModelRoundTrip(t *testing.T) {
	t.Parallel()
	now := testStart
	org := uuid.New()
	in := &biz.Device{
		ID: uuid.New(), TenantID: testTenant, ProductID: uuid.New(), ProductKey: "a1B2c3D4e5F", Name: "dev-0001",
		DeviceSettings: biz.DeviceSettings{
			DisplayName: "一号", Tags: map[string]string{"region": "sh"}, OrgID: org,
			Location: &biz.Location{Longitude: 120.5, Latitude: 30.25, Altitude: 12, CoordinateSystem: biz.CoordGCJ02},
		},
		Enabled: true, ActivateTime: &now, CredentialRevision: 2, Revision: 3, CreatedBy: "user:u", UpdatedBy: "user:u",
	}
	row, err := deviceToModel(in)
	require.NoError(t, err)
	assert.JSONEq(t, `{"region":"sh"}`, row.Tags)
	row.CreatedAt, row.UpdatedAt = now, now
	out, err := deviceFromModel(&row)
	require.NoError(t, err)
	in.CreatedAt, in.UpdatedAt = now, now
	assert.Equal(t, in, out)

	empty, err := deviceToModel(&biz.Device{})
	require.NoError(t, err)
	assert.Equal(t, "{}", empty.Tags, "没有标签存为空对象")
	assert.Nil(t, empty.OrgID)
	assert.Nil(t, empty.CoordinateSystem)
	back, err := deviceFromModel(&empty)
	require.NoError(t, err)
	assert.Nil(t, back.Tags)
	assert.Nil(t, back.Location)

	_, err = deviceFromModel(&deviceModel{Tags: "not-json"})
	require.Error(t, err)

	r := &deviceRow{
		Device: row, ConnState: new("online"), ConnEpoch: new(int64(42)),
		ConnChangeTime: &now, ConnReason: new("connect"),
	}
	withConn, err := deviceFromRow(r)
	require.NoError(t, err)
	assert.Equal(t, &biz.Connectivity{State: biz.ConnOnline, Epoch: 42, ChangeTime: now, Reason: "connect"},
		withConn.Connectivity)
	assert.Equal(t, biz.StateOnline, withConn.State())
}

func TestKeyVersion(t *testing.T) {
	t.Parallel()
	for _, v := range []uint32{1, 7, math.MaxInt32} {
		got, err := keyVersion(v)
		require.NoError(t, err)
		assert.Equal(t, int64(v), int64(*got))
	}
	for _, v := range []uint32{math.MaxInt32 + 1, math.MaxUint32} {
		got, err := keyVersion(v)
		require.Error(t, err, "超出 int32 拒绝写入，不截断")
		assert.Nil(t, got)
	}
}

func TestListAndCountSQL(t *testing.T) {
	t.Parallel()
	f, err := biz.ParseDeviceFilter(`tags.region:* AND state=STATE_ONLINE`)
	require.NoError(t, err)
	filter := &biz.DeviceFilter{Expr: f}
	scope := authz.ScopeFilter{TenantID: testTenant.String(), CreatorID: "user:u"}
	cursor := &biz.DeviceCursor{CreatedAt: testStart, ID: uuid.New()}

	query, args, err := listSQL(testTenant, biz.DeviceQuery{
		Filter: filter, Scope: scope, After: cursor, Offset: 3, Limit: 21,
	})
	require.NoError(t, err)
	assert.Contains(t, query, "WHERE d.tenant_id = ? AND d.deleted_at IS NULL AND (d.created_by = ?) AND (")
	assert.Contains(t, query, "AND (d.created_at, d.id) < (?, ?) ORDER BY d.created_at DESC, d.id DESC OFFSET ? LIMIT ?")
	assert.Contains(t, query, "LEFT JOIN device_connectivity dc", "左连接只用于取列")
	stmt, n := rebind(query)
	assert.Equal(t, len(args), n)
	assert.Contains(t, stmt, "d.tags ? $3::text")
	assert.Equal(t, []any{testTenant, "user:u", "region", testStart, cursor.ID, int64(3), int32(21)}, args)

	asc, _, err := listSQL(testTenant, biz.DeviceQuery{
		Scope: authz.ScopeFilter{Unrestricted: true}, Ascending: true,
		After: cursor, Limit: 2,
	})
	require.NoError(t, err)
	assert.Contains(t, asc, "(d.created_at, d.id) > (?, ?) ORDER BY d.created_at ASC, d.id ASC")

	count, cargs, err := countSQL(testTenant, filter, scope, 100000)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(count, "SELECT count(*) FROM (SELECT 1 FROM device d WHERE d.tenant_id = ?"))
	assert.True(t, strings.HasSuffix(count, " LIMIT ?) t"))
	assert.Equal(t, 100001, cargs[len(cargs)-1], "最多数到上限 + 1")

	_, _, err = listSQL(testTenant, biz.DeviceQuery{Scope: authz.ScopeFilter{
		OrgIDs:         []string{"x"},
		IncludeSubOrgs: true,
	}})
	require.Error(t, err, "未展开的范围")
	g, err := biz.ParseDeviceFilter(`group="deviceGroups/` + uuid.NewString() + `"`)
	require.NoError(t, err)
	_, _, err = countSQL(testTenant, &biz.DeviceFilter{Expr: g}, scope, 1)
	require.Error(t, err, "未解析的分组")
}

func TestNativeQueryPlaceholderMismatch(t *testing.T) {
	t.Parallel()
	d, _ := newFakeData(t)
	err := NewTransactor(d).InReadOnly(context.Background(), testTenant, func(ctx context.Context) error {
		tx, err := d.tx(ctx)
		require.NoError(t, err)
		rows, err := nativeQuery(ctx, tx, "SELECT ?", nil)
		if rows != nil {
			defer func() { _ = rows.Close() }()
			return rows.Err()
		}
		return err
	})
	require.ErrorContains(t, err, "占位符 1 个，参数 0 个")
}

func TestDeviceMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	shared, err := NewMetrics(reg)
	require.NoError(t, err)
	m, err := NewDeviceMetrics(reg, shared)
	require.NoError(t, err)
	again, err := NewDeviceMetrics(reg, shared)
	require.NoError(t, err, "重复调用复用已注册的指标（T3 按 product_deleted 计数同一指标）")

	assert.Equal(t, 3, testutil.CollectAndCount(m.created), "api / batch / import 预置")
	assert.Equal(t, 2, testutil.CollectAndCount(m.deleted))
	assert.Equal(t, 2, testutil.CollectAndCount(m.secretOperations))
	assert.Equal(t, len(biz.FilterRules), testutil.CollectAndCount(m.filterRejections))

	m.DevicesCreated(biz.CreateSourceBatch, 3)
	m.DevicesCreated(biz.CreateSourceAPI, 0)
	again.DevicesDeleted(biz.DeleteCauseProductDeleted, 2)
	m.SecretOperations(biz.SecretOpReveal, 5)
	m.FilterRejected(biz.RuleGroupNotFound)
	m.QueryTimedOut(QueryTimeoutList)
	assert.InDelta(t, 3, testutil.ToFloat64(m.created.WithLabelValues("batch")), 0)
	assert.InDelta(t, 0, testutil.ToFloat64(m.created.WithLabelValues("api")), 0)
	assert.InDelta(t, 2, testutil.ToFloat64(m.deleted.WithLabelValues("product_deleted")), 0, "同一个指标")
	assert.InDelta(t, 5, testutil.ToFloat64(m.secretOperations.WithLabelValues("reveal")), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.filterRejections.WithLabelValues("group_not_found")), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(shared.queryTimeouts.WithLabelValues("list")), 0)

	// 同名但类型不同的指标已注册时报错
	conflict := prometheus.NewRegistry()
	require.NoError(t, conflict.Register(prometheus.NewGauge(prometheus.GaugeOpts{Name: "iot_device_devices_created_total"})))
	_, err = NewDeviceMetrics(conflict, nil)
	require.Error(t, err)

	var nilM *DeviceMetrics
	nilM.DevicesCreated("api", 1)
	nilM.DevicesDeleted("user", 1)
	nilM.SecretOperations("reset", 1)
	nilM.FilterRejected("syntax")
	nilM.QueryTimedOut("list")
	unregistered, err := NewDeviceMetrics(nil, nil)
	require.NoError(t, err)
	unregistered.QueryTimedOut("list")
}

// fakeCipher 是可控的字段加密：密文为 AAD 行 ID + 明文，err 非空时失败。
type fakeCipher struct{ err error }

func (c fakeCipher) Encrypt(_ context.Context, aad crypto.AAD, pt []byte) ([]byte, uint32, error) {
	if c.err != nil {
		return nil, 0, c.err
	}
	return append([]byte(aad.Table+"/"+aad.Column+"/"+aad.RowID+":"), pt...), 3, nil
}

func (c fakeCipher) Decrypt(_ context.Context, aad crypto.AAD, ct []byte) ([]byte, error) {
	if c.err != nil {
		return nil, c.err
	}
	prefix := aad.Table + "/" + aad.Column + "/" + aad.RowID + ":"
	rest, ok := strings.CutPrefix(string(ct), prefix)
	if !ok {
		return nil, errors.New("aad mismatch")
	}
	return []byte(rest), nil
}

func TestDeviceSecrets(t *testing.T) {
	t.Parallel()
	_, err := NewDeviceSecrets(nil)
	require.Error(t, err)
	s, err := NewDeviceSecrets(fakeCipher{})
	require.NoError(t, err)
	secret := s.Generate()
	assert.Len(t, secret, DeviceSecretLength)
	assert.NotEqual(t, secret, s.Generate())
	for _, r := range secret {
		assert.True(t, r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z', "base62")
	}
	id := uuid.New()
	sealed, err := s.Seal(context.Background(), testTenant, id, secret)
	require.NoError(t, err)
	assert.Equal(t, uint32(3), sealed.KeyVersion)
	assert.True(t, strings.HasPrefix(string(sealed.Cipher), "device/secret/"+id.String()), "AAD 绑定表、列与设备 ID")
	plain, err := s.Open(context.Background(), testTenant, id, sealed)
	require.NoError(t, err)
	assert.Equal(t, secret, plain)
	_, err = s.Open(context.Background(), testTenant, uuid.New(), sealed)
	require.Error(t, err, "换设备 ID 解密失败")

	failing, err := NewDeviceSecrets(fakeCipher{err: errorx.Unavailable(errorx.ReasonUnavailable, "kms")})
	require.NoError(t, err)
	_, err = failing.Seal(context.Background(), testTenant, id, secret)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	_, err = failing.Open(context.Background(), testTenant, id, sealed)
	require.ErrorContains(t, err, "解密 deviceSecret")
	assert.NotContains(t, err.Error(), secret, "错误不含密钥")
}
