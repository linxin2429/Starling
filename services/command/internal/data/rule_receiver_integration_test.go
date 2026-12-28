//go:build integration

package data

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/command/internal/biz"
	"github.com/linxin2429/Starling/services/command/internal/testutil"
)

// 仅在 testcontainers 的隔离库模拟外部接收方。实际危险目标仍须由其部署方提供独立验收证据。
func (f *setup) ruleReceiver(t *testing.T) {
	ctx, c, req := seedRule(t, f.now)
	in, catalog := messageInput(t, c, req, true)
	w := &wireFixture{clock: clock.NewFake(f.now), product: c.ProductID}
	var frame biz.Command
	w.receive = func(cmd biz.Command) { frame = cmd }
	deps := biz.Dependencies{
		RuleExternal: func(id uuid.UUID) bool { return id == c.TenantID },
		Queue:        w, Sessions: w, Outbound: w, Products: w, Rules: w, Targets: catalog,
		Store: f.r, Metrics: f.r.events.metrics, Clock: w.clock, IDs: w,
	}
	u := biz.New(deps, biz.Options{DefaultTTL: time.Hour, DispatchTTL: time.Second, MaxAttempts: 4})
	issued, err := u.IssueRuleCommand(ctx, in)
	assertOK(t, err)
	require.Equal(t, biz.Sent, issued.State)
	require.Equal(t, biz.RuleWritten, issued.Rule.State)
	require.Equal(t, issued.ID, frame.ID)
	require.Equal(t, int32(1), frame.QoS)
	require.Equal(t, in.Payload, frame.Payload)
	require.Equal(t, sha256.Sum256(frame.Payload), issued.Rule.PayloadDigest)

	check := f.db.Migrator.Gorm().WithContext(ctx)
	require.NoError(t, check.Exec(`CREATE TABLE test_receiver_receipt (
	  tenant_id uuid, device_id uuid, action_id uuid, digest bytea, original_result int,
	  PRIMARY KEY (tenant_id,device_id,action_id))`).Error)
	require.NoError(t, check.Exec(`CREATE TABLE test_receiver_meter (
	  tenant_id uuid, device_id uuid, amount int, PRIMARY KEY (tenant_id,device_id))`).Error)
	// 在变更业务量后、记录幂等键前中断本地事务。重启连接时无一方残留。
	_, err = f.receiveFrame(t, frame, true)
	require.ErrorIs(t, err, errReceiverInterrupted)
	receiverTotals(t, check, frame, 0)
	for range 2 {
		// 同一帧经 QoS 1 重传，接收器关闭连接再恢复，重复投递只能取回首次结果。
		amount, err := f.receiveFrame(t, frame, false)
		require.NoError(t, err)
		require.Equal(t, 1, amount)
		receiverTotals(t, check, frame, 1)
	}
	frame.Payload = bytes.Replace(frame.Payload, []byte(`"add":1`), []byte(`"add":9`), 1)
	_, err = f.receiveFrame(t, frame, false)
	require.ErrorIs(t, err, biz.ErrConflict)
	receiverTotals(t, check, frame, 1)
	// 原请求的受理结果不随接收端时钟或重启而重建。
	w.clock.Advance(48 * time.Hour)
	replay, err := u.IssueRuleCommand(ctx, in)
	assertOK(t, err)
	require.Equal(t, issued.ID, replay.ID)
	require.Equal(t, int32(1), w.calls.Load())
}

var errReceiverInterrupted = errors.New("模拟接收器事务未提交即退出")

func receiverTotals(t *testing.T, conn *gorm.DB, c biz.Command, want int) {
	t.Helper()
	var amount, receipts int
	require.NoError(t, conn.Raw(`SELECT coalesce(sum(amount),0) FROM test_receiver_meter
		WHERE tenant_id=? AND device_id=?`, c.TenantID, c.DeviceID).Row().Scan(&amount))
	require.NoError(t, conn.Raw(`SELECT count(*) FROM test_receiver_receipt
		WHERE tenant_id=? AND device_id=?`, c.TenantID, c.DeviceID).Row().Scan(&receipts))
	require.Equal(t, want, amount)
	require.Equal(t, want, receipts)
}

func (f *setup) receiveFrame(t *testing.T, c biz.Command, interrupt bool) (int, error) {
	t.Helper()
	var packet struct {
		Action uuid.UUID `json:"action_id"`
		Add    int       `json:"add"`
	}
	require.NoError(t, json.Unmarshal(c.Payload, &packet))
	require.Equal(t, c.Rule.ActionID, packet.Action)
	conn, err := db.Open(t.Context(), testutil.Config(f.db.Database.MigratorDSN, f.db.Database.Password, nil))
	require.NoError(t, err)
	defer conn.Close()
	digest := sha256.Sum256(c.Payload)
	var result int
	err = conn.Gorm().WithContext(t.Context()).Transaction(func(tx *gorm.DB) error {
		var original []byte
		err := tx.Raw(`SELECT digest,original_result FROM test_receiver_receipt
		  WHERE tenant_id=? AND device_id=? AND action_id=?`, c.TenantID, c.DeviceID, packet.Action).Row().Scan(&original, &result)
		if err == nil {
			if !bytes.Equal(original, digest[:]) {
				return biz.ErrConflict
			}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		err = tx.Raw(`INSERT INTO test_receiver_meter(tenant_id,device_id,amount) VALUES (?,?,?)
		  ON CONFLICT (tenant_id,device_id) DO UPDATE SET amount=test_receiver_meter.amount+EXCLUDED.amount
		  RETURNING amount`, c.TenantID, c.DeviceID, packet.Add).Row().Scan(&result)
		if err != nil {
			return err
		}
		if interrupt {
			return errReceiverInterrupted
		}
		return tx.Exec(`INSERT INTO test_receiver_receipt (tenant_id,device_id,action_id,digest,original_result)
		  VALUES(?,?,?,?,?)`, c.TenantID, c.DeviceID, packet.Action, digest[:], result).Error
	})
	return result, err
}
