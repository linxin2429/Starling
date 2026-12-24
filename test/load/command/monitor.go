package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
)

func openBus() (*nats.Conn, jetstream.JetStream, error) {
	addr, err := localAddress("IOT_NATS_PORT", "4222")
	if err != nil {
		return nil, nil, err
	}
	nc, err := nats.Connect("nats://"+addr, nats.UserInfo("iotctl", os.Getenv("IOT_NATS_IOTCTL_PASSWORD")),
		nats.NoReconnect(), nats.Timeout(5*time.Second), nats.Name("command-load"))
	if err != nil {
		return nil, nil, errors.New("无法连接压测 JetStream")
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, err
	}
	return nc, js, nil
}

// command-status 需要包含所有 EVENTS 分区。审计使用同一时刻的待投递和待确认之和。
type sample struct {
	MS        int64     `json:"at_ms"`
	Status    [8]uint64 `json:"command_status"`
	Delivered uint64    `json:"status_delivered"`
	Audit     uint64    `json:"audit_pending"`
	Fill      float64   `json:"audit_stream_fraction"`
}

func (q sample) total() uint64 {
	var n uint64
	for _, v := range q.Status {
		n += v
	}
	return n
}

func pending(ctx context.Context, js jetstream.JetStream, stream, durable string) (uint64, uint64, error) {
	consumer, err := js.Consumer(ctx, stream, durable)
	if err != nil {
		return 0, 0, err
	}
	info := consumer.CachedInfo()
	if info.Paused {
		return 0, 0, fmt.Errorf("%s 的 %s 正在暂停", stream, durable)
	}
	n := info.NumPending + uint64(max(info.NumAckPending, 0))
	return n, info.Delivered.Consumer, nil
}

func collect(ctx context.Context, js jetstream.JetStream) (sample, error) {
	var q sample
	for i, name := range mq.EventsStreamNames(len(q.Status)) {
		n, delivered, err := pending(ctx, js, name, "command-status")
		if err != nil {
			return sample{}, err
		}
		q.Status[i] = n
		q.Delivered += delivered
	}
	stream, err := js.Stream(ctx, mq.StreamAudit)
	if err != nil {
		return sample{}, err
	}
	info := stream.CachedInfo()
	if info.Config.MaxBytes <= 0 {
		return sample{}, errors.New("AUDIT 未设置容量")
	}
	q.Fill = float64(info.State.Bytes) / float64(info.Config.MaxBytes)
	q.Audit, _, err = pending(ctx, js, mq.StreamAudit, "iam-audit")
	return q, err
}

func track(ctx context.Context, js jetstream.JetStream, clk clock.Clock, end time.Time) ([]sample, error) {
	ticker := clk.NewTicker(time.Second)
	defer ticker.Stop()
	var rows []sample
	for {
		q, err := collect(ctx, js)
		if err != nil {
			return rows, fmt.Errorf("采样 JetStream: %w", err)
		}
		now := clk.Now()
		q.MS = now.UnixMilli()
		rows = append(rows, q)
		// 最后一条 count 应答约在客户端返回之后 5s 到达。额外等待监控抓取和 PG 后台统计刷新。
		if !now.Before(end.Add(5*time.Minute)) || (q.Audit == 0 && !now.Before(end.Add(45*time.Second))) {
			return rows, nil
		}
		select {
		case <-ctx.Done():
			return rows, ctx.Err()
		case <-ticker.C():
		}
	}
}

type queues struct {
	MaxStatus    uint64  `json:"max_status_pending"`
	MaxAudit     uint64  `json:"max_audit_pending"`
	MaxFraction  float64 `json:"max_audit_fraction"`
	AuditDrainMS int64   `json:"audit_drain_ms"`
	DLQIncrease  float64 `json:"iam_audit_dlq_increase"`
}

func auditQueues(rows []sample, end time.Time, dlq float64) (queues, error) {
	q := queues{AuditDrainMS: -1, DLQIncrease: dlq}
	for i := range rows {
		row := &rows[i]
		q.MaxStatus = max(q.MaxStatus, row.total())
		q.MaxAudit = max(q.MaxAudit, row.Audit)
		q.MaxFraction = max(q.MaxFraction, row.Fill)
		if row.Audit > 0 {
			q.AuditDrainMS = -1
		} else if row.MS >= end.UnixMilli() && q.AuditDrainMS < 0 {
			q.AuditDrainMS = row.MS - end.UnixMilli()
		}
	}
	switch {
	case q.MaxFraction > .50:
		return q, errors.New("AUDIT 用量超过 50%")
	case q.AuditDrainMS < 0 || q.AuditDrainMS > 300000:
		return q, errors.New("iam-audit 未在 5 分钟内清空")
	case q.DLQIncrease > 0:
		return q, errors.New("iam-audit 死信计数增加")
	default:
		return q, nil
	}
}

func dlqIncrease(ctx context.Context, clk clock.Clock, start time.Time) (float64, error) {
	base, err := localAddress("IOT_PROMETHEUS_PORT", "9090")
	if err != nil {
		return 0, err
	}
	client, err := httpClient(clk, "127.0.0.1")
	if err != nil {
		return 0, err
	}
	defer client.HTTPClient().CloseIdleConnections()
	secs := int64(clk.Since(start)/time.Second) + 30
	expr := fmt.Sprintf(`sum(increase(iot_mq_dlq_messages_total{consumer="iam-audit"}[%ds]))`, secs)
	path := "http://" + base + "/api/v1/query?query=" + url.QueryEscape(expr)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, path, http.NoBody)
	if err != nil {
		return 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var body struct {
		Status string
		Data   struct {
			Result []struct{ Value []json.RawMessage }
		}
	}
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&body) != nil || body.Status != "success" {
		return 0, errors.New("查询 Prometheus 失败")
	}
	values := body.Data.Result
	var text string
	if len(values) != 1 || len(values[0].Value) != 2 || json.Unmarshal(values[0].Value[1], &text) != nil {
		return 0, errors.New("缺少 iam-audit 的 DLQ 序列")
	}
	value, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
		return 0, errors.New("DLQ 指标值无效")
	}
	return value, nil
}
