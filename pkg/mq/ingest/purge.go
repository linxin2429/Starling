package ingest

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"strconv"
	"strings"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/mq"
)

func blockPrefix(g Guard, seq int64) (string, error) {
	if !g.valid() || seq <= 0 {
		return "", ErrInvalid
	}
	key, err := prefix(g.Epoch, g.Partition)
	if err != nil {
		return "", err
	}
	return "ingest.plan." + key + ".block." + strconv.FormatInt((seq-1)/g.BlockSize, 10) + ".", nil
}

// PurgeFilter 仅允许整个对齐的已关闭块或单个已关闭位置，范围为 UPLINK 序号闭区间。
// 调用方须在持有有效维护租约时从 PG 读取已登记边界，不能传待提交的关闭目标。
func PurgeFilter(g Guard, first, last int64) (string, error) {
	head, err := blockPrefix(g, first)
	if err != nil || last < first || last > g.RetiredThrough {
		return "", ErrInvalid
	}
	if (first-1)%g.BlockSize == 0 && last-first == g.BlockSize-1 {
		return head + ">", nil
	}
	if first != last {
		return "", fmt.Errorf("%w: 回收仅允许完整单块或单个原位置", ErrInvalid)
	}
	return head + strconv.FormatInt(first, 10) + ".>", nil
}

// Count 用 INFO 只统计已关闭范围残留的消息条数，维护身份不需要读取计划内容。
func (s *Store) Count(ctx context.Context, g Guard, first, last int64) (uint64, error) {
	filter, err := PurgeFilter(g, first, last)
	if err != nil {
		return 0, err
	}
	stream, err := s.planStream(ctx, g)
	if err != nil {
		return 0, err
	}
	if err := s.acquire(ctx); err != nil {
		return 0, err
	}
	defer s.release()
	info, err := stream.Info(ctx, jetstream.WithSubjectFilter(filter))
	if err != nil {
		return 0, fmt.Errorf("ingest: 核查已关闭范围: %w", err)
	}
	var n uint64
	for subject, count := range info.State.Subjects {
		if !strings.HasPrefix(subject, strings.TrimSuffix(filter, ">")) || count > 1 {
			return 0, fmt.Errorf("%w: 存量与指定范围不一致", ErrCorrupt)
		}
		n += count
	}
	return n, nil
}

// Purge 按 PG 已提交的关闭边界限定清理范围，返回服务端确认的实际清理条数。
// 仅维护身份可调用。撤销租约时取消 ctx，结果未明只允许按原范围重试。
func (s *Store) Purge(ctx context.Context, g Guard, first, last int64) (uint64, error) {
	filter, err := PurgeFilter(g, first, last)
	if err != nil {
		return 0, err
	}
	if _, err := s.planStream(ctx, g); err != nil {
		return 0, err
	}
	if err := s.acquire(ctx); err != nil {
		return 0, err
	}
	defer s.release()
	// nats.go 的 Stream.Purge 不返回 purged。审计需要这次请求的真实结果，不能以 INFO 先后差值代替。
	body, err := json.Marshal(jetstream.StreamPurgeRequest{Subject: filter})
	if err != nil {
		return 0, fmt.Errorf("ingest: 编码清理过滤器: %w", err)
	}
	reply, err := s.requestManagement(ctx, "PURGE", g.Partition, body)
	if err != nil {
		return 0, fmt.Errorf("ingest: 清理已关闭范围: %w", err)
	}
	return purgeResult(reply)
}

func (s *Store) requestManagement(ctx context.Context, verb string, partition int, body []byte) ([]byte, error) {
	opts := s.js.Options()
	api := jetstream.DefaultAPIPrefix
	if opts.Domain != "" {
		api = "$JS." + opts.Domain + ".API."
	} else if opts.APIPrefix != "" {
		api = strings.TrimSuffix(opts.APIPrefix, ".") + "."
	}
	subject := api + "STREAM." + verb + "." + mq.PartitionStreamName(mq.StreamProcPlan, partition)
	timeout, cancel := context.WithTimeout(ctx, opts.DefaultTimeout)
	defer cancel()
	reply, err := s.js.Conn().RequestWithContext(timeout, subject, body)
	if err != nil {
		return nil, err
	}
	return reply.Data, nil
}

func purgeResult(data []byte) (uint64, error) {
	var response struct {
		Success bool                `json:"success"`
		Purged  *uint64             `json:"purged"`
		Error   *jetstream.APIError `json:"error"`
	}
	if err := json.Unmarshal(data, &response); err != nil {
		return 0, fmt.Errorf("ingest: 解码清理结果: %w", err)
	}
	if response.Error != nil {
		return 0, fmt.Errorf("ingest: 清理已关闭范围: %w", response.Error)
	}
	if !response.Success || response.Purged == nil {
		return 0, ErrAmbiguous
	}
	return *response.Purged, nil
}
