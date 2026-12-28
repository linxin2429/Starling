package ingest

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"strings"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/mq"
)

// MaintenanceCost 返回本分区下一次边界条件写和计划 INFO 或 PURGE 各需预留的请求次数。
// 首次使用存储必须另行执行配置校验和句柄绑定，各占用一次 INFO。句柄只增加，不会被逐出。
func (s *Store) MaintenanceCost(partition int) (guard, plan int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cost := func(name string) int {
		if _, ok := s.streams[name]; ok {
			return 1
		}
		return 3
	}
	return cost(mq.StreamProcGuard), cost(mq.PartitionStreamName(mq.StreamProcPlan, partition))
}

// HasClosed 用一页带范围的 INFO 核对已关闭位置是否仍有孤儿。巡检不展开全部 subject 分页。
func (s *Store) HasClosed(ctx context.Context, g Guard, first, last int64) (bool, error) {
	filter, err := PurgeFilter(g, first, last)
	if err != nil {
		return false, err
	}
	if _, err = s.planStream(ctx, g); err != nil {
		return false, err
	}
	if err := s.acquire(ctx); err != nil {
		return false, err
	}
	defer s.release()
	body, err := json.Marshal(map[string]string{"subjects_filter": filter})
	if err != nil {
		return false, err
	}
	data, err := s.requestManagement(ctx, "INFO", g.Partition, body)
	if err != nil {
		return false, fmt.Errorf("ingest: 核查已关闭范围: %w", err)
	}
	return hasClosed(data, filter)
}

func hasClosed(data []byte, filter string) (bool, error) {
	var response struct {
		Error *jetstream.APIError `json:"error"`
		State *struct {
			Subjects map[string]uint64 `json:"subjects"`
		} `json:"state"`
		Total int64 `json:"total"`
	}
	if err := json.Unmarshal(data, &response); err != nil {
		return false, err
	}
	if response.Error != nil {
		return false, response.Error
	}
	if response.State == nil || response.Total < 0 {
		return false, ErrAmbiguous
	}
	prefix := strings.TrimSuffix(filter, ">")
	for subject, n := range response.State.Subjects {
		if !strings.HasPrefix(subject, prefix) || n != 1 {
			return false, ErrCorrupt
		}
	}
	if len(response.State.Subjects) > 0 {
		return true, nil
	}
	if response.Total > 0 {
		return false, ErrAmbiguous
	}
	return false, nil
}
