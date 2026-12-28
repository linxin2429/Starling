package ingest

import (
	"encoding/json/v2"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/linxin2429/Starling/pkg/mq"
)

// Position 固定一条物理流的创建身份与激活前流尾。重建同名流不能复用旧凭证。
type Position struct {
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
	LastSeq   int64     `json:"last_seq"`
}

// Baseline 是停发并排空旧写者后生成的完整激活清单。
// 每个分区的物理序号独立，数组下标为原始分区号。脚本池共用一条重试流。
type Baseline struct {
	Epoch       string     `json:"source_epoch"`
	BlockSize   int64      `json:"block_size"`
	CapturedAt  time.Time  `json:"captured_at"`
	Uplink      []Position `json:"uplink"`
	ScriptRetry Position   `json:"script_retry"`
	Receipts    Position   `json:"ingest_receipts"`
	Events      []Position `json:"events"`
	Plans       []Position `json:"plans"`
	GuardStream Position   `json:"guard_stream"`
	Guards      []Guard    `json:"guards"`
}

// Validate 校验所有流身份和初始边界。不能从文件中缺少的分区推导零水位。
func (b Baseline) Validate() error {
	n := len(b.Uplink)
	if n < 1 || n > maxPartitions || len(b.Events) != n || len(b.Plans) != n || len(b.Guards) != n ||
		!validID(b.Epoch) || b.BlockSize <= 0 || b.CapturedAt.IsZero() || b.GuardStream.LastSeq != int64(n) {
		return fmt.Errorf("%w: 基线代次、时间、块长或分区数不符", ErrInvalid)
	}
	if !b.ScriptRetry.valid(mq.StreamScriptRetry) || !b.GuardStream.valid(mq.StreamProcGuard) ||
		!b.Receipts.valid(mq.StreamIngestReceipts) || b.Receipts.LastSeq != 0 {
		return fmt.Errorf("%w: 缺少重试、凭证或边界流身份", ErrInvalid)
	}
	return b.checkPartitions()
}

func (pos Position) valid(name string) bool {
	return pos.Name == name && !pos.CreatedAt.IsZero() && pos.LastSeq >= 0
}

func (b Baseline) checkPartitions() error {
	seen := make(map[int64]bool, len(b.Guards))
	for p, g := range b.Guards {
		if !b.Uplink[p].valid(mq.PartitionStreamName(mq.StreamUplink, p)) ||
			!b.Events[p].valid(mq.PartitionStreamName(mq.StreamEvents, p)) ||
			!b.Plans[p].valid(mq.PartitionStreamName(mq.StreamProcPlan, p)) || b.Plans[p].LastSeq != 0 {
			return fmt.Errorf("%w: 分区 %d 基线流身份不符", ErrInvalid, p)
		}
		if !b.guardMatches(p, g) ||
			g.RetiredThrough != b.Uplink[p].LastSeq || g.GuardSeq > b.GuardStream.LastSeq || seen[g.GuardSeq] {
			return fmt.Errorf("%w: 分区 %d 初始关闭证明不符", ErrInvalid, p)
		}
		seen[g.GuardSeq] = true
	}
	return nil
}

func (b Baseline) guardMatches(p int, g Guard) bool {
	return g.valid() && g.Partition == p && g.Epoch == b.Epoch && g.BlockSize == b.BlockSize
}

// GuardRecovery 保存运维只读取得的边界证据，供 writer 逐项核对数据库中的原有意图。
// 这份记录不能替代激活清单，也不能单独授权关闭或清理计划。
type GuardRecovery struct {
	CapturedAt  time.Time `json:"captured_at"`
	GuardStream Position  `json:"guard_stream"`
	Guards      []Guard   `json:"guards"`
}

// Validate 将每项证据绑定到同一物理流和原始激活水位，拒绝倒退、重号和不完整的快照。
func (r GuardRecovery) Validate(b Baseline) error {
	if err := b.Validate(); err != nil {
		return err
	}
	if len(r.Guards) != len(b.Guards) || r.CapturedAt.Before(b.CapturedAt) ||
		!r.GuardStream.valid(mq.StreamProcGuard) || !r.GuardStream.CreatedAt.Equal(b.GuardStream.CreatedAt) ||
		r.GuardStream.LastSeq < b.GuardStream.LastSeq {
		return fmt.Errorf("%w: 边界证据与部署身份不符", ErrInvalid)
	}
	seen := make(map[int64]bool, len(r.Guards))
	for p, g := range r.Guards {
		initial := b.Guards[p]
		advanced := g.GuardSeq > b.GuardStream.LastSeq && g.RetiredThrough > initial.RetiredThrough
		if !b.guardMatches(p, g) || (g != initial && !advanced) ||
			g.GuardSeq > r.GuardStream.LastSeq || seen[g.GuardSeq] {
			return fmt.Errorf("%w: 分区 %d 边界证据不完整或发生回退", ErrInvalid, p)
		}
		seen[g.GuardSeq] = true
	}
	// 同一控制流还存放 processor 的比较写校验槽，末条物理序号允许属于校验槽。
	return nil
}

// ReadGuardRecovery 严格读取停机恢复证据，并和正式基线核对。
func ReadGuardRecovery(path string, baseline Baseline) (GuardRecovery, error) {
	var r GuardRecovery
	raw, err := readManifest(path, &r)
	if err != nil {
		return GuardRecovery{}, err
	}
	if err := r.Validate(baseline); err != nil {
		return GuardRecovery{}, err
	}
	if !explicitPositions(raw, false) {
		return GuardRecovery{}, fmt.Errorf("%w: 边界证据缺少显式位序", ErrInvalid)
	}
	return r, nil
}

// ReadBaseline 严格读取受控部署目录的清单，重复成员、未知字段、缺少水位和额外内容都拒绝。
// 这里需要区分未提供和已确认的 0，反序列化后再核对显式字段。
func ReadBaseline(path string) (Baseline, error) {
	var b Baseline
	raw, err := readManifest(path, &b)
	if err != nil {
		return Baseline{}, err
	}
	if err := b.Validate(); err != nil {
		return Baseline{}, err
	}
	if !explicitPositions(raw, true) {
		return Baseline{}, fmt.Errorf("%w: 激活清单缺少显式位序", ErrInvalid)
	}
	return b, nil
}

func readManifest(path string, dst any) ([]byte, error) {
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("ingest: 打开清单: %w", err)
	}
	defer f.Close()
	const maxSize = 2 << 20
	raw, err := io.ReadAll(io.LimitReader(f, maxSize+1))
	if err != nil {
		return nil, fmt.Errorf("ingest: 读取清单: %w", err)
	}
	if len(raw) > maxSize {
		return nil, fmt.Errorf("%w: 清单过大", ErrInvalid)
	}
	if err := json.Unmarshal(raw, dst, json.RejectUnknownMembers(true)); err != nil {
		return nil, fmt.Errorf("%w: 无效的清单: %w", ErrInvalid, err)
	}
	return raw, nil
}

// explicitPositions 额外核对可合法为零的字段，避免遗漏值被当成可信的空流或分区 0。
func explicitPositions(raw []byte, baseline bool) bool {
	type sequence struct {
		LastSeq *int64 `json:"last_seq"`
	}
	var entries struct {
		Uplink   []sequence `json:"uplink"`
		Events   []sequence `json:"events"`
		Plans    []sequence `json:"plans"`
		Retry    sequence   `json:"script_retry"`
		Receipts sequence   `json:"ingest_receipts"`
		Guards   []struct {
			Partition      *int   `json:"partition"`
			RetiredThrough *int64 `json:"retired_through"`
		} `json:"guards"`
	}
	if json.Unmarshal(raw, &entries) != nil {
		return false
	}
	if baseline && (entries.Retry.LastSeq == nil || entries.Receipts.LastSeq == nil) {
		return false
	}
	for i, g := range entries.Guards {
		if g.Partition == nil || g.RetiredThrough == nil {
			return false
		}
		if baseline && (entries.Uplink[i].LastSeq == nil ||
			entries.Plans[i].LastSeq == nil || entries.Events[i].LastSeq == nil) {
			return false
		}
	}
	return true
}
