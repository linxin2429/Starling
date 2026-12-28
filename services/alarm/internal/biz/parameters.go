package biz

import (
	"cmp"
	"encoding/json/v2"
	"math"
	"slices"
	"strconv"
	"time"
)

// Overlay 将上层默认值与一次稀疏覆盖合并，不改动原配置。
func (p Parameters) Overlay(o Parameters) Parameters {
	return Parameters{
		Threshold: first(o.Threshold, p.Threshold), ClearThreshold: first(o.ClearThreshold, p.ClearThreshold),
		RaiseAfter: first(o.RaiseAfter, p.RaiseAfter), ClearAfter: first(o.ClearAfter, p.ClearAfter),
		MaxGap: first(o.MaxGap, p.MaxGap), Lateness: first(o.Lateness, p.Lateness),
		FirstGrace: first(o.FirstGrace, p.FirstGrace), RepeatAfter: first(o.RepeatAfter, p.RepeatAfter),
	}
}

func first[T any](a, b *T) *T {
	if a != nil {
		return a
	}
	return b
}

func (p Parameters) available() map[string]bool {
	return map[string]bool{
		"threshold": p.Threshold != nil, "clear_threshold": p.ClearThreshold != nil,
		"raise_after": p.RaiseAfter != nil, "clear_after": p.ClearAfter != nil,
		"max_gap": p.MaxGap != nil, "lateness": p.Lateness != nil,
		"first_grace": p.FirstGrace != nil, "repeat_after": p.RepeatAfter != nil,
	}
}

func (p Parameters) allowed(paths []string) bool {
	for name, set := range p.available() {
		if set && !slices.Contains(paths, name) {
			return false
		}
	}
	return true
}

func (p Parameters) validTimes() bool {
	for _, d := range []*time.Duration{p.RaiseAfter, p.ClearAfter, p.FirstGrace, p.MaxGap, p.RepeatAfter} {
		if d != nil && (*d < 0 || *d > 7*24*time.Hour || *d%time.Millisecond != 0) {
			return false
		}
	}
	return (p.Lateness == nil || *p.Lateness >= 0 && *p.Lateness <= time.Minute && *p.Lateness%time.Millisecond == 0) &&
		(p.MaxGap == nil || *p.MaxGap > 0) && (p.RepeatAfter == nil || *p.RepeatAfter >= time.Minute)
}

func (p Parameters) validThreshold(low bool) bool {
	for _, t := range []*float64{p.Threshold, p.ClearThreshold} {
		if t == nil || math.IsNaN(*t) || math.IsInf(*t, 0) {
			return false
		}
	}
	if low {
		return *p.Threshold < *p.ClearThreshold
	}
	return *p.Threshold > *p.ClearThreshold
}

func (p Parameters) valid(kind Kind, low bool) bool {
	if !p.validTimes() {
		return false
	}
	switch kind {
	case Threshold:
		return p.validThreshold(low) && p.MaxGap != nil
	case Aggregate:
		return p.validThreshold(low)
	case Missing, Offline:
		return p.RaiseAfter != nil && *p.RaiseAfter > 0
	case Event, Platform, Scene:
		return p == (Parameters{})
	default:
		return false
	}
}

// MergeOverrides 原子合并一个批次的差异，遇到重复设备不产生部分结果。
func MergeOverrides(current, changes []Override, limit int) ([]Override, error) {
	if len(changes) == 0 || len(changes) > 500 {
		return nil, ErrOverride
	}
	byDevice := make(map[string]Override, len(current))
	for _, v := range current {
		byDevice[v.DeviceID] = v
	}
	seen := make(map[string]bool, len(changes))
	for _, v := range changes {
		if seen[v.DeviceID] || !IsID(v.DeviceID) {
			return nil, ErrOverride
		}
		seen[v.DeviceID] = true
		if v.Parameters == nil {
			delete(byDevice, v.DeviceID)
			continue
		}
		if *v.Parameters == (Parameters{}) {
			return nil, ErrOverride
		}
		byDevice[v.DeviceID] = v
	}
	if len(byDevice) > min(limit, 500) {
		return nil, ErrOverride
	}
	out := make([]Override, 0, len(byDevice))
	for _, v := range byDevice {
		out = append(out, v)
	}
	slices.SortFunc(out, func(a, b Override) int { return cmp.Compare(a.DeviceID, b.DeviceID) })
	return out, nil
}

// Snapshot 使用确定性 JSON 编码，时长按纳秒记录并区分显式零值和未提供。
func Snapshot(value any) ([]byte, error) {
	return json.Marshal(value, json.Deterministic(true), json.WithMarshalers(json.MarshalFunc(
		func(d time.Duration) ([]byte, error) { return strconv.AppendInt(nil, int64(d), 10), nil },
	)))
}

// Restore 从快照恢复时长，拒绝浮点、溢出等不能精确表达的值。
func Restore(raw []byte, dest any) error {
	return json.Unmarshal(raw, dest, json.WithUnmarshalers(json.UnmarshalFunc(
		func(data []byte, d *time.Duration) error {
			ns, err := strconv.ParseInt(string(data), 10, 64)
			if err != nil {
				return err
			}
			*d = time.Duration(ns)
			return nil
		},
	)))
}
