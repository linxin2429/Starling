package ruleengine

import (
	"bytes"
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"maps"
	"slices"
	"time"
)

const (
	stateHeader    = "rstate/1"
	cursorHeader   = "rcursor/1"
	stateHeaderV2  = "rstate/2"
	cursorHeaderV2 = "rcursor/2"
	maxCheckpoint  = 64 << 10
	maxQueue       = 128
	maxHits        = 256
)

// P3 的载荷中没有版本字段。新格式同时校验头和载荷版本，不能靠替换头跨格式恢复。
func (p *Plan) checkpointVersion() (int, bool) {
	switch p.def.FormatVersion {
	case 1:
		return 0, true
	case 2:
		return 2, true
	default:
		return 0, false
	}
}

func validCheckpointVersion(version int) bool {
	return version == 0 || version == 2
}

func checkpointSum(header string, body []byte) [sha256.Size]byte {
	if header == stateHeader || header == cursorHeader {
		return sha256.Sum256(body)
	}
	// 新格式将状态和游标的域头也纳入校验，保留旧格式逐字节一致。
	h := sha256.New()
	h.Write([]byte(header))
	h.Write(body)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return sum
}

func checkpoint(header string, value any) ([]byte, error) {
	body, err := json.Marshal(value, json.Deterministic(true), json.OmitZeroStructFields(true))
	if err != nil {
		return nil, fmt.Errorf("ruleengine: 编码检查点: %w", err)
	}
	if len(body)+len(header)+sha256.Size > maxCheckpoint {
		return nil, ErrBudget
	}
	sum := checkpointSum(header, body)
	out := make([]byte, 0, len(header)+sha256.Size+len(body))
	out = append(out, header...)
	out = append(out, sum[:]...)
	return append(out, body...), nil
}

func decode(data []byte, legacy, advanced string, dst any) (int, error) {
	header, version := legacy, 0
	if bytes.HasPrefix(data, []byte(advanced)) {
		header, version = advanced, 2
	}
	offset := len(header) + sha256.Size
	if len(data) <= offset || len(data) > maxCheckpoint || string(data[:len(header)]) != header {
		return 0, ErrInvalid
	}
	sum := checkpointSum(header, data[offset:])
	if !bytes.Equal(sum[:], data[len(header):offset]) {
		return 0, ErrInvalid
	}
	if err := json.Unmarshal(data[offset:], dst, json.RejectUnknownMembers(true)); err != nil {
		return 0, fmt.Errorf("ruleengine: 非法检查点: %w", err)
	}
	return version, nil
}

// MarshalBinary 生成含版本标记和载荷校验的有界检查点。
func (s Snapshot) MarshalBinary() ([]byte, error) {
	if !s.valid() {
		return nil, ErrInvalid
	}
	if s.FormatVersion == 2 {
		return checkpoint(stateHeaderV2, s)
	}
	return checkpoint(stateHeader, s)
}

// UnmarshalBinary 在赋值前校验版本、长度、摘要、范围和排序。外层仍需按持久状态头核对身份与修订。
func (s *Snapshot) UnmarshalBinary(data []byte) error {
	var next Snapshot
	version, err := decode(data, stateHeader, stateHeaderV2, &next)
	if err != nil {
		return err
	}
	if next.FormatVersion != version || !next.valid() {
		return ErrInvalid
	}
	*s = next
	return nil
}

func (key StateKey) valid() bool {
	return key.TenantID != "" && key.BindingID != "" && key.ObjectID != "" && key.Epoch != "" &&
		validName(key.NodeID) &&
		(key.ObjectType == "DEVICE" || key.ObjectType == "PLATFORM" || key.ObjectType == "BINDING")
}

func (s *Snapshot) valid() bool {
	if !validCheckpointVersion(s.FormatVersion) || !s.Key.valid() || s.ValidFrom.IsZero() ||
		s.Revision < 1 || s.Semantic == [32]byte{} || !s.validTimer() {
		return false
	}
	if !s.validPhase() || len(s.Queue) > maxQueue || len(s.Hits) > maxHits || s.Epoch < 0 {
		return false
	}
	return s.validQueue() && s.validHits() && validReadings(s.Evidence.Values)
}

func (s *Snapshot) validTimer() bool {
	return s.Generation >= 0 && (s.FireTime.IsZero() || s.Generation > 0 && !s.Closed)
}

func (s *Snapshot) validPhase() bool {
	return s.Count >= 0 && (!s.PossiblyActive || !s.Active) && (!s.Recovering || s.PossiblyActive || s.Active)
}

func validReadings(values map[string]Reading) bool {
	if len(values) > maxProjection/32 {
		return false
	}
	for key := range values {
		v := values[key]
		if key == "" || len(key) > 256 || v.Invalid && v.Reason == "" {
			return false
		}
		if v.Reason == "" && !v.Value.Valid() {
			return false
		}
	}
	return true
}

func (s *Snapshot) validQueue() bool {
	seen := make(map[string]bool, len(s.Queue))
	for i := range s.Queue {
		o := &s.Queue[i]
		if seen[o.Cause.MID] || !o.Cause.valid() || o.Received.IsZero() || !logical(o.Time).After(s.Watermark) ||
			!validReadings(o.Values) || o.Time.Before(s.ValidFrom) || o.Received.Before(s.ValidFrom) {
			return false
		}
		if i > 0 && compareObservation(s.Queue[i-1], *o) >= 0 {
			return false
		}
		seen[o.Cause.MID] = true
	}
	return true
}

func (s *Snapshot) validHits() bool {
	if len(s.HitHops) != len(s.Hits) {
		return false
	}
	for i, t := range s.Hits {
		if s.HitHops[i] < 0 || s.HitHops[i] > 8 || t.IsZero() || t.After(s.Watermark) ||
			i > 0 && t.Before(s.Hits[i-1]) {
			return false
		}
	}
	return true
}

func (s Snapshot) clone() Snapshot {
	s.Queue = slices.Clone(s.Queue)
	s.Hits = slices.Clone(s.Hits)
	s.HitHops = slices.Clone(s.HitHops)
	for i := range s.Queue {
		s.Queue[i].Values = maps.Clone(s.Queue[i].Values)
		s.Queue[i].Sources = slices.Clone(s.Queue[i].Sources)
	}
	s.Evidence.Values = maps.Clone(s.Evidence.Values)
	s.Evidence.Sources = slices.Clone(s.Evidence.Sources)
	return s
}

func (c Cause) valid() bool {
	return c.MID != "" && c.RootMID != "" && c.Hop >= 0 && c.Hop <= 8 && (c.Hop == 0 || c.CausationMID != "")
}

// MarshalBinary 为尚未推进的分支和动作生成有界游标。
func (c Cursor) MarshalBinary() ([]byte, error) {
	if !c.valid() {
		return nil, ErrInvalid
	}
	if c.FormatVersion == 2 {
		return checkpoint(cursorHeaderV2, c)
	}
	return checkpoint(cursorHeader, c)
}

// UnmarshalBinary 验证并恢复游标。恢复时必须另核对原发布计划及动作版本。
func (c *Cursor) UnmarshalBinary(data []byte) error {
	var next Cursor
	version, err := decode(data, cursorHeader, cursorHeaderV2, &next)
	if err != nil {
		return err
	}
	if next.FormatVersion != version || !next.valid() {
		return ErrInvalid
	}
	*c = next
	return nil
}

func (c *Cursor) valid() bool {
	if !validCheckpointVersion(c.FormatVersion) || c.PlanDigest == [32]byte{} ||
		!c.Cause.valid() || c.Steps < 1 || c.Steps > 64 ||
		c.Deadline.IsZero() || c.EventTime.IsZero() {
		return false
	}
	if len(c.Pending) == 0 || len(c.Pending) > maxActions || len(c.Joins) > 8 || len(c.Params) > 32 {
		return false
	}
	for _, v := range c.Params {
		if !v.Valid() {
			return false
		}
	}
	return validReadings(c.Values) && c.validPaths()
}

func (c *Cursor) validPaths() bool {
	for path := range c.Pending {
		p := c.Pending[path]
		if path != p.Prefix+p.NodeID || !validName(p.NodeID) || p.Revision < 0 || p.Deadline.IsZero() ||
			p.Deadline.After(c.Deadline) || p.FireTime.After(p.Deadline) ||
			!validReadings(p.Values) || !c.hasParent(p.Parent, p.Branch, p.Deadline) {
			return false
		}
	}
	return c.validBarriers()
}

func (c *Cursor) validBarriers() bool {
	for id := range c.Joins {
		b := c.Joins[id]
		if id != b.NodeID || !validName(id) || b.Deadline.IsZero() || b.Deadline.After(c.Deadline) ||
			!validReadings(b.Values) || !b.validStatus() || !c.hasParent(b.Parent, b.Branch, b.Deadline) {
			return false
		}
	}
	return true
}

func (b *Barrier) validStatus() bool {
	if len(b.Status) > 8 || len(b.Selected) == 0 || len(b.Selected) > len(b.Status) {
		return false
	}
	selected := make(map[string]bool, len(b.Selected))
	for _, id := range b.Selected {
		if selected[id] || b.Status[id] == "" {
			return false
		}
		selected[id] = true
	}
	waiting := false
	for id, state := range b.Status {
		if !validName(id) || !validStatus(state, selected[id]) {
			return false
		}
		waiting = waiting || state == "WAITING"
	}
	return waiting
}

func validStatus(state string, selected bool) bool {
	switch state {
	case "NOT_SELECTED":
		return !selected
	case "WAITING", "SUCCEEDED", "FAILED", "TIMEOUT":
		return selected
	case "ERROR", "UNKNOWN":
		return true
	default:
		return false
	}
}

func (c *Cursor) hasParent(id, branch string, deadline time.Time) bool {
	for depth := 0; id != ""; depth++ {
		b, ok := c.Joins[id]
		if !ok || b.Status[branch] != "WAITING" || depth >= len(c.Joins) || deadline.After(b.Deadline) {
			return false
		}
		id, branch, deadline = b.Parent, b.Branch, b.Deadline
	}
	return branch == ""
}

func (c Cursor) clone() Cursor {
	c.Params = maps.Clone(c.Params)
	c.Values = maps.Clone(c.Values)
	c.Pending = maps.Clone(c.Pending)
	c.Joins = maps.Clone(c.Joins)
	if c.Joins == nil {
		c.Joins = make(map[string]Barrier)
	}
	for id := range c.Joins {
		b := c.Joins[id]
		b.Status = maps.Clone(b.Status)
		b.Selected = slices.Clone(b.Selected)
		b.Values = maps.Clone(b.Values)
		c.Joins[id] = b
	}
	for id := range c.Pending {
		p := c.Pending[id]
		p.Values = maps.Clone(p.Values)
		c.Pending[id] = p
	}
	return c
}

func earlier(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
