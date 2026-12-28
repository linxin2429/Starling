package ruleengine

import (
	"encoding/json/v2"
	"errors"
	"strconv"
	"time"
)

// 存档采用整数毫秒，避免默认时长编码变化或子毫秒精度被静默截断。
func encodeDuration(d time.Duration) ([]byte, error) {
	if d < 0 || d > 31*24*time.Hour || d%time.Millisecond != 0 {
		return nil, errors.New("ruleengine: 时长超界或精度不足一毫秒")
	}
	return strconv.AppendInt(nil, d.Milliseconds(), 10), nil
}

func decodeDuration(data []byte, d *time.Duration) error {
	ms, err := strconv.ParseInt(string(data), 10, 64)
	if err != nil || ms < 0 || ms > (31*24*time.Hour).Milliseconds() {
		return errors.New("ruleengine: 时长不是有效毫秒数")
	}
	*d = time.Duration(ms) * time.Millisecond
	return nil
}

func encodeDefinition(v any) ([]byte, error) {
	return json.Marshal(v, json.WithMarshalers(json.MarshalFunc(encodeDuration)), json.Deterministic(true),
		json.FormatNilSliceAsNull(true), json.FormatNilMapAsNull(true))
}

func decodeDefinition(data []byte, v any) error {
	return json.Unmarshal(data, v, json.WithUnmarshalers(json.UnmarshalFunc(decodeDuration)),
		json.RejectUnknownMembers(true))
}

type (
	storedDefinition Definition
	storedCost       Cost
	storedAggregate  AggregateSpec
)

// MarshalJSON 按确定的成员顺序保存领域定义，时间长度统一为整数毫秒。
func (d Definition) MarshalJSON() ([]byte, error) { return encodeDefinition(storedDefinition(d)) }

// UnmarshalJSON 严格读取领域定义，校验逻辑和依赖仍须调用 Compile。
func (d *Definition) UnmarshalJSON(data []byte) error {
	var fresh storedDefinition
	if err := decodeDefinition(data, &fresh); err != nil {
		return err
	}
	*d = Definition(fresh)
	return nil
}

// MarshalJSON 按定义中相同的时长格式保存成本。
func (c Cost) MarshalJSON() ([]byte, error) { return encodeDefinition(storedCost(c)) }

// UnmarshalJSON 读取版本化的编译成本。
func (c *Cost) UnmarshalJSON(data []byte) error { return decodeDefinition(data, (*storedCost)(c)) }

// MarshalJSON 将独立保存的聚合触发器和定义内的时间宽度统一为整数毫秒。
func (a AggregateSpec) MarshalJSON() ([]byte, error) { return encodeDefinition(storedAggregate(a)) }

// UnmarshalJSON 读取独立的聚合页条件，拒绝计算溢出和不认识的约束。
func (a *AggregateSpec) UnmarshalJSON(data []byte) error {
	var fresh storedAggregate
	if err := decodeDefinition(data, &fresh); err != nil {
		return err
	}
	*a = AggregateSpec(fresh)
	return nil
}

// 目标的投影和输入白名单区分未声明与显式空表，存档不能把二者合并。
// 子计划从固定版本重新编译，不能将进程内 VM 写入发布快照。
type storedTarget Target

// MarshalJSON 保存授权字段和固定目标元数据。
func (t Target) MarshalJSON() ([]byte, error) {
	if t.Child != nil {
		return nil, ErrInvalid
	}
	return encodeDefinition(storedTarget(t))
}

// UnmarshalJSON 拒绝随目标元数据注入未验证的子计划。
func (t *Target) UnmarshalJSON(data []byte) error {
	var next storedTarget
	if err := decodeDefinition(data, &next); err != nil {
		return err
	}
	if next.Child != nil {
		return ErrInvalid
	}
	*t = Target(next)
	return nil
}
