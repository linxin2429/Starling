// Package gateway 解析设备协议 §9.2～§9.4 的拓扑、子设备注册与上下线参数。
package gateway

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/devicesign"
	"github.com/linxin2429/Starling/protocol/identity"
	"github.com/linxin2429/Starling/protocol/topic"
)

const (
	// MaxDevices 是每次操作的子设备数上限。
	MaxDevices = 50
	// MaxCombineBytes 是 combine 报文的字节上限，接入节点须在拆出 params 前检查整个报文。
	MaxCombineBytes = 64 << 10
)

// ParseParams 解析经过 alink.ParseRequest 的 params，按请求顺序返回子设备。
// topo/get 返回空列表。添加、登录时只核对签名对象格式，调用方负责验证签名与有效期。
// 出错时返回 *alink.Error，不返回部分结果。
func ParseParams(kind topic.Kind, params []byte) ([]devicesign.SubDevice, error) {
	if len(params) > alink.MaxPayloadBytes {
		return nil, tooLarge()
	}
	switch kind {
	case topic.KindTopoGet:
		if jsontext.Value(params).Kind() != '{' || !jsontext.Value(params).IsValid() {
			return nil, invalid()
		}
		return nil, nil
	case topic.KindTopoAdd, topic.KindTopoDelete, topic.KindSubRegister:
		return parseList(params, kind == topic.KindTopoAdd)
	case topic.KindCombineLogin, topic.KindCombineLogout, topic.KindCombineBatchLogin, topic.KindCombineBatchLogout:
		return parseCombine(kind, params)
	default:
		return nil, invalid()
	}
}

func parseCombine(kind topic.Kind, params []byte) ([]devicesign.SubDevice, error) {
	if len(params) > MaxCombineBytes {
		return nil, tooLarge()
	}
	if kind == topic.KindCombineLogin || kind == topic.KindCombineLogout {
		member, err := parseMember(params, kind == topic.KindCombineLogin)
		if err != nil {
			return nil, err
		}
		return []devicesign.SubDevice{member}, nil
	}
	var obj struct {
		List jsontext.Value `json:"deviceList"`
	}
	if err := json.Unmarshal(params, &obj); err != nil {
		return nil, invalid()
	}
	return parseList(obj.List, kind == topic.KindCombineBatchLogin)
}

// 流式读取，避免按恶意数组中的元素个数分配内存。先判批量上限，再检查成员。
func parseList(data []byte, signed bool) ([]devicesign.SubDevice, error) {
	dec := jsontext.NewDecoder(bytes.NewReader(data))
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '[' {
		return nil, invalid()
	}
	var values []jsontext.Value
	for dec.PeekKind() != ']' {
		if len(values) == MaxDevices {
			return nil, tooLarge()
		}
		v, err := dec.ReadValue()
		if err != nil {
			return nil, invalid()
		}
		// 解码器的缓冲区会被复用。与 alink 相同，只保留原报文片段的引用。
		end := int(dec.InputOffset())
		values = append(values, data[end-len(v):end:end])
	}
	if _, err := dec.ReadToken(); err != nil || len(values) == 0 {
		return nil, invalid()
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		return nil, invalid()
	}
	seen := make(map[string]struct{}, len(values))
	members := make([]devicesign.SubDevice, 0, len(values))
	for _, value := range values {
		m, err := parseMember(value, signed)
		if err != nil {
			return nil, err
		}
		id := identity.ClientID(m.ProductKey, m.DeviceName)
		if _, ok := seen[id]; ok {
			return nil, invalid()
		}
		seen[id] = struct{}{}
		members = append(members, m)
	}
	return members, nil
}

func parseMember(value []byte, signed bool) (devicesign.SubDevice, error) {
	if signed {
		m, err := devicesign.ParseSubDevice(value)
		if err != nil {
			return devicesign.SubDevice{}, invalid()
		}
		return m, nil
	}
	var m devicesign.SubDevice
	if json.Unmarshal(value, &m) != nil || identity.ValidateProductKey(m.ProductKey) != nil ||
		identity.ValidateDeviceName(m.DeviceName) != nil {
		return devicesign.SubDevice{}, invalid()
	}
	return m, nil
}

func invalid() error {
	return &alink.Error{Code: alink.CodeInvalidParams, Message: "子设备请求参数无效"}
}

func tooLarge() error {
	return &alink.Error{Code: alink.CodeTooLarge, Message: "子设备数量或报文大小超过上限"}
}
