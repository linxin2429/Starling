package ingest

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/nats-io/nats.go"
)

// processor 的转存引用由已选记录产生。受控 UPLINK 重放只允许原位置三个字段。
const (
	// HeaderSourceEpoch 是原流激活代。
	HeaderSourceEpoch = "Iot-Source-Epoch"
	// HeaderSourcePartition 是原上行分区，0 有效。
	HeaderSourcePartition = "Iot-Source-Partition"
	// HeaderSourceSequence 是首次 UPLINK 流序号。
	HeaderSourceSequence = "Iot-Source-Sequence"
	// HeaderPlanPhase 标识 decode 或 reply 转存。
	HeaderPlanPhase = "Iot-Plan-Phase"
	// HeaderPlanDigest 是转存决定的 SHA-256 小写十六进制。
	HeaderPlanDigest = "Iot-Plan-Digest"
)

// RetrySource 只定位原始上行和转存计划，不授予重做判定的权利。
// 调用者须核验实际池、原始消息字节、已选转存决定及激活代。
type RetrySource struct {
	Epoch     string
	Partition int
	Sequence  int64
	Phase     string
	Digest    [sha256.Size]byte
}

// HasSourceHeaders 判断是否含内部来源或转存头。未经受控重放的首次 UPLINK 不能有这些标志。
func HasSourceHeaders(h nats.Header) bool {
	for k := range h {
		if sourceHeader(k) {
			return true
		}
	}
	return false
}

func sourceHeader(k string) bool {
	lower := strings.ToLower(k)
	return strings.HasPrefix(lower, "iot-source-") || strings.HasPrefix(lower, "iot-plan-")
}

func (r RetrySource) coordinates() (nats.Header, error) {
	if !validID(r.Epoch) || r.Partition < 0 || r.Partition >= maxPartitions || r.Sequence <= 0 {
		return nil, fmt.Errorf("%w: 原始位置非法", ErrInvalid)
	}
	return nats.Header{
		HeaderSourceEpoch:     {r.Epoch},
		HeaderSourcePartition: {strconv.Itoa(r.Partition)},
		HeaderSourceSequence:  {strconv.FormatInt(r.Sequence, 10)},
	}, nil
}

// ReplayHeader 只为已核实的原始 UPLINK 重放构造位置，不丢弃传入的转存身份。
func (r RetrySource) ReplayHeader() (nats.Header, error) {
	if r.Phase != "" || r.Digest != [sha256.Size]byte{} {
		return nil, ErrInvalid
	}
	return r.coordinates()
}

// Header 为 SCRIPT_RETRY 构造完整转存头。decode 引用 ingress 决定，reply 引用应答转存决定。
func (r RetrySource) Header() (nats.Header, error) {
	if (r.Phase != "decode" && r.Phase != "reply") || r.Digest == [sha256.Size]byte{} {
		return nil, fmt.Errorf("%w: 无效转存阶段或摘要", ErrInvalid)
	}
	h, err := r.coordinates()
	if err != nil {
		return nil, err
	}
	h.Set(HeaderPlanPhase, r.Phase)
	h.Set(HeaderPlanDigest, hex.EncodeToString(r.Digest[:]))
	return h, nil
}

// ParseReplaySource 只接受由受控恢复追加的完整原位置，拒绝重复值与转存阶段。
func ParseReplaySource(h nats.Header) (RetrySource, error) {
	return parseSource(h, false)
}

// ParseRetrySource 严格核对五个 SCRIPT_RETRY 引用头，不接受大小写变体、空项和前导零。
func ParseRetrySource(h nats.Header) (RetrySource, error) {
	return parseSource(h, true)
}

func parseSource(h nats.Header, retry bool) (RetrySource, error) {
	var r RetrySource
	r.Epoch = h.Get(HeaderSourceEpoch)
	p, err := strconv.Atoi(h.Get(HeaderSourcePartition))
	if err != nil {
		return RetrySource{}, ErrInvalid
	}
	r.Partition = p
	r.Sequence, err = strconv.ParseInt(h.Get(HeaderSourceSequence), 10, 64)
	if err != nil {
		return RetrySource{}, ErrInvalid
	}
	var canonical nats.Header
	if retry {
		r.Phase = h.Get(HeaderPlanPhase)
		encoded := h.Get(HeaderPlanDigest)
		if len(encoded) != hex.EncodedLen(len(r.Digest)) {
			return RetrySource{}, ErrInvalid
		}
		if _, err := hex.Decode(r.Digest[:], []byte(encoded)); err != nil {
			return RetrySource{}, ErrInvalid
		}
		canonical, err = r.Header()
	} else {
		canonical, err = r.ReplayHeader()
	}
	if err != nil {
		return RetrySource{}, err
	}
	for name, values := range h {
		if sourceHeader(name) && (len(values) != 1 || canonical.Get(name) == "" || values[0] != canonical.Get(name)) {
			return RetrySource{}, fmt.Errorf("%w: 非规范或重复来源头", ErrInvalid)
		}
	}
	return r, nil
}
