package lwm2m

import (
	"bytes"
	"sync"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// PSKCredential 是一个设备的 DTLS 预共享密钥凭据，PSK 身份绑定到唯一的 endpoint。
type PSKCredential struct {
	Identity string
	Key      []byte
	Endpoint string
}

// PSKStore 提供 PSK 凭据查询。生产实现应从 device 服务读取经 pkg/crypto 信封加密的密钥。
type PSKStore interface {
	// LookupIdentity 按 PSK 身份查凭据。
	LookupIdentity(identity string) (PSKCredential, bool)
	// EndpointHasPSK 判断 endpoint 是否配置了 PSK；配置了的 endpoint 不允许走非安全通道注册。
	EndpointHasPSK(endpoint string) bool
}

// MemoryPSKStore 是内存 PSK 凭据表，并发安全。
type MemoryPSKStore struct {
	mu         sync.RWMutex
	byIdentity map[string]PSKCredential
	byEndpoint map[string]string
}

// NewMemoryPSKStore 创建空的内存凭据表。
func NewMemoryPSKStore() *MemoryPSKStore {
	return &MemoryPSKStore{byIdentity: map[string]PSKCredential{}, byEndpoint: map[string]string{}}
}

// Add 添加凭据；身份、密钥、endpoint 均不能为空，身份或 endpoint 已被其他凭据占用时返回错误。
func (s *MemoryPSKStore) Add(c PSKCredential) error {
	if c.Identity == "" || len(c.Key) == 0 || c.Endpoint == "" {
		return errorx.InvalidArgument(ReasonInvalidRegistration, "PSK 凭据的身份、密钥与 endpoint 均不能为空")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.byIdentity[c.Identity]; ok && old.Endpoint != c.Endpoint {
		return errorx.AlreadyExists(ReasonEndpointMismatch, "PSK 身份已绑定其他 endpoint")
	}
	if id, ok := s.byEndpoint[c.Endpoint]; ok && id != c.Identity {
		return errorx.AlreadyExists(ReasonEndpointMismatch, "endpoint 已绑定其他 PSK 身份")
	}
	c.Key = bytes.Clone(c.Key)
	s.byIdentity[c.Identity] = c
	s.byEndpoint[c.Endpoint] = c.Identity
	return nil
}

// LookupIdentity 实现 PSKStore。
func (s *MemoryPSKStore) LookupIdentity(identity string) (PSKCredential, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.byIdentity[identity]
	if !ok {
		return PSKCredential{}, false
	}
	c.Key = bytes.Clone(c.Key)
	return c, true
}

// EndpointHasPSK 实现 PSKStore。
func (s *MemoryPSKStore) EndpointHasPSK(endpoint string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.byEndpoint[endpoint]
	return ok
}
