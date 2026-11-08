package lwm2m

import (
	"maps"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
)

// 注册参数的缺省值（OMA-TS-LightweightM2M_Transport §6.2.1）。
const (
	DefaultLifetime = 86400 * time.Second
	DefaultBinding  = "U"
	DefaultVersion  = "1.0"
)

// Registration 是一个设备（LwM2M 客户端）在服务端的注册信息。
type Registration struct {
	// ID 是服务端分配的注册标识，Location-Path 为 /rd/{ID}。
	ID string
	// Endpoint 是客户端 endpoint 名（注册参数 ep）。
	Endpoint string
	// Version 是客户端声明的 LwM2M 版本（参数 lwm2m）。
	Version string
	// Lifetime 是注册有效期（参数 lt）。
	Lifetime time.Duration
	// Binding 是绑定模式（参数 b），如 "U"。
	Binding string
	// SMSNumber 是 MSISDN（参数 sms）。
	SMSNumber string
	// QueueMode 表示客户端使用队列模式（1.1 的参数 Q）。
	QueueMode bool
	// Objects 是客户端上报的对象与对象实例路径。
	Objects []Path
	// ObjectVersions 是对象版本（链接参数 ver），未声明的对象不出现。
	ObjectVersions map[uint16]string
	// Addr 是客户端最近一次上行的源地址。
	Addr string
	// PSKIdentity 是 DTLS-PSK 身份；为空表示非安全连接。
	PSKIdentity string
	// RegisteredAt 是注册时间。
	RegisteredAt time.Time
	// UpdatedAt 是最近一次注册或更新的时间，lifetime 从此刻起算。
	UpdatedAt time.Time
}

// Secure 表示注册是否经 DTLS 建立。
func (r Registration) Secure() bool { return r.PSKIdentity != "" }

// ExpiresAt 返回注册的过期时刻（不含宽限期）。
func (r Registration) ExpiresAt() time.Time { return r.UpdatedAt.Add(r.Lifetime) }

// HasObject 判断客户端是否上报了指定路径（对象或对象实例）。
func (r Registration) HasObject(p Path) bool {
	return slices.Contains(r.Objects, p)
}

func (r Registration) clone() Registration {
	c := r
	c.Objects = slices.Clone(r.Objects)
	c.ObjectVersions = maps.Clone(r.ObjectVersions)
	return c
}

// UpdateParams 是注册更新携带的参数；nil 字段表示未携带、保持不变。
type UpdateParams struct {
	Lifetime       *time.Duration
	Binding        *string
	SMSNumber      *string
	Objects        []Path
	ObjectVersions map[uint16]string
	Addr           string
}

// Registry 是内存注册表，并发安全。时间来自注入的时钟，过期判定为
// now > UpdatedAt + Lifetime + grace。
type Registry struct {
	clk   clock.Clock
	grace time.Duration
	newID func() string

	mu         sync.Mutex
	byID       map[string]*Registration
	byEndpoint map[string]string
}

// NewRegistry 创建注册表；grace 是 lifetime 之外的宽限期，用于吸收网络延迟与重传。
func NewRegistry(clk clock.Clock, grace time.Duration) *Registry {
	return &Registry{
		clk:        clk,
		grace:      grace,
		newID:      func() string { return idgen.Compact(idgen.New()) },
		byID:       map[string]*Registration{},
		byEndpoint: map[string]string{},
	}
}

// Register 新增注册。同一 endpoint 已有注册时用新注册替换旧注册（LwM2M 允许客户端重新注册），
// 被替换的旧注册通过 replaced 返回。
func (r *Registry) Register(reg Registration) (created Registration, replaced *Registration, err error) {
	if reg.Endpoint == "" {
		return Registration{}, nil, errorx.InvalidArgument(ReasonInvalidRegistration, "缺少 endpoint 名")
	}
	if reg.Lifetime <= 0 {
		return Registration{}, nil, errorx.InvalidArgument(ReasonInvalidRegistration, "lifetime 必须为正数")
	}
	now := r.clk.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if oldID, ok := r.byEndpoint[reg.Endpoint]; ok {
		old := r.byID[oldID].clone()
		replaced = &old
		delete(r.byID, oldID)
	}
	reg.ID = r.newID()
	reg.RegisteredAt, reg.UpdatedAt = now, now
	stored := reg.clone()
	r.byID[reg.ID] = &stored
	r.byEndpoint[reg.Endpoint] = reg.ID
	return stored.clone(), replaced, nil
}

// Update 更新注册并刷新 lifetime 起点。
func (r *Registry) Update(id string, p UpdateParams) (Registration, error) {
	now := r.clk.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	reg, ok := r.byID[id]
	if !ok {
		return Registration{}, notFound(id)
	}
	if p.Lifetime != nil {
		if *p.Lifetime <= 0 {
			return Registration{}, errorx.InvalidArgument(ReasonInvalidRegistration, "lifetime 必须为正数")
		}
		reg.Lifetime = *p.Lifetime
	}
	if p.Binding != nil {
		reg.Binding = *p.Binding
	}
	if p.SMSNumber != nil {
		reg.SMSNumber = *p.SMSNumber
	}
	if p.Objects != nil {
		reg.Objects = slices.Clone(p.Objects)
		reg.ObjectVersions = maps.Clone(p.ObjectVersions)
	}
	if p.Addr != "" {
		reg.Addr = p.Addr
	}
	reg.UpdatedAt = now
	return reg.clone(), nil
}

// Deregister 删除注册并返回被删除的注册信息。
func (r *Registry) Deregister(id string) (Registration, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	reg, ok := r.byID[id]
	if !ok {
		return Registration{}, notFound(id)
	}
	r.removeLocked(reg)
	return reg.clone(), nil
}

// Get 按注册标识查询。
func (r *Registry) Get(id string) (Registration, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	reg, ok := r.byID[id]
	if !ok {
		return Registration{}, false
	}
	return reg.clone(), true
}

// ByEndpoint 按 endpoint 名查询。
func (r *Registry) ByEndpoint(endpoint string) (Registration, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id, ok := r.byEndpoint[endpoint]
	if !ok {
		return Registration{}, false
	}
	return r.byID[id].clone(), true
}

// List 返回按 endpoint 排序的全部注册。
func (r *Registry) List() []Registration {
	r.mu.Lock()
	out := make([]Registration, 0, len(r.byID))
	for _, reg := range r.byID {
		out = append(out, reg.clone())
	}
	r.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Endpoint < out[j].Endpoint })
	return out
}

// Sweep 删除并返回所有已过期（超过 lifetime + 宽限期）的注册。
func (r *Registry) Sweep() []Registration {
	now := r.clk.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	var expired []Registration
	for _, reg := range r.byID {
		if now.After(reg.ExpiresAt().Add(r.grace)) {
			expired = append(expired, reg.clone())
			r.removeLocked(reg)
		}
	}
	sort.Slice(expired, func(i, j int) bool { return expired[i].Endpoint < expired[j].Endpoint })
	return expired
}

func (r *Registry) removeLocked(reg *Registration) {
	delete(r.byID, reg.ID)
	if r.byEndpoint[reg.Endpoint] == reg.ID {
		delete(r.byEndpoint, reg.Endpoint)
	}
}

func notFound(id string) *errorx.Error {
	return errorx.NotFound(ReasonRegistrationNotFound, "注册不存在").WithMetadata("registration_id", id)
}
