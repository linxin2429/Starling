package biz

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 人工干预按版本生效，未曾干预时动作为空。
const (
	CircuitOpen  = "open"
	CircuitReset = "reset"
)

// Circuit 表示某租户产品最近一条人工干预。
type Circuit struct {
	Key
	Version, Revision int64
	Action, Updater   string
	UpdatedAt         time.Time
}

type circuitCache struct{ entries sync.Map }

type circuitEntry struct {
	mu      sync.Mutex
	read    bool
	expires time.Time
	value   Circuit
}

func (cc *circuitCache) entry(key Key) *circuitEntry {
	stored, _ := cc.entries.LoadOrStore(key, &circuitEntry{})
	entry, _ := stored.(*circuitEntry)
	return entry
}

func (u *UseCase) manuallyOpen(ctx context.Context, p Product) (bool, error) {
	entry := u.circuits.entry(p.Key)
	entry.mu.Lock()
	defer entry.mu.Unlock()
	now := u.Clock.Now()
	if !now.Before(entry.expires) {
		c, err := u.Store.Circuit(ctx, p.Key)
		if err != nil {
			return false, err
		}
		if entry.read && c.Revision > entry.value.Revision && c.Version == p.ScriptVersion && c.Action == CircuitReset {
			u.Encoder.Reset(p)
		}
		entry.read, entry.value, entry.expires = true, c, now.Add(10*time.Second)
	}
	return entry.value.Action == CircuitOpen && entry.value.Version == p.ScriptVersion, nil
}

// ScriptCircuit 要求平台管理员以目标租户身份调用。action 为空只读。
func (u *UseCase) ScriptCircuit(ctx context.Context, product uuid.UUID, action string, version int64) (Circuit, error) {
	a, err := caller(ctx)
	if err != nil {
		return Circuit{}, err
	}
	if !a.delegated() {
		return Circuit{}, ErrDenied
	}
	k := Key{TenantID: a.tenant, ID: product}
	// 人工干预必须核对实时发布版本。产品变更广播与按键限速复核都可能落后于发布事务。
	p, err := u.Products.Current(ctx, k)
	if err != nil {
		return Circuit{}, beforeWrite(err)
	}
	if p.Key != k {
		return Circuit{}, ErrProductNotFound.WithMetadata("product", "products/"+product.String())
	}
	if action == "" {
		return u.Store.Circuit(ctx, k)
	}
	if action != CircuitOpen && action != CircuitReset {
		return Circuit{}, ErrDenied
	}
	if version < 1 || p.ScriptVersion != version {
		return Circuit{}, ErrVersion.WithMetadata("product", "products/"+product.String(),
			"script_version", strconv.FormatInt(version, 10), "current_version", strconv.FormatInt(p.ScriptVersion, 10))
	}
	updated, err := u.Store.Override(ctx, Circuit{
		Key: k, Version: version, Action: action, Updater: a.creator(), UpdatedAt: u.Clock.Now(),
	})
	if err == nil {
		entry := u.circuits.entry(k)
		entry.mu.Lock()
		entry.expires = time.Time{}
		entry.mu.Unlock()
	}
	return updated, err
}

func (u *UseCase) encodeRaw(ctx context.Context, job *dispatch) ([]byte, Outcome) {
	p := job.product
	if p.ID == uuid.Nil {
		current, err := u.Products.Product(ctx, job.command.product())
		if err != nil || current.Key != job.command.product() {
			return nil, Outcome{Result: ScriptUnavailable}
		}
		p = current
	}
	if p.ScriptVersion == 0 {
		return nil, Outcome{Result: ScriptError, ScriptCode: 6800}
	}
	open, err := u.manuallyOpen(ctx, p)
	if err != nil {
		return nil, Outcome{Result: ScriptUnavailable}
	}
	if open {
		return nil, Outcome{Result: ScriptError, ScriptCode: 6801}
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return u.Encoder.Encode(ctx, p, job.command)
}

func (a actor) delegated() bool {
	home, parseErr := idgen.Parse(a.HomeTenantID)
	if !a.PlatformAdmin || a.Type != principal.TypeUser || parseErr != nil || home == uuid.Nil || home == a.tenant {
		return false
	}

	return true
}
