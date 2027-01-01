package purge

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/purge/internal/pgbatch"
)

const pgStore = commonv1.PurgeItem_STORE_POSTGRESQL

func jobDisposition(scope commonv1.PurgeScope, t *Table) Disposition {
	switch scope {
	case commonv1.PurgeScope_PURGE_SCOPE_DEVICE_BATCH:
		return t.Device
	case commonv1.PurgeScope_PURGE_SCOPE_PRODUCT:
		return t.Product
	default:
		return t.Tenant
	}
}

func checkSteps(c ParticipantConfig, scope commonv1.PurgeScope) error {
	covered := make(map[string]bool)
	names := map[string]bool{"start": true, "verify": true}
	for _, s := range c.Steps[scope] {
		if s.Name == "" || len(s.Name) > 64 || s.Store == 0 || s.Object == "" || names[s.Name] ||
			s.Probe == nil || s.Verify == nil || s.Settled == nil {
			return fmt.Errorf("purge: 自定义步骤不完整或重名 %q", s.Name)
		}
		names[s.Name] = true
		key := s.Store.String() + ":" + s.Object
		if covered[key] {
			return fmt.Errorf("purge: 重复核实 %s", s.Object)
		}
		covered[key] = true
	}
	return checkTables(c.Manifest, scope, names, covered)
}

func checkTables(m Manifest, scope commonv1.PurgeScope, names, covered map[string]bool) error {
	for i := range m.Tables {
		t := &m.Tables[i]
		d := jobDisposition(scope, t)
		key := pgStore.String() + ":" + t.Name
		switch d.Action {
		case ActionCustom, ActionAnonymize:
			if !covered[key] {
				return fmt.Errorf("purge: 表 %s 缺少服务核实步骤", t.Name)
			}
		case ActionDelete:
			if names[t.Name] || covered[key] {
				return fmt.Errorf("purge: 步骤名冲突 %s", t.Name)
			}
			names[t.Name] = true
		case ActionNone, ActionExpires, ActionRetained, "":
		default:
			return fmt.Errorf("purge: 表 %s 处置未知", t.Name)
		}
	}
	return checkStores(m, scope, covered)
}

func checkStores(m Manifest, scope commonv1.PurgeScope, covered map[string]bool) error {
	if len(m.Tables) == 0 {
		return errors.New("purge: 缺少清理清单")
	}
	tenant := scope == commonv1.PurgeScope_PURGE_SCOPE_TENANT
	for _, obj := range m.Objects {
		if tenant && !covered[commonv1.PurgeItem_STORE_OBJECT_STORAGE.String()+":"+obj.Bucket+"/"+obj.Module] {
			return fmt.Errorf("purge: 对象前缀 %s 缺少核实步骤", obj.Bucket)
		}
	}
	for _, key := range m.Valkey {
		d := jobDisposition(scope, &Table{Tenant: key.Tenant, Device: key.Device})
		name := commonv1.PurgeItem_STORE_VALKEY.String() + ":" + key.Pattern
		if d.Action != "" && d.Action != ActionNone && !covered[name] {
			return fmt.Errorf("purge: 键模式 %s 缺少核实步骤", key.Pattern)
		}
	}
	for i := range m.TDEngine {
		s := &m.TDEngine[i]
		d := jobDisposition(scope, &Table{Tenant: s.Tenant, Device: s.Device, Product: s.Product})
		if d.Action != "" && d.Action != ActionNone && !covered[commonv1.PurgeItem_STORE_TDENGINE.String()+":"+s.Name] {
			return fmt.Errorf("purge: 超级表 %s 缺少核实步骤", s.Name)
		}
	}
	return nil
}

func (p *Participant) steps(j Job) []ParticipantStep {
	steps := slices.Clone(p.cfg.Steps[j.Scope])
	var dek *Table
	for i := range p.cfg.Manifest.Tables {
		t := &p.cfg.Manifest.Tables[i]
		if jobDisposition(j.Scope, t).Action != ActionDelete {
			continue
		}
		if t.Name == "tenant_data_key" {
			dek = t
			continue
		}
		steps = append(steps, p.pgStep(t))
	}
	if dek != nil {
		steps = append(steps, p.pgStep(dek))
	}
	return steps
}

func jobTarget(j Job, t *Table, cursor []string) pgbatch.Target {
	target := pgbatch.Target{
		Table: t.Name, TenantColumn: t.TenantColumn, Tenant: j.TenantID, Key: t.Key, Cursor: cursor,
	}
	switch j.Scope {
	case commonv1.PurgeScope_PURGE_SCOPE_PRODUCT:
		target.FilterColumn, target.IDs = t.ProductColumn, []uuid.UUID{j.ProductID}
	case commonv1.PurgeScope_PURGE_SCOPE_DEVICE_BATCH:
		target.FilterColumn, target.IDs = t.DeviceColumn, j.DeviceIDs
	default:
	}
	return target
}

func (p *Participant) exists(ctx context.Context, t pgbatch.Target) (bool, error) {
	var found bool
	err := p.cfg.Deleter.InTx(db.WithTenant(ctx, t.Tenant.String()), func(ctx context.Context) error {
		var err error
		found, err = pgbatch.Exists(p.cfg.Deleter.Conn(ctx), t)
		return err
	}, db.ReadOnly())
	return found, err
}

func (p *Participant) pgStep(table *Table) ParticipantStep {
	return ParticipantStep{
		Name: table.Name, Object: table.Name, Store: pgStore,
		Probe: func(ctx context.Context, j Job, cursor []string) (Work, error) {
			t := jobTarget(j, table, cursor)
			if found, err := p.exists(ctx, t); !found || err != nil {
				return Work{}, err
			}
			return Work{Delete: func(ctx context.Context, permit Permit) (int64, []string, error) {
				return p.deletePG(ctx, j, t, permit)
			}}, nil
		},
		Verify: func(ctx context.Context, j Job) (*commonv1.PurgeItem, error) {
			found, err := p.exists(ctx, jobTarget(j, table, nil))
			item := &commonv1.PurgeItem{
				Store: pgStore, Object: table.Name, Disposition: commonv1.PurgeItem_DISPOSITION_DELETED,
			}
			if found {
				item.RemainingCount = 1
			}
			return item, err
		},
	}
}

func (p *Participant) retained(j Job) ([]*commonv1.PurgeItem, error) {
	var items []*commonv1.PurgeItem
	for i := range p.cfg.Manifest.Tables {
		t := &p.cfg.Manifest.Tables[i]
		d := jobDisposition(j.Scope, t)
		if d.Action != ActionRetained && d.Action != ActionExpires {
			continue
		}
		item := &commonv1.PurgeItem{
			Store: pgStore, Object: t.Name, Disposition: commonv1.PurgeItem_DISPOSITION_RETAINED,
		}
		if d.Action == ActionExpires {
			item.Disposition = commonv1.PurgeItem_DISPOSITION_EXPIRES
		}
		expiration := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
		if d.Retention != "" && d.Retention != "forever" {
			dur, err := time.ParseDuration(d.Retention)
			if err != nil {
				return nil, err
			}
			expiration = p.cfg.Clock.Now().Add(dur)
		}
		item.ExpireTime = timestamppb.New(expiration)
		items = append(items, item)
	}
	return items, nil
}
